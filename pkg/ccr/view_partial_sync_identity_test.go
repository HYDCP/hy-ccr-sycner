// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License
package ccr_test

import (
	"encoding/json"
	"fmt"
	"math"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/selectdb/ccr_syncer/pkg/ccr"
	"github.com/selectdb/ccr_syncer/pkg/ccr/base"
	_ "github.com/selectdb/ccr_syncer/pkg/ccr/handle"
	"github.com/selectdb/ccr_syncer/pkg/ccr/record"
	"github.com/selectdb/ccr_syncer/pkg/rpc"
	festruct "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/frontendservice"
	tstatus "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/status"
	festruct_types "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/types"
	"github.com/selectdb/ccr_syncer/pkg/storage"
	"github.com/selectdb/ccr_syncer/pkg/utils"
	"github.com/stretchr/testify/require"
)

type viewDestObj struct {
	id   int64
	name string
	kind string
	def  string
}

type viewDestCluster struct {
	mu          sync.Mutex
	nextId      int64
	objs        map[int64]*viewDestObj
	dropViews   []string
	createViews []string
	alterViews  []string
}

func newViewDestCluster(initial map[int64]*viewDestObj) *viewDestCluster {
	objs := make(map[int64]*viewDestObj, len(initial))
	var maxId int64 = 3000
	for id, o := range initial {
		cp := *o
		objs[id] = &cp
		if id >= maxId {
			maxId = id + 1
		}
	}
	return &viewDestCluster{
		nextId: maxId + 1,
		objs:   objs,
	}
}

func (c *viewDestCluster) byName(name string) (*viewDestObj, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, o := range c.objs {
		if o.name == name {
			cp := *o
			return &cp, true
		}
	}
	return nil, false
}

func (c *viewDestCluster) byId(id int64) (*viewDestObj, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	o, ok := c.objs[id]
	if !ok {
		return nil, false
	}
	cp := *o
	return &cp, true
}

func (c *viewDestCluster) createOrReplaceView(name, def string) int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	for id, o := range c.objs {
		if o.name == name {
			delete(c.objs, id)
		}
	}
	id := c.nextId
	c.nextId++
	c.objs[id] = &viewDestObj{id: id, name: name, kind: record.TableTypeView, def: def}
	return id
}

func (c *viewDestCluster) dropViewByName(name string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.dropViews = append(c.dropViews, name)
	for id, o := range c.objs {
		if o.name == name && o.kind == record.TableTypeView {
			delete(c.objs, id)
		}
	}
}

type viewTestMeta struct {
	ccr.Metaer
	mu            sync.Mutex
	isSrc         bool
	srcTables     map[int64]*ccr.TableMeta
	dest          *viewDestCluster
	dbId          int64
	masterBackend *base.Backend
	updateErrOnce error
}

func (m *viewTestMeta) GetDbId() (int64, error) {
	if m.dbId == 0 {
		return 100, nil
	}
	return m.dbId, nil
}

func (m *viewTestMeta) GetBackends() ([]*base.Backend, error) {
	if m.masterBackend != nil {
		return []*base.Backend{m.masterBackend}, nil
	}
	return []*base.Backend{{Id: 1, Host: "127.0.0.1", HttpPort: 8040}}, nil
}

func (m *viewTestMeta) GetTables() (map[int64]*ccr.TableMeta, error) {
	if m.isSrc {
		m.mu.Lock()
		defer m.mu.Unlock()
		out := make(map[int64]*ccr.TableMeta, len(m.srcTables))
		for id, t := range m.srcTables {
			cp := *t
			out[id] = &cp
		}
		return out, nil
	}
	m.dest.mu.Lock()
	defer m.dest.mu.Unlock()
	out := make(map[int64]*ccr.TableMeta, len(m.dest.objs))
	for id, o := range m.dest.objs {
		out[id] = &ccr.TableMeta{Id: id, Name: o.name, Type: o.kind}
	}
	return out, nil
}

func (m *viewTestMeta) DirtyGetTables() map[int64]*ccr.TableMeta {
	tables, _ := m.GetTables()
	return tables
}

func (m *viewTestMeta) GetTableNameById(tableId int64) (string, error) {
	if m.isSrc {
		m.mu.Lock()
		defer m.mu.Unlock()
		if t, ok := m.srcTables[tableId]; ok {
			return t.Name, nil
		}
		return "", nil
	}
	if o, ok := m.dest.byId(tableId); ok {
		return o.name, nil
	}
	return "", nil
}

func (m *viewTestMeta) GetTableId(tableName string) (int64, error) {
	if m.isSrc {
		m.mu.Lock()
		defer m.mu.Unlock()
		for id, t := range m.srcTables {
			if t.Name == tableName {
				return id, nil
			}
		}
		return 0, fmt.Errorf("src table %s not found", tableName)
	}
	if o, ok := m.dest.byName(tableName); ok {
		return o.id, nil
	}
	return 0, fmt.Errorf("dest table %s not found", tableName)
}

func (m *viewTestMeta) UpdateTable(tableName string, tableId int64) (*ccr.TableMeta, error) {
	m.mu.Lock()
	if m.updateErrOnce != nil {
		err := m.updateErrOnce
		m.updateErrOnce = nil
		m.mu.Unlock()
		return nil, err
	}
	m.mu.Unlock()
	if o, ok := m.dest.byName(tableName); ok {
		return &ccr.TableMeta{Id: o.id, Name: o.name, Type: o.kind}, nil
	}
	return nil, fmt.Errorf("dest table %s (%d) not found", tableName, tableId)
}

func (m *viewTestMeta) GetMasterToken(rpc.IRpcFactory) (string, error) {
	return "test-token", nil
}

func (m *viewTestMeta) ClearTablesCache() {}

type viewTestMetaFactory struct {
	src  *viewTestMeta
	dest *viewTestMeta
}

func (f *viewTestMetaFactory) NewMeta(spec *base.Spec) ccr.Metaer {
	if spec.Host == "src" {
		return f.src
	}
	return f.dest
}

type viewTestSpecer struct {
	base.Specer
	isSrc                 bool
	dest                  *viewDestCluster
	onCreatePartialSnap   func(snapshotName, table string, partitions []string) error
	onCreateTableOrView   func(createTable *record.CreateTable, srcDatabase string) error
	onAlterViewDef        func(srcDatabase, viewName string, alterView *record.AlterView) error
	onDropView            func(viewName string) error
	backupSnapshotCreated int
}

func (s *viewTestSpecer) GetValidBackupJob(string) (string, error)  { return "", nil }
func (s *viewTestSpecer) GetValidRestoreJob(string) (string, error) { return "", nil }
func (s *viewTestSpecer) CheckBackupFinished(string) (bool, error)  { return true, nil }
func (s *viewTestSpecer) CheckRestoreFinished(string) (bool, error) { return true, nil }
func (s *viewTestSpecer) CheckTableExistsByName(name string) (bool, error) {
	if s.dest == nil {
		return false, nil
	}
	_, ok := s.dest.byName(name)
	return ok, nil
}
func (s *viewTestSpecer) CreatePartialSnapshot(snapshotName, table string, partitions []string) error {
	s.backupSnapshotCreated++
	if s.onCreatePartialSnap != nil {
		return s.onCreatePartialSnap(snapshotName, table, partitions)
	}
	return nil
}
func (s *viewTestSpecer) CreateSnapshot(string, []string) error { return nil }
func (s *viewTestSpecer) CreateTableOrView(ct *record.CreateTable, srcDatabase string) error {
	if s.onCreateTableOrView != nil {
		return s.onCreateTableOrView(ct, srcDatabase)
	}
	if strings.Contains(ct.Sql, "`c`") {
		return fmt.Errorf("Unknown column 'c' in 'base_tbl'")
	}
	s.dest.mu.Lock()
	s.dest.createViews = append(s.dest.createViews, ct.TableName)
	s.dest.mu.Unlock()
	s.dest.createOrReplaceView(ct.TableName, ct.Sql)
	return nil
}
func (s *viewTestSpecer) AlterViewDef(srcDatabase, viewName string, av *record.AlterView) error {
	if s.onAlterViewDef != nil {
		return s.onAlterViewDef(srcDatabase, viewName, av)
	}
	if strings.Contains(av.InlineViewDef, "`c`") {
		return fmt.Errorf("Unknown column 'c' in 'base_tbl'")
	}
	s.dest.mu.Lock()
	defer s.dest.mu.Unlock()
	s.dest.alterViews = append(s.dest.alterViews, viewName)
	for _, o := range s.dest.objs {
		if o.name == viewName && o.kind == record.TableTypeView {
			o.def = av.InlineViewDef
			return nil
		}
	}
	return fmt.Errorf("view %s not found on dest", viewName)
}
func (s *viewTestSpecer) DropView(viewName string) error {
	if s.onDropView != nil {
		return s.onDropView(viewName)
	}
	s.dest.dropViewByName(viewName)
	return nil
}
func (s *viewTestSpecer) DropTable(tableName string, _ bool) error {
	s.dest.mu.Lock()
	defer s.dest.mu.Unlock()
	for id, o := range s.dest.objs {
		if o.name == tableName {
			delete(s.dest.objs, id)
		}
	}
	return nil
}
func (s *viewTestSpecer) LightningSchemaChange(string, string, *record.ModifyTableAddOrDropColumns) error {
	return nil
}

type viewTestSpecerFactory struct {
	src  *viewTestSpecer
	dest *viewTestSpecer
}

func (f *viewTestSpecerFactory) NewSpecer(spec *base.Spec) base.Specer {
	if spec.Host == "src" {
		return f.src
	}
	return f.dest
}

type viewTestFeRpc struct {
	rpc.IFeRpc
	mu              sync.Mutex
	binlogs         []*festruct.TBinlog
	droppedTables   []int64
	droppedTableMap map[int64]int64
	onGetSnapshot   func(snapshotName string) (*festruct.TGetSnapshotResult_, error)
	onRestore       func(req *rpc.RestoreSnapshotRequest) (*festruct.TRestoreSnapshotResult_, error)
	restoreCalls    int
}

func (r *viewTestFeRpc) GetBinlog(_ *base.Spec, prevCommitSeq int64, _ int64) (*festruct.TGetBinlogResult_, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	res := festruct.NewTGetBinlogResult_()
	res.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}
	for _, b := range r.binlogs {
		if b.GetCommitSeq() > prevCommitSeq {
			res.Binlogs = []*festruct.TBinlog{b}
			return res, nil
		}
	}
	res.Status.StatusCode = tstatus.TStatusCode_BINLOG_TOO_NEW_COMMIT_SEQ
	return res, nil
}

func (r *viewTestFeRpc) LockBinlog(*base.Spec, string, int64, int64) (*festruct.TLockBinlogResult_, error) {
	res := festruct.NewTLockBinlogResult_()
	res.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}
	return res, nil
}

func (r *viewTestFeRpc) GetMasterToken(*base.Spec) (*festruct.TGetMasterTokenResult_, error) {
	res := festruct.NewTGetMasterTokenResult_()
	res.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}
	tok := "test-token"
	res.Token = &tok
	return res, nil
}

func (r *viewTestFeRpc) GetBackends(*base.Spec) (*festruct.TGetBackendMetaResult_, error) {
	res := festruct.NewTGetBackendMetaResult_()
	res.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}
	res.Backends = []*festruct_types.TBackend{}
	return res, nil
}

func (r *viewTestFeRpc) GetTableMeta(_ *base.Spec, _ []int64) (*festruct.TGetMetaResult_, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	res := festruct.NewTGetMetaResult_()
	res.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}
	dbMeta := festruct.NewTGetMetaDBMeta()
	dbId := int64(100)
	dbName := "src_db"
	dbMeta.Id = &dbId
	dbMeta.Name = &dbName
	dbMeta.DroppedTables = append([]int64(nil), r.droppedTables...)
	if r.droppedTableMap != nil {
		dbMeta.DroppedTableMap = utils.CopyMap(r.droppedTableMap)
	}
	res.DbMeta = dbMeta
	return res, nil
}

func (r *viewTestFeRpc) GetSnapshot(_ *base.Spec, snapshotName string, _ bool) (*festruct.TGetSnapshotResult_, error) {
	if r.onGetSnapshot != nil {
		return r.onGetSnapshot(snapshotName)
	}
	return nil, fmt.Errorf("unexpected GetSnapshot(%s)", snapshotName)
}

func (r *viewTestFeRpc) RestoreSnapshot(_ *base.Spec, req *rpc.RestoreSnapshotRequest) (*festruct.TRestoreSnapshotResult_, error) {
	r.mu.Lock()
	r.restoreCalls++
	r.mu.Unlock()
	if r.onRestore != nil {
		return r.onRestore(req)
	}
	res := festruct.NewTRestoreSnapshotResult_()
	res.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}
	return res, nil
}

type viewTestRpcFactory struct {
	fe *viewTestFeRpc
}

func (f *viewTestRpcFactory) NewFeRpc(*base.Spec) (rpc.IFeRpc, error)    { return f.fe, nil }
func (f *viewTestRpcFactory) NewBeRpc(*base.Backend) (rpc.IBeRpc, error) { return nil, nil }

type viewTestThriftFactory struct{}

func (f *viewTestThriftFactory) NewThriftMeta(spec *base.Spec, rf rpc.IRpcFactory, tableIds []int64) (*ccr.ThriftMeta, error) {
	return ccr.NewThriftMeta(spec, rf, tableIds)
}

type viewTestEnv struct {
	t        *testing.T
	db       storage.DB
	jobCfg   string
	factory  *ccr.Factory
	fe       *viewTestFeRpc
	dest     *viewDestCluster
	srcMeta  *viewTestMeta
	destMeta *viewTestMeta
	srcSpec  *viewTestSpecer
	destSpec *viewTestSpecer
}

func newViewTestEnv(t *testing.T, initialDest map[int64]*viewDestObj, initProgress func(*ccr.JobProgress)) (*viewTestEnv, *ccr.Job) {
	t.Helper()
	db, err := storage.NewSQLiteDB(filepath.Join(t.TempDir(), "view_partial.db"))
	require.NoError(t, err)

	dest := newViewDestCluster(initialDest)
	fe := &viewTestFeRpc{}
	srcMeta := &viewTestMeta{isSrc: true, srcTables: map[int64]*ccr.TableMeta{}}
	destMeta := &viewTestMeta{dest: dest}
	srcSpec := &viewTestSpecer{isSrc: true}
	destSpec := &viewTestSpecer{dest: dest}
	factory := ccr.NewFactory(
		&viewTestRpcFactory{fe: fe},
		&viewTestMetaFactory{src: srcMeta, dest: destMeta},
		&viewTestSpecerFactory{src: srcSpec, dest: destSpec},
		&viewTestThriftFactory{},
	)

	jobName := "view_partial_job"
	p := ccr.NewJobProgress(jobName, ccr.DBSync, db)
	p.SyncState = ccr.DBTablesIncrementalSync
	p.SubSyncState = ccr.Done
	p.PrevCommitSeq = 100
	p.CommitSeq = 100
	initProgress(p)
	p.Persist()

	cfgBytes, err := json.Marshal(map[string]any{
		"name":      jobName,
		"sync_type": ccr.DBSync,
		"src":       base.Spec{Frontend: base.Frontend{Host: "src", Port: "9030", ThriftPort: "9020"}, Database: "src_db", DbId: 100},
		"dest":      base.Spec{Frontend: base.Frontend{Host: "dest", Port: "9030", ThriftPort: "9020"}, Database: "dest_db", DbId: 200},
	})
	require.NoError(t, err)
	require.NoError(t, db.AddJob(jobName, string(cfgBytes), "127.0.0.1:9190"))

	env := &viewTestEnv{
		t:        t,
		db:       db,
		jobCfg:   string(cfgBytes),
		factory:  factory,
		fe:       fe,
		dest:     dest,
		srcMeta:  srcMeta,
		destMeta: destMeta,
		srcSpec:  srcSpec,
		destSpec: destSpec,
	}
	return env, env.reloadJob()
}

func (e *viewTestEnv) reloadJob() *ccr.Job {
	e.t.Helper()
	job, err := ccr.NewJobFromJson(e.jobCfg, e.db, e.factory)
	require.NoError(e.t, err)
	require.NoError(e.t, job.RecoverJobProgressForTest())
	return job
}

func makeViewBinlog(t *testing.T, seq int64, typ festruct.TBinlogType, payload any) *festruct.TBinlog {
	t.Helper()
	raw, err := json.Marshal(payload)
	require.NoError(t, err)
	data := string(raw)
	return &festruct.TBinlog{
		CommitSeq: &seq,
		Type:      &typ,
		Data:      &data,
	}
}

func makeViewSnapshotResp(commitSeq int64, viewId int64, viewName string) *festruct.TGetSnapshotResult_ {
	jobInfo := fmt.Sprintf(`{"backup_objects":{},"new_backup_objects":{"views":[{"id":%d,"name":%q}]},"table_commit_seq_map":{}}`, viewId, viewName)
	resp := festruct.NewTGetSnapshotResult_()
	resp.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}
	resp.JobInfo = []byte(jobInfo)
	resp.CommitSeq = &commitSeq
	return resp
}

func TestViewPartialSyncDropsOldGenerationAndReplaysNewView(t *testing.T) {
	const (
		baseSrcId  int64 = 1001
		baseDestId int64 = 2001
		oldViewId  int64 = 1010 // A
		oldDestId  int64 = 2010
		newViewId  int64 = 1020 // B
	)
	const (
		viewDefA = "CREATE VIEW `v` AS SELECT `a`, `c` FROM `src_db`.`base_tbl`"
		viewDefB = "CREATE VIEW `v` AS SELECT `a`, `b` FROM `src_db`.`base_tbl`"
	)

	for _, seperated := range []bool{false, true} {
		for _, trigger := range []string{"create", "alter"} {
			for _, withDropSeq := range []bool{true, false} {
				for _, restartAfterSkip := range []bool{false, true} {
					name := fmt.Sprintf("seperated=%t/trigger=%s/dropSeq=%t/restart=%t",
						seperated, trigger, withDropSeq, restartAfterSkip)
					t.Run(name, func(t *testing.T) {
						defer ccr.SetFeatureSeperatedHandlesForTest(seperated)()

						initialDest := map[int64]*viewDestObj{
							baseDestId: {id: baseDestId, name: "base_tbl", kind: record.TableTypeOlap},
						}
						if trigger == "alter" {
							initialDest[oldDestId] = &viewDestObj{id: oldDestId, name: "v", kind: record.TableTypeView, def: "CREATE VIEW `v` AS SELECT `a` FROM `base_tbl`"}
						}

						env, job := newViewTestEnv(t, initialDest, func(p *ccr.JobProgress) {
							p.TableMapping = map[int64]int64{baseSrcId: baseDestId}
							p.TableNameMapping = map[int64]string{baseSrcId: "base_tbl"}
							// Base table snapshot already covers seq 103 (DROP COLUMN c).
							p.TableCommitSeqMap = map[int64]int64{baseSrcId: 103}
							if trigger == "alter" {
								p.TableMapping[oldViewId] = oldDestId
								p.TableNameMapping[oldViewId] = "v"
								p.TableCommitSeqMap[oldViewId] = 100
							}
						})

						// Source already dropped A(1010) at seq 102 and recreated same-name B(1020) at seq 104,
						// with B's create seq <= partial backup barrier (105).
						env.fe.droppedTables = []int64{oldViewId}
						if withDropSeq {
							env.fe.droppedTableMap = map[int64]int64{oldViewId: 102}
						}
						env.fe.onGetSnapshot = func(string) (*festruct.TGetSnapshotResult_, error) {
							return makeViewSnapshotResp(105, newViewId, "v"), nil
						}

						var triggerBinlog *festruct.TBinlog
						if trigger == "create" {
							triggerBinlog = makeViewBinlog(t, 101, festruct.TBinlogType_CREATE_TABLE, &record.CreateTable{
								DbId:      100,
								TableId:   oldViewId,
								TableName: "v",
								TableType: record.TableTypeView,
								Sql:       viewDefA,
							})
						} else {
							triggerBinlog = makeViewBinlog(t, 101, festruct.TBinlogType_MODIFY_VIEW_DEF, &record.AlterView{
								DbId:          100,
								TableId:       oldViewId,
								InlineViewDef: "SELECT `a`, `c` FROM `src_db`.`base_tbl`",
							})
						}

						env.fe.binlogs = []*festruct.TBinlog{
							triggerBinlog,
							makeViewBinlog(t, 102, festruct.TBinlogType_DROP_TABLE, &record.DropTable{
								DbId:      100,
								TableId:   oldViewId,
								TableName: "v",
								IsView:    true,
							}),
							makeViewBinlog(t, 103, festruct.TBinlogType_MODIFY_TABLE_ADD_OR_DROP_COLUMNS, &record.ModifyTableAddOrDropColumns{
								DbId:    100,
								TableId: baseSrcId,
								RawSql:  "ALTER TABLE `base_tbl` DROP COLUMN `c`",
							}),
							makeViewBinlog(t, 104, festruct.TBinlogType_CREATE_TABLE, &record.CreateTable{
								DbId:      100,
								TableId:   newViewId,
								TableName: "v",
								TableType: record.TableTypeView,
								Sql:       viewDefB,
							}),
						}

						// Round 1: replay seq 101 -> Unknown column -> enters DBPartialSync for old view A.
						require.NoError(t, job.RunSyncRoundForTest())
						jp := job.GetJobProgress()
						require.Equal(t, ccr.DBPartialSync, jp.SyncState)
						require.NotNil(t, jp.PartialSyncData)
						require.Equal(t, oldViewId, jp.PartialSyncData.TableId)
						require.True(t, jp.PartialSyncData.IsView)

						// Drive partial sync through BeginCreateSnapshot -> WaitBackupDone -> GetSnapshotInfo.
						// GetSnapshotInfo detects view.Id (1020) != tableId (1010) and oldViewId is dropped,
						// so it skips restoring B and returns to DBTablesIncrementalSync at seq 101.
						for i := 0; i < 6 && job.GetJobProgress().SyncState == ccr.DBPartialSync; i++ {
							require.NoError(t, job.RunSyncRoundForTest())
						}
						jp = job.GetJobProgress()
						require.Equal(t, ccr.DBTablesIncrementalSync, jp.SyncState)
						require.Equal(t, int64(101), jp.PrevCommitSeq)
						require.Equal(t, 0, env.fe.restoreCalls, "must not restore view B as view A")
						_, hasNewCommitSeq := jp.TableCommitSeqMap[newViewId]
						require.False(t, hasNewCommitSeq, "must not pollute TableCommitSeqMap with new view B")

						if restartAfterSkip {
							job = env.reloadJob()
						}

						// Catch up seq 102 (DROP VIEW A), 103 (DROP COLUMN c), 104 (CREATE VIEW B).
						for i := 0; i < 10 && job.GetJobProgress().PrevCommitSeq < 104; i++ {
							require.NoError(t, job.RunSyncRoundForTest())
						}
						jp = job.GetJobProgress()
						require.Equal(t, int64(104), jp.PrevCommitSeq)
						require.Equal(t, ccr.DBIncrementalSync, jp.SyncState)

						// Target must hold view B with B's definition and exact matching TableMapping.
						vObj, ok := env.dest.byName("v")
						require.True(t, ok, "view v must exist after catch-up")
						require.Equal(t, viewDefB, vObj.def)
						require.Equal(t, vObj.id, jp.TableMapping[newViewId])
						require.Equal(t, "v", jp.TableNameMapping[newViewId])
						if trigger == "alter" {
							require.NotEqual(t, oldDestId, vObj.id, "old view A dest object must be replaced by B")
							_, oldStillExists := env.dest.byId(oldDestId)
							require.False(t, oldStillExists)
						}
						_, hasOldMapping := jp.TableMapping[oldViewId]
						require.False(t, hasOldMapping)
						_, hasOldName := jp.TableNameMapping[oldViewId]
						require.False(t, hasOldName)
						require.Empty(t, jp.TableCommitSeqMap)
					})
				}
			}
		}
	}
}

func TestViewPartialSyncNewViewCreatedAfterBackupBarrier(t *testing.T) {
	const (
		baseSrcId  int64 = 1001
		baseDestId int64 = 2001
		oldViewId  int64 = 1010
		newViewId  int64 = 1020
	)
	const (
		viewDefA = "CREATE VIEW `v` AS SELECT `a`, `c` FROM `src_db`.`base_tbl`"
		viewDefB = "CREATE VIEW `v` AS SELECT `a`, `b` FROM `src_db`.`base_tbl`"
	)

	for _, seperated := range []bool{false, true} {
		for _, mode := range []string{"not_found_at_backup", "created_after_barrier_seq"} {
			t.Run(fmt.Sprintf("seperated=%t/%s", seperated, mode), func(t *testing.T) {
				defer ccr.SetFeatureSeperatedHandlesForTest(seperated)()

				env, job := newViewTestEnv(t, map[int64]*viewDestObj{
					baseDestId: {id: baseDestId, name: "base_tbl", kind: record.TableTypeOlap},
				}, func(p *ccr.JobProgress) {
					p.TableMapping = map[int64]int64{baseSrcId: baseDestId}
					p.TableNameMapping = map[int64]string{baseSrcId: "base_tbl"}
					p.TableCommitSeqMap = map[int64]int64{baseSrcId: 103}
				})

				env.fe.droppedTables = []int64{oldViewId}
				env.fe.droppedTableMap = map[int64]int64{oldViewId: 102}
				if mode == "not_found_at_backup" {
					env.srcSpec.onCreatePartialSnap = func(string, string, []string) error {
						return base.ErrBackupTableNotFound
					}
				} else {
					// Partial backup barrier (103) is strictly before CREATE VIEW B (104).
					env.fe.onGetSnapshot = func(string) (*festruct.TGetSnapshotResult_, error) {
						return makeViewSnapshotResp(103, newViewId, "v"), nil
					}
				}

				env.fe.binlogs = []*festruct.TBinlog{
					makeViewBinlog(t, 101, festruct.TBinlogType_CREATE_TABLE, &record.CreateTable{
						DbId:      100,
						TableId:   oldViewId,
						TableName: "v",
						TableType: record.TableTypeView,
						Sql:       viewDefA,
					}),
					makeViewBinlog(t, 102, festruct.TBinlogType_DROP_TABLE, &record.DropTable{
						DbId:      100,
						TableId:   oldViewId,
						TableName: "v",
						IsView:    true,
					}),
					makeViewBinlog(t, 103, festruct.TBinlogType_MODIFY_TABLE_ADD_OR_DROP_COLUMNS, &record.ModifyTableAddOrDropColumns{
						DbId:    100,
						TableId: baseSrcId,
						RawSql:  "ALTER TABLE `base_tbl` DROP COLUMN `c`",
					}),
					makeViewBinlog(t, 104, festruct.TBinlogType_CREATE_TABLE, &record.CreateTable{
						DbId:      100,
						TableId:   newViewId,
						TableName: "v",
						TableType: record.TableTypeView,
						Sql:       viewDefB,
					}),
				}

				for i := 0; i < 16 && job.GetJobProgress().PrevCommitSeq < 104; i++ {
					require.NoError(t, job.RunSyncRoundForTest())
				}

				jp := job.GetJobProgress()
				require.Equal(t, int64(104), jp.PrevCommitSeq)
				require.Equal(t, ccr.DBIncrementalSync, jp.SyncState)
				require.Equal(t, 0, env.fe.restoreCalls)

				vObj, ok := env.dest.byName("v")
				require.True(t, ok)
				require.Equal(t, viewDefB, vObj.def)
				require.Equal(t, vObj.id, jp.TableMapping[newViewId])
				require.Equal(t, "v", jp.TableNameMapping[newViewId])
			})
		}
	}
}

func TestViewPartialSyncSameViewIdAndRestart(t *testing.T) {
	const (
		baseSrcId  int64 = 1001
		baseDestId int64 = 2001
		viewIdA    int64 = 1010
	)
	const (
		viewDefInitial  = "CREATE VIEW `v` AS SELECT `a`, `c` FROM `src_db`.`base_tbl`"
		viewDefRestored = "SELECT `a`, `b` FROM `dest_db`.`base_tbl`"
		viewDefLater    = "SELECT `a`, `b`, `d` FROM `dest_db`.`base_tbl`"
	)

	for _, seperated := range []bool{false, true} {
		for _, restartStage := range []string{"before_persist", "after_persist"} {
			t.Run(fmt.Sprintf("seperated=%t/%s", seperated, restartStage), func(t *testing.T) {
				defer ccr.SetFeatureSeperatedHandlesForTest(seperated)()

				env, job := newViewTestEnv(t, map[int64]*viewDestObj{
					baseDestId: {id: baseDestId, name: "base_tbl", kind: record.TableTypeOlap},
				}, func(p *ccr.JobProgress) {
					p.TableMapping = map[int64]int64{baseSrcId: baseDestId}
					p.TableNameMapping = map[int64]string{baseSrcId: "base_tbl"}
					p.TableCommitSeqMap = map[int64]int64{baseSrcId: 103}
				})

				// Source view keeps the same ID (1010) and was altered before seq 103 to drop column c reference.
				env.fe.onGetSnapshot = func(string) (*festruct.TGetSnapshotResult_, error) {
					return makeViewSnapshotResp(103, viewIdA, "v"), nil
				}
				var restoredDestId int64
				env.fe.onRestore = func(req *rpc.RestoreSnapshotRequest) (*festruct.TRestoreSnapshotResult_, error) {
					restoredDestId = env.dest.createOrReplaceView("v", viewDefRestored)
					res := festruct.NewTRestoreSnapshotResult_()
					res.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}
					return res, nil
				}

				env.fe.binlogs = []*festruct.TBinlog{
					makeViewBinlog(t, 101, festruct.TBinlogType_CREATE_TABLE, &record.CreateTable{
						DbId:      100,
						TableId:   viewIdA,
						TableName: "v",
						TableType: record.TableTypeView,
						Sql:       viewDefInitial,
					}),
					// Covered by partial backup commitSeq 103; must be filtered out after restore.
					makeViewBinlog(t, 102, festruct.TBinlogType_MODIFY_VIEW_DEF, &record.AlterView{
						DbId:          100,
						TableId:       viewIdA,
						InlineViewDef: "SELECT `a`, `c` FROM `src_db`.`base_tbl`",
					}),
					makeViewBinlog(t, 103, festruct.TBinlogType_MODIFY_TABLE_ADD_OR_DROP_COLUMNS, &record.ModifyTableAddOrDropColumns{
						DbId:    100,
						TableId: baseSrcId,
						RawSql:  "ALTER TABLE `base_tbl` DROP COLUMN `c`",
					}),
					// After backup barrier 103; must be replayed normally.
					makeViewBinlog(t, 104, festruct.TBinlogType_MODIFY_VIEW_DEF, &record.AlterView{
						DbId:          100,
						TableId:       viewIdA,
						InlineViewDef: viewDefLater,
					}),
				}
				dropLaterBinlog := makeViewBinlog(t, 105, festruct.TBinlogType_DROP_TABLE, &record.DropTable{
					DbId:      100,
					TableId:   viewIdA,
					TableName: "v",
					IsView:    true,
				})

				// Round 1: enters DBPartialSync.
				require.NoError(t, job.RunSyncRoundForTest())
				require.Equal(t, ccr.DBPartialSync, job.GetJobProgress().SyncState)

				if restartStage == "before_persist" {
					// Fail UpdateTable once during PersistRestoreInfo so WaitRestoreDone persists the
					// PersistRestoreInfo checkpoint, then simulate process restart before retry.
					env.destMeta.mu.Lock()
					env.destMeta.updateErrOnce = fmt.Errorf("transient FE error before persist")
					env.destMeta.mu.Unlock()
					for i := 0; i < 6 && job.GetJobProgress().SubSyncState != ccr.PersistRestoreInfo; i++ {
						require.NoError(t, job.RunSyncRoundForTest())
					}
					require.Equal(t, ccr.DBPartialSync, job.GetJobProgress().SyncState)
					require.Equal(t, ccr.PersistRestoreInfo, job.GetJobProgress().SubSyncState)
					require.Equal(t, 1, env.fe.restoreCalls)
					require.Positive(t, restoredDestId)
					job = env.reloadJob()
					require.Equal(t, ccr.DBPartialSync, job.GetJobProgress().SyncState)
					require.Equal(t, ccr.PersistRestoreInfo, job.GetJobProgress().SubSyncState)
					// Complete PersistRestoreInfo after restart.
					require.NoError(t, job.RunSyncRoundForTest())
					require.Equal(t, ccr.DBTablesIncrementalSync, job.GetJobProgress().SyncState)
					require.Equal(t, restoredDestId, job.GetJobProgress().TableMapping[viewIdA])
					require.Equal(t, "v", job.GetJobProgress().TableNameMapping[viewIdA])
					require.Equal(t, int64(103), job.GetJobProgress().TableCommitSeqMap[viewIdA])
				} else {
					for i := 0; i < 10 && job.GetJobProgress().SyncState == ccr.DBPartialSync; i++ {
						require.NoError(t, job.RunSyncRoundForTest())
					}
					require.Equal(t, ccr.DBTablesIncrementalSync, job.GetJobProgress().SyncState)
					require.Equal(t, 1, env.fe.restoreCalls)
					require.Equal(t, restoredDestId, job.GetJobProgress().TableMapping[viewIdA])
					require.Equal(t, "v", job.GetJobProgress().TableNameMapping[viewIdA])
					require.Equal(t, int64(103), job.GetJobProgress().TableCommitSeqMap[viewIdA])
					job = env.reloadJob()
				}

				// Replay up to seq 104 (after barrier ALTER VIEW).
				for i := 0; i < 10 && job.GetJobProgress().PrevCommitSeq < 104; i++ {
					require.NoError(t, job.RunSyncRoundForTest())
				}
				jp := job.GetJobProgress()
				require.Equal(t, int64(104), jp.PrevCommitSeq)
				require.Equal(t, restoredDestId, jp.TableMapping[viewIdA])
				vObj, ok := env.dest.byId(restoredDestId)
				require.True(t, ok)
				require.Equal(t, viewDefLater, vObj.def)
				require.Len(t, env.dest.alterViews, 1, "seq 102 alter must be filtered; only seq 104 should execute")

				// Replay seq 105 (DROP VIEW A) and verify generation-checked drop removes view and mappings.
				env.dest.mu.Lock()
				env.dest.dropViews = nil
				env.dest.mu.Unlock()
				env.fe.mu.Lock()
				env.fe.binlogs = append(env.fe.binlogs, dropLaterBinlog)
				env.fe.mu.Unlock()
				require.NoError(t, job.RunSyncRoundForTest())
				jp = job.GetJobProgress()
				require.Equal(t, int64(105), jp.PrevCommitSeq)
				_, exists := env.dest.byName("v")
				require.False(t, exists)
				_, hasMap := jp.TableMapping[viewIdA]
				require.False(t, hasMap)
				require.Equal(t, []string{"v"}, env.dest.dropViews)
			})
		}
	}
}

func TestDropViewGenerationCheckProtectsNewView(t *testing.T) {
	const (
		oldViewId int64 = 1010
		oldDestId int64 = 2010
		newViewId int64 = 1020
		newDestId int64 = 3020
	)

	for _, seperated := range []bool{false, true} {
		t.Run(fmt.Sprintf("seperated=%t", seperated), func(t *testing.T) {
			defer ccr.SetFeatureSeperatedHandlesForTest(seperated)()

			// Case 1: TableMapping only tracks new view B(1020 -> 3020). Old DROP VIEW A(1010) must NOT drop B.
			env, job := newViewTestEnv(t, map[int64]*viewDestObj{
				newDestId: {id: newDestId, name: "v", kind: record.TableTypeView, def: "SELECT b FROM base_tbl"},
			}, func(p *ccr.JobProgress) {
				p.TableMapping = map[int64]int64{newViewId: newDestId}
				p.TableNameMapping = map[int64]string{newViewId: "v"}
				p.TableCommitSeqMap = map[int64]int64{oldViewId: math.MaxInt64, newViewId: 105}
			})

			dropOld := makeViewBinlog(t, 102, festruct.TBinlogType_DROP_TABLE, &record.DropTable{
				DbId:      100,
				TableId:   oldViewId,
				TableName: "v",
				IsView:    true,
			})
			require.NoError(t, job.HandleBinlogForTest(dropOld))
			vObj, ok := env.dest.byId(newDestId)
			require.True(t, ok, "new view B must stay intact when old view A is unmapped")
			require.Equal(t, "v", vObj.name)
			require.Empty(t, env.dest.dropViews)
			_, hasOldSeq := job.GetJobProgress().TableCommitSeqMap[oldViewId]
			require.False(t, hasOldSeq, "old view commit seq sentinel must be cleaned")
			require.Equal(t, newDestId, job.GetJobProgress().TableMapping[newViewId])

			// Case 2: TableMapping still has stale A -> oldDestId(2010), which is already gone on dest,
			// while same name "v" now belongs to newDestId(3020). Must skip DropView and keep B intact.
			jp := job.GetJobProgress()
			jp.PrevCommitSeq = 102
			jp.CommitSeq = 102
			jp.TableMapping[oldViewId] = oldDestId
			jp.TableNameMapping[oldViewId] = "v"
			jp.TableCommitSeqMap[oldViewId] = math.MaxInt64
			jp.Persist()

			dropOld2 := makeViewBinlog(t, 103, festruct.TBinlogType_DROP_TABLE, &record.DropTable{
				DbId:      100,
				TableId:   oldViewId,
				TableName: "v",
				IsView:    true,
			})
			require.NoError(t, job.HandleBinlogForTest(dropOld2))
			vObj, ok = env.dest.byId(newDestId)
			require.True(t, ok, "new view B must stay intact when old dest id is already gone")
			require.Equal(t, "v", vObj.name)
			require.Empty(t, env.dest.dropViews)
			_, hasOldMap := job.GetJobProgress().TableMapping[oldViewId]
			require.False(t, hasOldMap)

			// Case 3: Mapped dest id exists under an unexpected name -> must refuse with ownership conflict.
			env.dest.mu.Lock()
			env.dest.objs[oldDestId] = &viewDestObj{id: oldDestId, name: "other_v", kind: record.TableTypeView}
			env.dest.mu.Unlock()
			jp = job.GetJobProgress()
			jp.PrevCommitSeq = 103
			jp.CommitSeq = 103
			jp.TableMapping[oldViewId] = oldDestId
			jp.TableNameMapping[oldViewId] = "v"
			jp.Persist()

			dropOld3 := makeViewBinlog(t, 104, festruct.TBinlogType_DROP_TABLE, &record.DropTable{
				DbId:      100,
				TableId:   oldViewId,
				TableName: "v",
				IsView:    true,
			})
			err := job.HandleBinlogForTest(dropOld3)
			require.Error(t, err)
			require.Contains(t, err.Error(), "CCR_MANUAL_INTERVENTION")
			require.Empty(t, env.dest.dropViews)
			require.Equal(t, oldDestId, job.GetJobProgress().TableMapping[oldViewId])

			// Case 4: Mapped dest id exists and matches expected name -> drops verified view cleanly.
			env.dest.mu.Lock()
			delete(env.dest.objs, newDestId)
			env.dest.objs[oldDestId] = &viewDestObj{id: oldDestId, name: "v", kind: record.TableTypeView}
			env.dest.mu.Unlock()
			jp = job.GetJobProgress()
			jp.PrevCommitSeq = 104
			jp.CommitSeq = 104
			jp.Persist()

			dropOld4 := makeViewBinlog(t, 105, festruct.TBinlogType_DROP_TABLE, &record.DropTable{
				DbId:      100,
				TableId:   oldViewId,
				TableName: "v",
				IsView:    true,
			})
			require.NoError(t, job.HandleBinlogForTest(dropOld4))
			_, exists := env.dest.byId(oldDestId)
			require.False(t, exists)
			require.Equal(t, []string{"v"}, env.dest.dropViews)
			_, hasOldMap = job.GetJobProgress().TableMapping[oldViewId]
			require.False(t, hasOldMap)

			// Case 5: Stale CREATE VIEW A replayed when dest already holds managed view B(3020) and A is dropped on src.
			// Must NOT run FeatureCreateViewDropExists DropView("v") on B.
			prevDropExists := ccr.FeatureCreateViewDropExists
			ccr.FeatureCreateViewDropExists = true
			defer func() { ccr.FeatureCreateViewDropExists = prevDropExists }()

			env.dest.mu.Lock()
			env.dest.objs[newDestId] = &viewDestObj{id: newDestId, name: "v", kind: record.TableTypeView, def: "SELECT b FROM base_tbl"}
			env.dest.dropViews = nil
			env.dest.mu.Unlock()
			env.fe.droppedTables = []int64{oldViewId}
			env.fe.droppedTableMap = map[int64]int64{oldViewId: 102}

			jp = job.GetJobProgress()
			jp.PrevCommitSeq = 100
			jp.CommitSeq = 100
			jp.TableMapping = map[int64]int64{newViewId: newDestId}
			jp.TableNameMapping = map[int64]string{newViewId: "v"}
			jp.TableCommitSeqMap = map[int64]int64{newViewId: 105}
			jp.Persist()

			staleCreate := makeViewBinlog(t, 101, festruct.TBinlogType_CREATE_TABLE, &record.CreateTable{
				DbId:      100,
				TableId:   oldViewId,
				TableName: "v",
				TableType: record.TableTypeView,
				Sql:       "CREATE VIEW `v` AS SELECT `a`, `c` FROM `src_db`.`base_tbl`",
			})
			require.NoError(t, job.HandleBinlogForTest(staleCreate))
			vObj, ok = env.dest.byId(newDestId)
			require.True(t, ok, "managed new view B must survive stale CREATE VIEW A")
			require.Equal(t, "SELECT b FROM base_tbl", vObj.def)
			require.Empty(t, env.dest.dropViews)
			require.Equal(t, int64(101), job.GetJobProgress().TableCommitSeqMap[oldViewId])
		})
	}
}

func TestViewPartialSyncIdMismatchNotDroppedFallsBackToFullSync(t *testing.T) {
	const (
		oldViewId int64 = 1010
		oldDestId int64 = 2010
		newViewId int64 = 1020
	)
	env, job := newViewTestEnv(t, map[int64]*viewDestObj{
		oldDestId: {id: oldDestId, name: "v", kind: record.TableTypeView},
	}, func(p *ccr.JobProgress) {
		p.SyncState = ccr.DBPartialSync
		p.SubSyncState = ccr.GetSnapshotInfo
		p.CommitSeq = 101
		p.PrevCommitSeq = 100
		p.PersistData = "snap_view_mismatch"
		p.TableMapping = map[int64]int64{oldViewId: oldDestId}
		p.TableNameMapping = map[int64]string{oldViewId: "v"}
		p.PartialSyncData = &ccr.JobPartialSyncData{
			TableId: oldViewId,
			Table:   "v",
			IsView:  true,
		}
	})

	// Source reports a different view ID for "v", yet oldViewId is not marked dropped.
	env.fe.onGetSnapshot = func(string) (*festruct.TGetSnapshotResult_, error) {
		return makeViewSnapshotResp(105, newViewId, "v"), nil
	}

	require.NoError(t, job.SyncOnceForTest())
	jp := job.GetJobProgress()
	require.Equal(t, ccr.DBFullSync, jp.SyncState)
	require.Equal(t, ccr.BeginCreateSnapshot, jp.SubSyncState)
	require.Contains(t, jp.PendingDropDestTables, ccr.PendingDropDestTable{
		DestTableId:   oldDestId,
		DestTableName: "v",
	})
	require.Equal(t, 0, env.fe.restoreCalls)
}
