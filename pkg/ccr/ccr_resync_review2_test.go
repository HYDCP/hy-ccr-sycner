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
package ccr

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/selectdb/ccr_syncer/pkg/ccr/base"
	"github.com/selectdb/ccr_syncer/pkg/ccr/record"
	"github.com/selectdb/ccr_syncer/pkg/rpc"
	festruct "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/frontendservice"
	tstatus "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/status"
	"github.com/selectdb/ccr_syncer/pkg/xerror"
)

// fakeDestCluster models the target cluster's table catalog and partition rows for end-to-end
// state-machine tests of partial/full restore, rename, drop and truncate.
type fakeDestCluster struct {
	mu              sync.Mutex
	tables          map[int64]string // destTableId -> tableName
	nextTableId     int64
	rows            map[string]int // partitionName -> row count
	droppedNames    []string
	truncateCnt     int
	renameCnt       int
	replaceCnt      int
	caseInsensitive bool
}

func (c *fakeDestCluster) nameEquals(a, b string) bool {
	if c.caseInsensitive {
		return strings.EqualFold(a, b)
	}
	return a == b
}

func newFakeDestCluster(initial map[int64]string) *fakeDestCluster {
	cp := make(map[int64]string, len(initial))
	for id, name := range initial {
		cp[id] = name
	}
	return &fakeDestCluster{
		tables:      cp,
		nextTableId: 2002,
		rows:        map[string]int{},
	}
}

func (c *fakeDestCluster) idByName(name string) (int64, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for id, n := range c.tables {
		if n == name {
			return id, true
		}
	}
	if c.caseInsensitive {
		for id, n := range c.tables {
			if strings.EqualFold(n, name) {
				return id, true
			}
		}
	}
	return 0, false
}

// exactExistsByName matches production Spec.CheckTableExistsByName (pkg/ccr/base/spec.go),
// which compares table names with strict string equality even when lower_case_table_names!=0.
func (c *fakeDestCluster) exactExistsByName(name string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, n := range c.tables {
		if n == name {
			return true
		}
	}
	return false
}

func (c *fakeDestCluster) nameById(id int64) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.tables[id]
}

func (c *fakeDestCluster) createTable(name string) int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	for id, n := range c.tables {
		if c.nameEquals(n, name) {
			return id
		}
	}
	id := c.nextTableId
	c.nextTableId++
	c.tables[id] = name
	return id
}

func (c *fakeDestCluster) dropByName(name string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.droppedNames = append(c.droppedNames, name)
	for id, n := range c.tables {
		if c.nameEquals(n, name) {
			delete(c.tables, id)
			return
		}
	}
}

func (c *fakeDestCluster) rename(from, to string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.renameCnt++
	var fromId int64
	for id, n := range c.tables {
		if c.nameEquals(n, to) {
			return xerror.Errorf(xerror.Normal, "target table %s already exists", to)
		}
		if c.nameEquals(n, from) {
			fromId = id
		}
	}
	if fromId == 0 {
		return xerror.Errorf(xerror.Normal, "table %s not found", from)
	}
	c.tables[fromId] = to
	return nil
}

func (c *fakeDestCluster) replace(from, to string, swap bool) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.replaceCnt++
	var fromId, toId int64
	for id, n := range c.tables {
		if c.nameEquals(n, from) {
			fromId = id
		}
		if c.nameEquals(n, to) {
			toId = id
		}
	}
	if fromId == 0 || toId == 0 {
		return xerror.Errorf(xerror.Normal, "replace %s -> %s failed: missing table", from, to)
	}
	if swap {
		c.tables[fromId] = to
		c.tables[toId] = from
	} else {
		delete(c.tables, toId)
		c.tables[fromId] = to
	}
	return nil
}

func (c *fakeDestCluster) snapshotTables() map[int64]string {
	c.mu.Lock()
	defer c.mu.Unlock()
	cp := make(map[int64]string, len(c.tables))
	for id, n := range c.tables {
		cp[id] = n
	}
	return cp
}

type fakeE2ESpecer struct {
	base.Specer
	mu             sync.Mutex
	isSrc          bool
	dest           *fakeDestCluster
	onCreatePart   func(snapshotName, table string, partitions []string) error
	onCreateFull   func(snapshotName string, tables []string) error
	onGetAllTables func() ([]string, error)
	onDropTable    func(tableName string) error
	backupFinished bool
}

func (s *fakeE2ESpecer) GetValidBackupJob(string) (string, error)  { return "", nil }
func (s *fakeE2ESpecer) GetValidRestoreJob(string) (string, error) { return "", nil }
func (s *fakeE2ESpecer) CheckBackupFinished(string) (bool, error)  { return true, nil }
func (s *fakeE2ESpecer) CheckRestoreFinished(string) (bool, error) { return true, nil }
func (s *fakeE2ESpecer) GetAllTables() ([]string, error) {
	if s.onGetAllTables != nil {
		return s.onGetAllTables()
	}
	if s.isSrc {
		return []string{"u"}, nil
	}
	return nil, nil
}
func (s *fakeE2ESpecer) GetAllViewsFromTable(string) ([]string, error) { return nil, nil }
func (s *fakeE2ESpecer) CheckDatabaseExists() (bool, error)            { return true, nil }
func (s *fakeE2ESpecer) IsEnableRestoreSnapshotCompression() (bool, error) {
	return false, nil
}
func (s *fakeE2ESpecer) CreatePartialSnapshot(snapshotName, table string, partitions []string) error {
	if s.onCreatePart != nil {
		return s.onCreatePart(snapshotName, table, partitions)
	}
	return nil
}
func (s *fakeE2ESpecer) CreateSnapshot(snapshotName string, tables []string) error {
	if s.onCreateFull != nil {
		return s.onCreateFull(snapshotName, tables)
	}
	return nil
}
func (s *fakeE2ESpecer) CheckTableExistsByName(name string) (bool, error) {
	// Mirror production Spec.CheckTableExistsByName (pkg/ccr/base/spec.go:707): strict `==` comparison.
	return s.dest.exactExistsByName(name), nil
}
func (s *fakeE2ESpecer) RenameTableWithName(oldName, newName string) error {
	return s.dest.rename(oldName, newName)
}
func (s *fakeE2ESpecer) RenameTable(destTableName string, r *record.RenameTable) error {
	return s.dest.rename(destTableName, r.NewTableName)
}
func (s *fakeE2ESpecer) ReplaceTable(fromName, toName string, swap bool) error {
	return s.dest.replace(fromName, toName, swap)
}
func (s *fakeE2ESpecer) DropTable(tableName string, force bool) error {
	if s.onDropTable != nil {
		if err := s.onDropTable(tableName); err != nil {
			return err
		}
	}
	s.dest.dropByName(tableName)
	return nil
}
func (s *fakeE2ESpecer) TruncateTable(destTableName string, truncate *record.TruncateTable) error {
	s.dest.mu.Lock()
	defer s.dest.mu.Unlock()
	s.dest.truncateCnt++
	for k := range s.dest.rows {
		s.dest.rows[k] = 0
	}
	return nil
}

type fakeE2ESpecerFactory struct {
	src  *fakeE2ESpecer
	dest *fakeE2ESpecer
}

func (f *fakeE2ESpecerFactory) NewSpecer(spec *base.Spec) base.Specer {
	if spec.Host == "src" {
		return f.src
	}
	return f.dest
}

type fakeE2EMeta struct {
	*fakeResyncMeta
	dest *fakeDestCluster
}

func (m *fakeE2EMeta) GetTableNameById(tableId int64) (string, error) {
	if m.dest != nil {
		m.mu.Lock()
		err := m.tableNameErr
		m.mu.Unlock()
		if err != nil {
			return "", err
		}
		return m.dest.nameById(tableId), nil
	}
	return m.fakeResyncMeta.GetTableNameById(tableId)
}

func (m *fakeE2EMeta) GetTableId(tableName string) (int64, error) {
	if m.dest != nil {
		id, ok := m.dest.idByName(tableName)
		if !ok {
			return 0, xerror.Errorf(xerror.Meta, "table %s not found", tableName)
		}
		return id, nil
	}
	return 0, xerror.Errorf(xerror.Meta, "unexpected GetTableId(%s)", tableName)
}

func (m *fakeE2EMeta) UpdateTable(tableName string, _ int64) (*TableMeta, error) {
	if m.dest != nil {
		id, ok := m.dest.idByName(tableName)
		if !ok {
			return nil, xerror.Errorf(xerror.Meta, "table %s not found", tableName)
		}
		return &TableMeta{Id: id, Name: tableName}, nil
	}
	return nil, xerror.Errorf(xerror.Meta, "unexpected UpdateTable(%s)", tableName)
}

func (m *fakeE2EMeta) GetTables() (map[int64]*TableMeta, error) {
	if m.dest != nil {
		out := make(map[int64]*TableMeta)
		for id, name := range m.dest.snapshotTables() {
			out[id] = &TableMeta{Id: id, Name: name, Type: record.TableTypeOlap}
		}
		return out, nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[int64]*TableMeta, len(m.tableNames))
	for id, name := range m.tableNames {
		out[id] = &TableMeta{Id: id, Name: name, Type: record.TableTypeOlap}
	}
	return out, nil
}

func (m *fakeE2EMeta) IsTableNameCaseInsensitive() (bool, error) {
	if m.dest != nil {
		return m.dest.caseInsensitive, nil
	}
	return false, nil
}

func (m *fakeE2EMeta) ClearTable(string, string) {}
func (m *fakeE2EMeta) ClearDB(string)            {}

func (m *fakeE2EMeta) ShowTables() ([]string, error) {
	if m.dest != nil {
		var names []string
		for _, n := range m.dest.snapshotTables() {
			names = append(names, n)
		}
		sort.Strings(names)
		return names, nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	var names []string
	for _, n := range m.tableNames {
		names = append(names, n)
	}
	sort.Strings(names)
	return names, nil
}

func (m *fakeE2EMeta) GetBackends() ([]*base.Backend, error) {
	return []*base.Backend{{Id: 1, Host: "127.0.0.1", HttpPort: 8040}}, nil
}

func (m *fakeE2EMeta) GetMasterToken(rpc.IRpcFactory) (string, error) { return "tok", nil }
func (m *fakeE2EMeta) GetFrontends() ([]*base.Frontend, error) {
	return []*base.Frontend{{Host: "src", Port: "9030", ThriftPort: "9020"}}, nil
}

type fakeE2EMetaFactory struct {
	src  *fakeE2EMeta
	dest *fakeE2EMeta
}

func (f *fakeE2EMetaFactory) NewMeta(spec *base.Spec) Metaer {
	if spec.Host == "src" {
		return f.src
	}
	return f.dest
}

type fakeE2EFeRpc struct {
	*fakeReviewFeRpc
	dest             *fakeDestCluster
	onGetBinlog      func(commitSeq int64) (*festruct.TGetBinlogResult_, error)
	onGetSnapshot    func(snapshotName string) (*festruct.TGetSnapshotResult_, error)
	onRestore        func(req *rpc.RestoreSnapshotRequest) (*festruct.TRestoreSnapshotResult_, error)
	restoreCalls     int
	lastRestoreReq   *rpc.RestoreSnapshotRequest
	getSnapshotCalls int
}

func (f *fakeE2EFeRpc) GetBinlog(spec *base.Spec, commitSeq int64, batchSize int64) (*festruct.TGetBinlogResult_, error) {
	if f.onGetBinlog != nil {
		return f.onGetBinlog(commitSeq)
	}
	return f.fakeReviewFeRpc.GetBinlog(spec, commitSeq, batchSize)
}

func (f *fakeE2EFeRpc) GetSnapshot(spec *base.Spec, snapshotName string, compress bool) (*festruct.TGetSnapshotResult_, error) {
	f.getSnapshotCalls++
	if f.onGetSnapshot != nil {
		return f.onGetSnapshot(snapshotName)
	}
	return nil, xerror.Errorf(xerror.Normal, "unexpected GetSnapshot(%s)", snapshotName)
}

func (f *fakeE2EFeRpc) RestoreSnapshot(spec *base.Spec, req *rpc.RestoreSnapshotRequest) (*festruct.TRestoreSnapshotResult_, error) {
	f.restoreCalls++
	f.lastRestoreReq = req
	if f.onRestore != nil {
		return f.onRestore(req)
	}
	resp := festruct.NewTRestoreSnapshotResult_()
	resp.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}
	return resp, nil
}

type fakeE2ERpcFactory struct {
	fe *fakeE2EFeRpc
}

func (f *fakeE2ERpcFactory) NewFeRpc(*base.Spec) (rpc.IFeRpc, error) { return f.fe, nil }
func (f *fakeE2ERpcFactory) NewBeRpc(*base.Backend) (rpc.IBeRpc, error) {
	panic("fake: NewBeRpc is not expected")
}

func makeRenameTableBinlog(t *testing.T, commitSeq, tableId int64, oldName, newName string) *festruct.TBinlog {
	t.Helper()
	raw, err := json.Marshal(&record.RenameTable{
		TableId:      tableId,
		OldTableName: oldName,
		NewTableName: newName,
	})
	if err != nil {
		t.Fatalf("marshal RenameTable: %v", err)
	}
	data := string(raw)
	typ := festruct.TBinlogType_RENAME_TABLE
	return &festruct.TBinlog{
		CommitSeq: &commitSeq,
		Type:      &typ,
		Data:      &data,
	}
}

func makeTruncateTableBinlog(t *testing.T, commitSeq, tableId int64, tableName string, partitions []string) *festruct.TBinlog {
	t.Helper()
	rawSql := ""
	if len(partitions) > 0 {
		rawSql = fmt.Sprintf("PARTITIONS (%s)", partitions[0])
	}
	raw, err := json.Marshal(&record.TruncateTable{
		TableId:       tableId,
		TableName:     tableName,
		IsEntireTable: len(partitions) == 0,
		RawSql:        rawSql,
	})
	if err != nil {
		t.Fatalf("marshal TruncateTable: %v", err)
	}
	data := string(raw)
	typ := festruct.TBinlogType_TRUNCATE_TABLE
	return &festruct.TBinlog{
		CommitSeq: &commitSeq,
		Type:      &typ,
		Data:      &data,
	}
}

func makeSnapshotResp(t *testing.T, commitSeq int64, tableName string, tableId int64, partIds map[string]int64) *festruct.TGetSnapshotResult_ {
	t.Helper()
	parts := make(map[string]any, len(partIds))
	for name, id := range partIds {
		parts[name] = map[string]any{"id": id}
	}
	jobInfo := map[string]any{
		"name":   "snap",
		"db":     "src_db",
		"db_id":  1,
		"status": "OK",
		"backup_objects": map[string]any{
			tableName: map[string]any{
				"id":         tableId,
				"partitions": parts,
			},
		},
		"new_backup_objects": map[string]any{
			"views": []any{},
		},
		"table_commit_seq_map": map[string]int64{
			fmt.Sprintf("%d", tableId): commitSeq,
		},
	}
	raw, err := json.Marshal(jobInfo)
	if err != nil {
		t.Fatalf("marshal jobInfo: %v", err)
	}
	resp := festruct.NewTGetSnapshotResult_()
	resp.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}
	resp.JobInfo = raw
	resp.CommitSeq = &commitSeq
	return resp
}

// ----------------------------------------------------------------
// Issue 1 (xuchenhao P1): Rename t -> u then DROP u before backup.
// DROP_TABLE carries "u"; target still has t:2001 and an unrelated u:9001.
// ----------------------------------------------------------------

func TestCcrResyncDropTableAfterRenameDoesNotDropUnrelatedTable(t *testing.T) {
	for _, tc := range []struct {
		name            string
		droppedTableMap map[int64]int64
	}{
		{name: "with_drop_seq", droppedTableMap: map[int64]int64{resyncSrcTableId: 102}},
		{name: "without_drop_seq_old_fe", droppedTableMap: nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dest := newFakeDestCluster(map[int64]string{
				resyncDestTableId: "t",
				9001:              "u",
			})
			f := newResyncFixture(t)
			srcSpec := &fakeE2ESpecer{
				isSrc: true,
				onCreatePart: func(string, string, []string) error {
					return base.ErrBackupTableNotFound
				},
			}
			destSpec := &fakeE2ESpecer{dest: dest}
			srcMeta := &fakeE2EMeta{fakeResyncMeta: f.srcMeta}
			destMeta := &fakeE2EMeta{fakeResyncMeta: f.destMeta, dest: dest}
			fe := &fakeE2EFeRpc{fakeReviewFeRpc: &fakeReviewFeRpc{fakeResyncFeRpc: f.fe, nextTxnId: 500}, dest: dest}
			thrift := &fakeReviewThriftMetaFactory{
				env:             f.env,
				droppedTables:   map[int64]struct{}{resyncSrcTableId: {}},
				droppedTableMap: tc.droppedTableMap,
			}
			f.factory = NewFactory(
				&fakeE2ERpcFactory{fe: fe},
				&fakeE2EMetaFactory{src: srcMeta, dest: destMeta},
				&fakeE2ESpecerFactory{src: srcSpec, dest: destSpec},
				thrift,
			)

			j := f.newJob(DBSync, "", "", nil)
			j.progress.TableNameMapping = map[int64]string{resyncSrcTableId: "t"}
			j.progress.Persist()

			if err := j.NewPartialSnapshot(resyncSrcTableId, "t", []string{"p1"}, false, false); err != nil {
				t.Fatalf("NewPartialSnapshot: %v", err)
			}
			if err := j.partialSync(); err != nil {
				t.Fatalf("partialSync: %v", err)
			}
			expectState(t, "after dropped partialSync", j.progress, DBTablesIncrementalSync, Done)

			// Replay seq 101 RENAME t -> u (filtered out by TableCommitSeqMap).
			j.progress.CommitSeq = 101
			if err := j.handleRenameTable(makeRenameTableBinlog(t, 101, resyncSrcTableId, "t", "u")); err != nil {
				t.Fatalf("handleRenameTable: %v", err)
			}
			j.afterHandleBinlog(101)

			// Replay seq 102 DROP_TABLE carrying the post-rename name "u".
			j.progress.CommitSeq = 102
			if err := j.handleDropTable(makeDropTableBinlog(t, 102, resyncSrcTableId, "u")); err != nil {
				t.Fatalf("handleDropTable: %v", err)
			}
			j.afterHandleBinlog(102)

			gotTables := dest.snapshotTables()
			if len(gotTables) != 1 || gotTables[9001] != "u" {
				t.Fatalf("dest tables = %v, want only {9001: u}", gotTables)
			}
			if _, ok := j.progress.TableMapping[resyncSrcTableId]; ok {
				t.Fatalf("TableMapping still contains %d", resyncSrcTableId)
			}
			if _, ok := j.progress.TableCommitSeqMap[resyncSrcTableId]; ok {
				t.Fatalf("TableCommitSeqMap still contains %d", resyncSrcTableId)
			}
			if j.progress.SyncState != DBIncrementalSync {
				t.Fatalf("SyncState = %s, want %s", j.progress.SyncState, DBIncrementalSync)
			}
		})
	}
}

func TestCcrResyncDropTableWhenMappedDestAlreadyGoneDoesNotDropUnrelatedTable(t *testing.T) {
	// Mapped target table 2001 is already gone, while an unrelated table u:9001 exists.
	// DROP_TABLE(1001, "u") must NOT drop u:9001, and should clear stale mappings.
	dest := newFakeDestCluster(map[int64]string{
		9001: "u",
	})
	f := newResyncFixture(t)
	srcMeta := &fakeE2EMeta{fakeResyncMeta: f.srcMeta}
	destMeta := &fakeE2EMeta{fakeResyncMeta: f.destMeta, dest: dest}
	fe := &fakeE2EFeRpc{fakeReviewFeRpc: &fakeReviewFeRpc{fakeResyncFeRpc: f.fe, nextTxnId: 500}, dest: dest}
	f.factory = NewFactory(
		&fakeE2ERpcFactory{fe: fe},
		&fakeE2EMetaFactory{src: srcMeta, dest: destMeta},
		&fakeE2ESpecerFactory{src: &fakeE2ESpecer{isSrc: true}, dest: &fakeE2ESpecer{dest: dest}},
		&fakeReviewThriftMetaFactory{env: f.env},
	)

	j := f.newJob(DBSync, "", "", nil)
	j.progress.TableNameMapping = map[int64]string{resyncSrcTableId: "t"}
	j.progress.CommitSeq = 102
	j.progress.Persist()

	if err := j.handleDropTable(makeDropTableBinlog(t, 102, resyncSrcTableId, "u")); err != nil {
		t.Fatalf("handleDropTable: %v", err)
	}
	gotTables := dest.snapshotTables()
	if len(gotTables) != 1 || gotTables[9001] != "u" {
		t.Fatalf("dest tables = %v, want {9001: u} untouched", gotTables)
	}
	if _, ok := j.progress.TableMapping[resyncSrcTableId]; ok {
		t.Fatalf("TableMapping still contains %d", resyncSrcTableId)
	}
}

func TestCcrResyncRenamedTableRefusesToOverwriteExistingTargetTable(t *testing.T) {
	// Target already has an unrelated table u:9001; source renamed t (1001 -> 2001) to u.
	// handlePartialSyncTableNotFound must refuse to overwrite u:9001 and keep t:2001 untouched.
	dest := newFakeDestCluster(map[int64]string{
		resyncDestTableId: "t",
		9001:              "u",
	})
	f := newResyncFixture(t)
	f.srcMeta.tableNames[resyncSrcTableId] = "u"
	srcSpec := &fakeE2ESpecer{
		isSrc: true,
		onCreatePart: func(string, string, []string) error {
			return base.ErrBackupTableNotFound
		},
	}
	destSpec := &fakeE2ESpecer{dest: dest}
	srcMeta := &fakeE2EMeta{fakeResyncMeta: f.srcMeta}
	destMeta := &fakeE2EMeta{fakeResyncMeta: f.destMeta, dest: dest}
	fe := &fakeE2EFeRpc{fakeReviewFeRpc: &fakeReviewFeRpc{fakeResyncFeRpc: f.fe, nextTxnId: 500}, dest: dest}
	f.factory = NewFactory(
		&fakeE2ERpcFactory{fe: fe},
		&fakeE2EMetaFactory{src: srcMeta, dest: destMeta},
		&fakeE2ESpecerFactory{src: srcSpec, dest: destSpec},
		&fakeReviewThriftMetaFactory{env: f.env},
	)

	j := f.newJob(DBSync, "", "", nil)
	j.progress.TableNameMapping = map[int64]string{resyncSrcTableId: "t"}
	j.progress.Persist()

	if err := j.NewPartialSnapshot(resyncSrcTableId, "t", []string{"p1"}, false, false); err != nil {
		t.Fatalf("NewPartialSnapshot: %v", err)
	}
	if err := j.partialSync(); err == nil {
		t.Fatalf("expected error when renamed target table name u is occupied by unrelated table 9001")
	}
	gotTables := dest.snapshotTables()
	if gotTables[resyncDestTableId] != "t" || gotTables[9001] != "u" {
		t.Fatalf("dest tables modified unexpectedly: %v", gotTables)
	}
}

func TestCcrResyncDropTableStopsWhenMappedDestNameUnexpected(t *testing.T) {
	// Target table 2001 has unexpected name "z" (neither expected "t" nor binlog name "u"),
	// while unrelated u:9001 exists. DROP must stop with error and preserve TableMapping.
	dest := newFakeDestCluster(map[int64]string{
		resyncDestTableId: "z",
		9001:              "u",
	})
	f := newResyncFixture(t)
	srcMeta := &fakeE2EMeta{fakeResyncMeta: f.srcMeta}
	destMeta := &fakeE2EMeta{fakeResyncMeta: f.destMeta, dest: dest}
	fe := &fakeE2EFeRpc{fakeReviewFeRpc: &fakeReviewFeRpc{fakeResyncFeRpc: f.fe, nextTxnId: 500}, dest: dest}
	f.factory = NewFactory(
		&fakeE2ERpcFactory{fe: fe},
		&fakeE2EMetaFactory{src: srcMeta, dest: destMeta},
		&fakeE2ESpecerFactory{src: &fakeE2ESpecer{isSrc: true}, dest: &fakeE2ESpecer{dest: dest}},
		&fakeReviewThriftMetaFactory{env: f.env},
	)

	j := f.newJob(DBSync, "", "", nil)
	j.progress.TableNameMapping = map[int64]string{resyncSrcTableId: "t"}
	j.progress.CommitSeq = 102
	j.progress.Persist()

	if err := j.handleDropTable(makeDropTableBinlog(t, 102, resyncSrcTableId, "u")); err == nil {
		t.Fatalf("expected error when mapped dest table name does not match expected or binlog name")
	}
	gotTables := dest.snapshotTables()
	if gotTables[resyncDestTableId] != "z" || gotTables[9001] != "u" {
		t.Fatalf("dest tables modified unexpectedly: %v", gotTables)
	}
	if j.progress.TableMapping[resyncSrcTableId] != resyncDestTableId {
		t.Fatalf("TableMapping lost on error: %v", j.progress.TableMapping)
	}
}

// ----------------------------------------------------------------
// Issue 2 (xuchenhao P2): Rename t -> u before backup under default config
// (featureCleanTableAndPartitions == false). Old target table t:2001 must be
// removed cleanly (including across restart) while unrelated tables stay intact.
// ----------------------------------------------------------------

func TestCcrResyncRenamedTableCleansOldTargetTableEndToEnd(t *testing.T) {
	oldClean := featureCleanTableAndPartitions
	featureCleanTableAndPartitions = false
	t.Cleanup(func() { featureCleanTableAndPartitions = oldClean })

	dest := newFakeDestCluster(map[int64]string{
		resyncDestTableId: "t",
		9001:              "independent_tbl",
	})
	f := newResyncFixture(t)
	f.srcMeta.tableNames[resyncSrcTableId] = "u"
	f.destMeta.partitionNames[3001] = "p1"

	srcSpec := &fakeE2ESpecer{
		isSrc: true,
		onCreatePart: func(snapshotName, table string, partitions []string) error {
			if table == "t" {
				return base.ErrBackupTableNotFound
			}
			if table != "u" || len(partitions) != 0 {
				return xerror.Errorf(xerror.Normal, "unexpected partial snapshot for table=%s partitions=%v", table, partitions)
			}
			return nil
		},
	}
	destSpec := &fakeE2ESpecer{dest: dest}
	srcMeta := &fakeE2EMeta{fakeResyncMeta: f.srcMeta}
	destMeta := &fakeE2EMeta{fakeResyncMeta: f.destMeta, dest: dest}
	fe := &fakeE2EFeRpc{
		fakeReviewFeRpc: &fakeReviewFeRpc{fakeResyncFeRpc: f.fe, nextTxnId: 500},
		dest:            dest,
		onGetSnapshot: func(snapshotName string) (*festruct.TGetSnapshotResult_, error) {
			return makeSnapshotResp(t, 102, "u", resyncSrcTableId, map[string]int64{"p1": 4001}), nil
		},
		onRestore: func(req *rpc.RestoreSnapshotRequest) (*festruct.TRestoreSnapshotResult_, error) {
			// Restore creates alias table (or table directly if no alias).
			for _, ref := range req.TableRefs {
				if ref.IsSetAliasName() && ref.GetAliasName() != "" {
					dest.createTable(ref.GetAliasName())
				} else if ref.IsSetTable() {
					dest.createTable(ref.GetTable())
				}
			}
			if len(req.TableRefs) == 0 {
				dest.createTable("u")
			}
			resp := festruct.NewTRestoreSnapshotResult_()
			resp.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}
			return resp, nil
		},
	}
	thrift := &fakeReviewThriftMetaFactory{env: f.env}
	f.factory = NewFactory(
		&fakeE2ERpcFactory{fe: fe},
		&fakeE2EMetaFactory{src: srcMeta, dest: destMeta},
		&fakeE2ESpecerFactory{src: srcSpec, dest: destSpec},
		thrift,
	)

	j := f.newJob(DBSync, "", "", &ccrResync{
		TableId:          resyncSrcTableId,
		DestPartitionIds: []int64{3001},
		SrcPartitionIds:  map[int64]int64{3001: 4001},
	})
	j.progress.TableNameMapping = map[int64]string{resyncSrcTableId: "t"}
	j.progress.Persist()

	// Step 1: startCcrResync -> DBPartialSync/BeginCreateSnapshot for "t".
	if err := j.startCcrResync(); err != nil {
		t.Fatalf("startCcrResync: %v", err)
	}
	// Step 2: CreatePartialSnapshot("t") -> ErrBackupTableNotFound -> switches to "u".
	if err := j.partialSync(); err != nil {
		t.Fatalf("partialSync (table not found -> rename): %v", err)
	}
	// Restart between rename discovery and restore to verify OldDestTableId/Name survives persistence.
	j = f.restart(j)

	// Simulate crash before dropping old table: first drop fails transiently, then we restart.
	failOnce := true
	destSpec.onDropTable = func(tableName string) error {
		if tableName == "t" && failOnce {
			failOnce = false
			return xerror.Errorf(xerror.Normal, "transient drop error before restart")
		}
		return nil
	}

	// Drive partialSync; must stay in DBPartialSync (never fall back to DBFullSync).
	var lastErr error
	for step := 0; step < 15 && j.progress.SyncState == DBPartialSync; step++ {
		lastErr = j.partialSync()
		if lastErr != nil {
			break
		}
	}
	if lastErr == nil {
		t.Fatalf("expected injected transient drop error to trigger restart branch")
	}
	// Restart after alias swap succeeded and transient drop failed: must still remove old table "t".
	j = f.restart(j)
	for step := 0; step < 10 && j.progress.SyncState == DBPartialSync; step++ {
		if err := j.partialSync(); err != nil {
			t.Fatalf("restarted partialSync: %v", err)
		}
	}
	if j.progress.SyncState != DBTablesIncrementalSync && j.progress.SyncState != DBIncrementalSync {
		t.Fatalf("expected partial sync restore to finish and return to incremental sync, got %s/%s",
			j.progress.SyncState, j.progress.SubSyncState)
	}

	// Back in incremental sync: replay seq 101 RENAME t -> u and advance to 102.
	j.progress.CommitSeq = 101
	if err := j.handleRenameTable(makeRenameTableBinlog(t, 101, resyncSrcTableId, "t", "u")); err != nil {
		t.Fatalf("handleRenameTable: %v", err)
	}
	j.afterHandleBinlog(101)
	j.progress.CommitSeq = 102
	j.afterHandleBinlog(102)

	gotTables := dest.snapshotTables()
	if len(gotTables) != 2 {
		t.Fatalf("dest tables = %v, want exactly 2 tables (u and independent_tbl, no leftover t)", gotTables)
	}
	uId, ok := dest.idByName("u")
	if !ok {
		t.Fatalf("renamed table u missing from dest: %v", gotTables)
	}
	if _, hasOld := dest.idByName("t"); hasOld {
		t.Fatalf("old target table t still exists in dest: %v", gotTables)
	}
	if gotTables[9001] != "independent_tbl" {
		t.Fatalf("independent table affected: %v", gotTables)
	}
	if j.progress.TableMapping[resyncSrcTableId] != uId {
		t.Fatalf("TableMapping[%d] = %d, want %d", resyncSrcTableId, j.progress.TableMapping[resyncSrcTableId], uId)
	}
	if j.progress.TableNameMapping[resyncSrcTableId] != "u" {
		t.Fatalf("TableNameMapping[%d] = %q, want u", resyncSrcTableId, j.progress.TableNameMapping[resyncSrcTableId])
	}
}

// ----------------------------------------------------------------
// Issue 3 (wenzhenghu P1): Source TRUNCATEs same-name partition p1 (4001 -> 4002)
// and writes 1 row at seq 102 before resync backup runs.
// After restore + restart + replay of 101 (TRUNCATE) and 102 (UPSERT), p1 must
// keep 1 row (not get truncated to 0 while skipping seq 102).
// ----------------------------------------------------------------

func TestCcrResyncTruncateSameNamePartitionBeforeBackup(t *testing.T) {
	for _, pipeline := range []bool{false, true} {
		name := "classic"
		if pipeline {
			name = "pipeline"
		}
		t.Run(name, func(t *testing.T) {
			withFlag(t, resyncNotContinuousPartitions, true)
			withPipelineCommit(t, pipeline)

			dest := newFakeDestCluster(map[int64]string{
				resyncDestTableId: "t",
			})
			f := newResyncFixture(t)
			f.destMeta.partitionNames[3001] = "p1"

			var createdPartitions [][]string
			srcSpec := &fakeE2ESpecer{
				isSrc: true,
				onCreatePart: func(snapshotName, table string, partitions []string) error {
					cp := append([]string(nil), partitions...)
					sort.Strings(cp)
					createdPartitions = append(createdPartitions, cp)
					return nil
				},
			}
			destSpec := &fakeE2ESpecer{dest: dest}
			srcMeta := &fakeE2EMeta{fakeResyncMeta: f.srcMeta}
			destMeta := &fakeE2EMeta{fakeResyncMeta: f.destMeta, dest: dest}
			fe := &fakeE2EFeRpc{
				fakeReviewFeRpc: &fakeReviewFeRpc{fakeResyncFeRpc: f.fe, nextTxnId: 500},
				dest:            dest,
				onGetSnapshot: func(snapshotName string) (*festruct.TGetSnapshotResult_, error) {
					// Source truncated p1 at seq 101 (4001 -> 4002) and inserted 1 row at seq 102;
					// snapshot taken at seq 104 contains p1 with the new source partition id 4002.
					return makeSnapshotResp(t, 104, "t", resyncSrcTableId, map[string]int64{"p1": 4002}), nil
				},
				onRestore: func(req *rpc.RestoreSnapshotRequest) (*festruct.TRestoreSnapshotResult_, error) {
					for _, ref := range req.TableRefs {
						if ref.IsSetAliasName() && ref.GetAliasName() != "" {
							dest.createTable(ref.GetAliasName())
						}
					}
					dest.mu.Lock()
					dest.rows["p1"] = 1 // Restored snapshot includes seq 102's 1 row.
					dest.mu.Unlock()
					resp := festruct.NewTRestoreSnapshotResult_()
					resp.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}
					return resp, nil
				},
			}
			thrift := &fakeReviewThriftMetaFactory{env: f.env}
			f.factory = NewFactory(
				&fakeE2ERpcFactory{fe: fe},
				&fakeE2EMetaFactory{src: srcMeta, dest: destMeta},
				&fakeE2ESpecerFactory{src: srcSpec, dest: destSpec},
				thrift,
			)

			// Plan resync via the real planCcrCommitResync path for commit 100 (srcPartId=4001, destPartId=3001).
			sources := []*festruct.TCcrPartitionSource{
				ccrSource(3001, 4001),
			}
			tableRecords := []*record.TableRecord{
				{
					Id:               resyncSrcTableId,
					PartitionRecords: []record.PartitionRecord{{Id: 4001}},
				},
			}
			j := f.newJob(DBSync, "", "", nil)
			j.progress.TableNameMapping = map[int64]string{resyncSrcTableId: "t"}
			resync := j.planCcrCommitResync(100, 700, tstatus.TStatusCode_OK, []int64{3001}, sources, tableRecords)
			if resync == nil {
				t.Fatalf("expected non-nil resync")
			}
			j.progress.CcrResync = resync
			j.progress.Persist()

			// Restart before starting resync to ensure SrcPartitionIds survives persistence.
			j = f.restart(j)
			if err := j.startCcrResync(); err != nil {
				t.Fatalf("startCcrResync: %v", err)
			}

			// Restart again before running partialSync to ensure ExpectedPartitionIds survives persistence.
			j = f.restart(j)
			for step := 0; step < 20 && j.progress.SyncState == DBPartialSync; step++ {
				if err := j.partialSync(); err != nil {
					t.Fatalf("partialSync step %d: %v", step, err)
				}
			}
			expectState(t, "after resync restore", j.progress, DBTablesIncrementalSync, Done)

			// Restart after restore completes, then replay seq 101 (TRUNCATE p1) and seq 102 (UPSERT p1).
			j = f.restart(j)

			j.progress.CommitSeq = 101
			if err := j.handleTruncateTable(makeTruncateTableBinlog(t, 101, resyncSrcTableId, "t", []string{"p1"})); err != nil {
				t.Fatalf("handleTruncateTable: %v", err)
			}
			j.afterHandleBinlog(101)

			// Check seq 102 UPSERT filtering (classic & pipeline both use getDbSyncTableRecords).
			upsert102 := &record.Upsert{
				CommitSeq: 102,
				TableRecords: map[int64]*record.TableRecord{
					resyncSrcTableId: {
						Id: resyncSrcTableId,
						PartitionRecords: []record.PartitionRecord{
							{Id: 4002, Version: 2},
						},
					},
				},
			}
			if recs := j.getDbSyncTableRecords(upsert102); len(recs) != 0 {
				t.Fatalf("expected seq 102 upsert already covered by table snapshot to be filtered, got %+v", recs)
			}
			j.progress.CommitSeq = 104
			j.afterHandleBinlog(104)

			dest.mu.Lock()
			gotRows := dest.rows["p1"]
			truncCnt := dest.truncateCnt
			dest.mu.Unlock()
			if truncCnt != 0 {
				t.Fatalf("TruncateTable was called %d times, want 0 (covered by whole-table resync)", truncCnt)
			}
			if len(createdPartitions) != 2 || len(createdPartitions[0]) != 1 || createdPartitions[0][0] != "p1" || len(createdPartitions[1]) != 0 {
				t.Fatalf("createdPartitions = %v, want [[p1] []] (partition sync then whole-table fallback)", createdPartitions)
			}
			if gotRows != 1 {
				t.Fatalf("dest p1 rows = %d, want 1", gotRows)
			}
			if j.progress.SyncState != DBIncrementalSync {
				t.Fatalf("SyncState = %s, want %s", j.progress.SyncState, DBIncrementalSync)
			}
		})
	}
}

func TestCcrResyncUnchangedPartitionIdStaysPartitionSync(t *testing.T) {
	// Positive control: when source partition p1 keeps its original id 4001, resync must stay
	// partition-level and not needlessly escalate to whole-table replace.
	dest := newFakeDestCluster(map[int64]string{resyncDestTableId: "t"})
	f := newResyncFixture(t)
	f.destMeta.partitionNames[3001] = "p1"

	var createdPartitions [][]string
	srcSpec := &fakeE2ESpecer{
		isSrc: true,
		onCreatePart: func(snapshotName, table string, partitions []string) error {
			createdPartitions = append(createdPartitions, append([]string(nil), partitions...))
			return nil
		},
	}
	destSpec := &fakeE2ESpecer{dest: dest}
	fe := &fakeE2EFeRpc{
		fakeReviewFeRpc: &fakeReviewFeRpc{fakeResyncFeRpc: f.fe, nextTxnId: 500},
		dest:            dest,
		onGetSnapshot: func(string) (*festruct.TGetSnapshotResult_, error) {
			return makeSnapshotResp(t, 104, "t", resyncSrcTableId, map[string]int64{"p1": 4001}), nil
		},
	}
	f.factory = NewFactory(
		&fakeE2ERpcFactory{fe: fe},
		&fakeE2EMetaFactory{
			src:  &fakeE2EMeta{fakeResyncMeta: f.srcMeta},
			dest: &fakeE2EMeta{fakeResyncMeta: f.destMeta, dest: dest},
		},
		&fakeE2ESpecerFactory{src: srcSpec, dest: destSpec},
		&fakeReviewThriftMetaFactory{env: f.env},
	)

	j := f.newJob(DBSync, "", "", &ccrResync{
		TableId:          resyncSrcTableId,
		DestPartitionIds: []int64{3001},
		SrcPartitionIds:  map[int64]int64{3001: 4001},
	})
	j.progress.TableNameMapping = map[int64]string{resyncSrcTableId: "t"}
	j.progress.Persist()

	if err := j.startCcrResync(); err != nil {
		t.Fatalf("startCcrResync: %v", err)
	}
	for step := 0; step < 15 && j.progress.SyncState == DBPartialSync; step++ {
		if err := j.partialSync(); err != nil {
			t.Fatalf("partialSync: %v", err)
		}
	}
	if len(createdPartitions) != 1 || len(createdPartitions[0]) != 1 || createdPartitions[0][0] != "p1" {
		t.Fatalf("createdPartitions = %v, want single partition sync [[p1]]", createdPartitions)
	}
	if j.progress.PartitionCommitSeqMap[4001] != 104 {
		t.Fatalf("PartitionCommitSeqMap[4001] = %d, want 104", j.progress.PartitionCommitSeqMap[4001])
	}
	if len(j.progress.TableCommitSeqMap) != 0 {
		t.Fatalf("TableCommitSeqMap = %v, want empty for partition-level sync", j.progress.TableCommitSeqMap)
	}
}

func TestCcrResyncPersistRestoreRefusesToOverwriteNewUnrelatedTable(t *testing.T) {
	// While rename partial sync (t -> u) runs, an unrelated table u:9001 is created on target.
	// PersistRestoreInfo must re-check u's ID before ReplaceTable and stop without touching u:9001,
	// even when OldDestTableId is 0 (old target table already gone, or new table with inverted
	// index not yet in TableMapping) and across a restart after rename detection.
	cases := []struct {
		name           string
		initialDest    map[int64]string
		initialMapping map[int64]int64
		withRestart    bool
		expectOldTable bool
	}{
		{
			name:           "old_dest_table_present",
			initialDest:    map[int64]string{resyncDestTableId: "t"},
			initialMapping: map[int64]int64{resyncSrcTableId: resyncDestTableId},
			withRestart:    true,
			expectOldTable: true,
		},
		{
			name:           "old_dest_table_already_gone",
			initialDest:    map[int64]string{},
			initialMapping: map[int64]int64{resyncSrcTableId: resyncDestTableId},
			withRestart:    true,
			expectOldTable: false,
		},
		{
			name:           "new_table_without_mapping_inverted_index",
			initialDest:    map[int64]string{},
			initialMapping: map[int64]int64{},
			withRestart:    true,
			expectOldTable: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dest := newFakeDestCluster(tc.initialDest)
			dest.nextTableId = 3000
			f := newResyncFixture(t)
			f.srcMeta.tableNames[resyncSrcTableId] = "u"
			f.destMeta.partitionNames[3001] = "p1"

			srcSpec := &fakeE2ESpecer{
				isSrc: true,
				onCreatePart: func(snapshotName, table string, partitions []string) error {
					if table == "t" {
						return base.ErrBackupTableNotFound
					}
					return nil
				},
			}
			destSpec := &fakeE2ESpecer{dest: dest}
			fe := &fakeE2EFeRpc{
				fakeReviewFeRpc: &fakeReviewFeRpc{fakeResyncFeRpc: f.fe, nextTxnId: 500},
				dest:            dest,
				onGetSnapshot: func(string) (*festruct.TGetSnapshotResult_, error) {
					return makeSnapshotResp(t, 102, "u", resyncSrcTableId, map[string]int64{"p1": 4001}), nil
				},
				onRestore: func(req *rpc.RestoreSnapshotRequest) (*festruct.TRestoreSnapshotResult_, error) {
					for _, ref := range req.TableRefs {
						if ref.IsSetAliasName() && ref.GetAliasName() != "" {
							dest.createTable(ref.GetAliasName())
						}
					}
					// Unrelated table u:9001 appears on target during restore!
					dest.mu.Lock()
					dest.tables[9001] = "u"
					dest.mu.Unlock()
					resp := festruct.NewTRestoreSnapshotResult_()
					resp.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}
					return resp, nil
				},
			}
			f.factory = NewFactory(
				&fakeE2ERpcFactory{fe: fe},
				&fakeE2EMetaFactory{
					src:  &fakeE2EMeta{fakeResyncMeta: f.srcMeta},
					dest: &fakeE2EMeta{fakeResyncMeta: f.destMeta, dest: dest},
				},
				&fakeE2ESpecerFactory{src: srcSpec, dest: destSpec},
				&fakeReviewThriftMetaFactory{env: f.env},
			)

			j := f.newJob(DBSync, "", "", nil)
			j.progress.TableMapping = tc.initialMapping
			j.progress.TableNameMapping = map[int64]string{resyncSrcTableId: "t"}
			j.progress.Persist()

			if err := j.NewPartialSnapshot(resyncSrcTableId, "t", nil, true, false); err != nil {
				t.Fatalf("NewPartialSnapshot: %v", err)
			}
			// Step 1: backup of "t" hits ErrBackupTableNotFound -> detects rename t -> u and persists Renamed=true.
			if err := j.partialSync(); err != nil {
				t.Fatalf("partialSync rename detection: %v", err)
			}
			if !j.progress.PartialSyncData.Renamed || j.progress.PartialSyncData.Table != "u" {
				t.Fatalf("expected Renamed=true and Table=u, got %+v", j.progress.PartialSyncData)
			}
			if !tc.expectOldTable && j.progress.PartialSyncData.OldDestTableId != 0 {
				t.Fatalf("expected OldDestTableId=0, got %d", j.progress.PartialSyncData.OldDestTableId)
			}

			if tc.withRestart {
				j = f.restart(j)
				if !j.progress.PartialSyncData.Renamed {
					t.Fatalf("Renamed flag lost across restart: %+v", j.progress.PartialSyncData)
				}
			}

			var gotErr error
			for step := 0; step < 15 && j.progress.SyncState == DBPartialSync; step++ {
				if err := j.partialSync(); err != nil {
					gotErr = err
					break
				}
			}
			if gotErr == nil {
				t.Fatalf("expected PersistRestoreInfo to refuse overwriting unrelated table u:9001")
			}
			gotTables := dest.snapshotTables()
			if gotTables[9001] != "u" {
				t.Fatalf("expected unrelated table u:9001 intact, got %v", gotTables)
			}
			if tc.expectOldTable && gotTables[resyncDestTableId] != "t" {
				t.Fatalf("expected old table t:2001 intact, got %v", gotTables)
			}
			if dest.replaceCnt != 0 {
				t.Fatalf("expected zero ReplaceTable calls, got %d", dest.replaceCnt)
			}
			if len(j.progress.TableAliases) == 0 {
				t.Fatalf("expected TableAliases preserved on refusal")
			}
			alias := j.progress.TableAliases["u"]
			if _, ok := dest.idByName(alias); !ok {
				t.Fatalf("expected restored alias table %q preserved, got %v", alias, gotTables)
			}
		})
	}
}

func TestCcrResyncRenameThenRecreateSameNameTable(t *testing.T) {
	// Source renames t (1001) -> u and creates a new table t (1002) before backup.
	// Backup of "t" succeeds with id 1002 != 1001; GetSnapshotInfo keeps the baseline full-sync
	// fallback so REPLACE TABLE (swap=true/false) and same-name table id changes never regress.
	dest := newFakeDestCluster(map[int64]string{resyncDestTableId: "t"})
	f := newResyncFixture(t)
	f.srcMeta.tableNames[resyncSrcTableId] = "u"
	f.destMeta.partitionNames[3001] = "p1"

	srcSpec := &fakeE2ESpecer{isSrc: true}
	destSpec := &fakeE2ESpecer{dest: dest}
	fe := &fakeE2EFeRpc{
		fakeReviewFeRpc: &fakeReviewFeRpc{fakeResyncFeRpc: f.fe, nextTxnId: 500},
		dest:            dest,
		onGetSnapshot: func(string) (*festruct.TGetSnapshotResult_, error) {
			return makeSnapshotResp(t, 102, "t", resyncSrcTableId+1, map[string]int64{"p1": 4999}), nil
		},
	}
	f.factory = NewFactory(
		&fakeE2ERpcFactory{fe: fe},
		&fakeE2EMetaFactory{
			src:  &fakeE2EMeta{fakeResyncMeta: f.srcMeta},
			dest: &fakeE2EMeta{fakeResyncMeta: f.destMeta, dest: dest},
		},
		&fakeE2ESpecerFactory{src: srcSpec, dest: destSpec},
		&fakeReviewThriftMetaFactory{env: f.env},
	)

	j := f.newJob(DBSync, "", "", &ccrResync{
		TableId:          resyncSrcTableId,
		DestPartitionIds: []int64{3001},
		SrcPartitionIds:  map[int64]int64{3001: 4001},
	})
	j.progress.TableNameMapping = map[int64]string{resyncSrcTableId: "t"}
	j.progress.Persist()

	if err := j.startCcrResync(); err != nil {
		t.Fatalf("startCcrResync: %v", err)
	}
	for step := 0; step < 10 && j.progress.SyncState == DBPartialSync; step++ {
		if err := j.partialSync(); err != nil {
			t.Fatalf("partialSync step %d: %v", step, err)
		}
	}
	expectState(t, "after table id mismatch", j.progress, DBFullSync, BeginCreateSnapshot)
}

func TestCcrResyncRenamedViewFallsBackToFullSync(t *testing.T) {
	// P2-1: A view partial sync encountering rename must fall back to full sync instead of looping
	// with isView=false in BackupObjects.
	srcSpec := &fakeReviewSpecer{partialSnapshotErr: base.ErrBackupTableNotFound}
	destSpec := &fakeReviewSpecer{}
	thrift := &fakeReviewThriftMetaFactory{}
	f, j := newReviewJob(t, srcSpec, destSpec, thrift, nil, nil, nil)
	f.srcMeta.tableNames[resyncSrcTableId] = "v_new"

	if err := j.NewPartialSnapshot(resyncSrcTableId, "v_old", nil, false, true); err != nil {
		t.Fatalf("NewPartialSnapshot(view): %v", err)
	}
	if err := j.partialSync(); err != nil {
		t.Fatalf("partialSync(view): %v", err)
	}
	expectState(t, "after renamed view partialSync", j.progress, DBFullSync, BeginCreateSnapshot)
}

// Round 6 P1: When partition resync escalates to whole-table replace (e.g. after source
// TRUNCATE PARTITION changes partition ID, with renamed=false and oldDestTableId=0), if the
// downstream target table 2001 is dropped during restore and recreated as an independent table
// t:2002, PersistRestoreInfo must still verify target table ID against TableMapping and refuse
// to overwrite independent table 2002 across retries and restarts.
func TestCcrResyncTruncateEscalationProtectsIndependentTable(t *testing.T) {
	for _, pipeline := range []bool{false, true} {
		name := "classic"
		if pipeline {
			name = "pipeline"
		}
		t.Run(name, func(t *testing.T) {
			withFlag(t, resyncNotContinuousPartitions, true)
			withPipelineCommit(t, pipeline)

			dest := newFakeDestCluster(map[int64]string{
				resyncDestTableId: "t", // 2001
			})
			dest.nextTableId = 2003
			f := newResyncFixture(t)
			f.destMeta.partitionNames[3001] = "p1"

			srcSpec := &fakeE2ESpecer{isSrc: true}
			destSpec := &fakeE2ESpecer{dest: dest}
			srcMeta := &fakeE2EMeta{fakeResyncMeta: f.srcMeta}
			destMeta := &fakeE2EMeta{fakeResyncMeta: f.destMeta, dest: dest}
			replacedByIndep := false
			var restoredAlias string
			fe := &fakeE2EFeRpc{
				fakeReviewFeRpc: &fakeReviewFeRpc{fakeResyncFeRpc: f.fe, nextTxnId: 500},
				dest:            dest,
				onGetSnapshot: func(string) (*festruct.TGetSnapshotResult_, error) {
					// Partition p1 source ID changed 4001 -> 4002 after TRUNCATE PARTITION.
					return makeSnapshotResp(t, 104, "t", resyncSrcTableId, map[string]int64{"p1": 4002}), nil
				},
				onRestore: func(req *rpc.RestoreSnapshotRequest) (*festruct.TRestoreSnapshotResult_, error) {
					for _, ref := range req.TableRefs {
						if ref.IsSetAliasName() && ref.GetAliasName() != "" {
							restoredAlias = ref.GetAliasName()
							if !replacedByIndep {
								replacedByIndep = true
								// During restore, downstream drops synced table t:2001 and creates
								// an independent same-name table t:2002.
								dest.mu.Lock()
								delete(dest.tables, resyncDestTableId)
								dest.tables[2002] = "t"
								dest.mu.Unlock()
							}
							dest.createTable(restoredAlias)
						}
					}
					resp := festruct.NewTRestoreSnapshotResult_()
					resp.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}
					return resp, nil
				},
			}
			f.factory = NewFactory(
				&fakeE2ERpcFactory{fe: fe},
				&fakeE2EMetaFactory{src: srcMeta, dest: destMeta},
				&fakeE2ESpecerFactory{src: srcSpec, dest: destSpec},
				&fakeReviewThriftMetaFactory{env: f.env},
			)

			sources := []*festruct.TCcrPartitionSource{ccrSource(3001, 4001)}
			tableRecords := []*record.TableRecord{
				{
					Id:               resyncSrcTableId,
					PartitionRecords: []record.PartitionRecord{{Id: 4001}},
				},
			}
			j := f.newJob(DBSync, "", "", nil)
			j.progress.TableNameMapping = map[int64]string{resyncSrcTableId: "t"}
			resync := j.planCcrCommitResync(100, 700, tstatus.TStatusCode_OK, []int64{3001}, sources, tableRecords)
			if resync == nil {
				t.Fatalf("expected non-nil resync")
			}
			j.progress.CcrResync = resync
			j.progress.Persist()

			if err := j.startCcrResync(); err != nil {
				t.Fatalf("startCcrResync: %v", err)
			}

			// Drive partialSync until PersistRestoreInfo rejects overwriting independent table t:2002.
			var gotErr error
			for step := 0; step < 20; step++ {
				if err := j.partialSync(); err != nil {
					gotErr = err
					break
				}
				if j.progress.SyncState != DBPartialSync {
					break
				}
			}
			if gotErr == nil {
				t.Fatalf("expected PersistRestoreInfo to refuse overwriting independent table t:2002, tables=%v", dest.snapshotTables())
			}
			expectState(t, "blocked at PersistRestoreInfo", j.progress, DBPartialSync, PersistRestoreInfo)
			if j.progress.PartialSyncData.Renamed || j.progress.PartialSyncData.OldDestTableId != 0 {
				t.Fatalf("expected non-renamed escalated partial sync (Renamed=false, OldDestTableId=0), got %+v", j.progress.PartialSyncData)
			}
			if got := dest.snapshotTables(); got[2002] != "t" || got[2003] != restoredAlias {
				t.Fatalf("independent table t:2002 or alias modified on refusal: %v", got)
			}

			// Retry after restart must keep refusing while independent t:2002 exists.
			j = f.restart(j)
			if err := j.partialSync(); err == nil {
				t.Fatalf("expected restarted PersistRestoreInfo to keep refusing independent table t:2002")
			}
			if got := dest.snapshotTables(); got[2002] != "t" || got[2003] != restoredAlias {
				t.Fatalf("independent table t:2002 or alias modified after restart: %v", got)
			}

			// Once operator removes independent table t:2002, restore completes via RenameTableWithName.
			dest.dropByName("t")
			if err := j.partialSync(); err != nil {
				t.Fatalf("partialSync after removing independent t:2002: %v", err)
			}
			expectState(t, "after independent table removed", j.progress, DBTablesIncrementalSync, Done)
			if got := dest.snapshotTables(); len(got) != 1 || got[2003] != "t" {
				t.Fatalf("final dest tables = %v, want {2003: t}", got)
			}
			if j.progress.TableMapping[resyncSrcTableId] != 2003 {
				t.Fatalf("TableMapping[%d] = %d, want 2003", resyncSrcTableId, j.progress.TableMapping[resyncSrcTableId])
			}
		})
	}
}
