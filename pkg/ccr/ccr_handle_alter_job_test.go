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
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"sync"
	"testing"

	"github.com/selectdb/ccr_syncer/pkg/ccr"
	"github.com/selectdb/ccr_syncer/pkg/ccr/base"
	_ "github.com/selectdb/ccr_syncer/pkg/ccr/handle"
	"github.com/selectdb/ccr_syncer/pkg/ccr/record"
	festruct "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/frontendservice"
	"github.com/selectdb/ccr_syncer/pkg/storage"
	"github.com/selectdb/ccr_syncer/pkg/xerror"
)

type alterHandleMeta struct {
	ccr.Metaer
	mu     sync.Mutex
	tables map[int64]*ccr.TableMeta
}

func (m *alterHandleMeta) GetTables() (map[int64]*ccr.TableMeta, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[int64]*ccr.TableMeta, len(m.tables))
	for id, tbl := range m.tables {
		cp := *tbl
		out[id] = &cp
	}
	return out, nil
}

func (m *alterHandleMeta) ClearTablesCache() {}

func (m *alterHandleMeta) dropByName(name string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for id, tbl := range m.tables {
		if tbl.Name == name {
			delete(m.tables, id)
			return
		}
	}
}

func (m *alterHandleMeta) add(id int64, name, typ string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.tables[id] = &ccr.TableMeta{Id: id, Name: name, Type: typ}
}

func (m *alterHandleMeta) exists(id int64) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, ok := m.tables[id]
	return ok
}

type alterHandleMetaFactory struct {
	src  *alterHandleMeta
	dest *alterHandleMeta
}

func (f *alterHandleMetaFactory) NewMeta(spec *base.Spec) ccr.Metaer {
	if spec.Host == "src" {
		return f.src
	}
	return f.dest
}

type alterHandleSpecer struct {
	base.Specer
	mu             sync.Mutex
	destMeta       *alterHandleMeta
	getViewsCalls  int
	dropViewCalls  []string
	dropTableCalls []string

	onGetViews  func(string) ([]string, error)
	onDropView  func(string) error
	onDropTable func(string, bool) error
}

func (s *alterHandleSpecer) GetAllViewsFromTable(tableName string) ([]string, error) {
	s.mu.Lock()
	s.getViewsCalls++
	fn := s.onGetViews
	s.mu.Unlock()
	if fn != nil {
		return fn(tableName)
	}
	return nil, nil
}

func (s *alterHandleSpecer) DropView(viewName string) error {
	s.mu.Lock()
	s.dropViewCalls = append(s.dropViewCalls, viewName)
	fn := s.onDropView
	s.mu.Unlock()
	if fn != nil {
		return fn(viewName)
	}
	s.destMeta.dropByName(viewName)
	return nil
}

func (s *alterHandleSpecer) DropTable(tableName string, force bool) error {
	s.mu.Lock()
	s.dropTableCalls = append(s.dropTableCalls, tableName)
	fn := s.onDropTable
	s.mu.Unlock()
	if fn != nil {
		return fn(tableName, force)
	}
	s.destMeta.dropByName(tableName)
	return nil
}

type alterHandleSpecerFactory struct {
	spec *alterHandleSpecer
}

func (f *alterHandleSpecerFactory) NewSpecer(*base.Spec) base.Specer { return f.spec }

func newAlterJobTestEnv(t *testing.T) (*ccr.Job, storage.DB, *ccr.Factory, *alterHandleMeta, *alterHandleSpecer) {
	t.Helper()
	db, err := storage.NewSQLiteDB(filepath.Join(t.TempDir(), "alter_handle.db"))
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	destMeta := &alterHandleMeta{
		tables: map[int64]*ccr.TableMeta{
			2001: {Id: 2001, Name: "t", Type: record.TableTypeOlap},
			9001: {Id: 9001, Name: "v1", Type: record.TableTypeView},
			9002: {Id: 9002, Name: "v2", Type: record.TableTypeView},
		},
	}
	srcMeta := &alterHandleMeta{tables: map[int64]*ccr.TableMeta{}}
	specer := &alterHandleSpecer{destMeta: destMeta}
	factory := ccr.NewFactory(
		&fakeHandleRpcFactory{},
		&alterHandleMetaFactory{src: srcMeta, dest: destMeta},
		&alterHandleSpecerFactory{spec: specer},
		&fakeHandleThriftFactory{},
	)

	p := ccr.NewJobProgress("alter_handle_job", ccr.DBSync, db)
	p.SyncState = ccr.DBIncrementalSync
	p.SubSyncState = ccr.Done
	p.CommitSeq = 100
	p.PrevCommitSeq = 100
	p.TableMapping = map[int64]int64{1001: 2001}
	p.TableNameMapping = map[int64]string{1001: "t"}
	p.Persist()

	jobCfg, err := json.Marshal(map[string]any{
		"name":      "alter_handle_job",
		"sync_type": ccr.DBSync,
		"src":       base.Spec{Frontend: base.Frontend{Host: "src", Port: "9030", ThriftPort: "9020"}, Database: "src_db"},
		"dest":      base.Spec{Frontend: base.Frontend{Host: "dest", Port: "9030", ThriftPort: "9020"}, Database: "dest_db"},
	})
	if err != nil {
		t.Fatalf("marshal job: %v", err)
	}
	job, err := ccr.NewJobFromJson(string(jobCfg), db, factory)
	if err != nil {
		t.Fatalf("NewJobFromJson: %v", err)
	}
	if err := job.RecoverJobProgressForTest(); err != nil {
		t.Fatalf("RecoverJobProgressForTest: %v", err)
	}
	return job, db, factory, destMeta, specer
}

func makeAlterJobV2Binlog(t *testing.T, commitSeq int64) *festruct.TBinlog {
	t.Helper()
	raw, err := json.Marshal(&record.AlterJobV2{
		Type:      record.ALTER_JOB_SCHEMA_CHANGE,
		DbId:      100,
		TableId:   1001,
		TableName: "t",
		JobId:     8801,
		JobState:  record.ALTER_JOB_STATE_FINISHED,
	})
	if err != nil {
		t.Fatalf("marshal AlterJobV2: %v", err)
	}
	data := string(raw)
	typ := festruct.TBinlogType_ALTER_JOB
	return &festruct.TBinlog{CommitSeq: &commitSeq, Type: &typ, Data: &data}
}

func TestAlterJobSchemaChangeInlineAndRegisteredHandleFailureReturnsImmediately(t *testing.T) {
	prevPartial := ccr.FeatureSchemaChangePartialSync
	ccr.FeatureSchemaChangePartialSync = false
	defer func() { ccr.FeatureSchemaChangePartialSync = prevPartial }()

	for _, separated := range []bool{false, true} {
		for _, failStage := range []string{"get_views", "drop_view", "drop_table"} {
			t.Run(fmt.Sprintf("separated=%t/stage=%s", separated, failStage), func(t *testing.T) {
				restoreHandles := ccr.SetFeatureSeperatedHandlesForTest(separated)
				defer restoreHandles()

				job, _, _, _, spec := newAlterJobTestEnv(t)
				boom := errors.New("persistent error: " + failStage)
				switch failStage {
				case "get_views":
					spec.onGetViews = func(string) ([]string, error) { return nil, boom }
				case "drop_view":
					spec.onGetViews = func(string) ([]string, error) { return []string{"`v1`", "`v2`"}, nil }
					spec.onDropView = func(string) error { return boom }
				case "drop_table":
					spec.onGetViews = func(string) ([]string, error) { return []string{"`v1`"}, nil }
					spec.onDropTable = func(string, bool) error { return boom }
				}

				binlog := makeAlterJobV2Binlog(t, 101)
				err := job.HandleBinlogForTest(binlog)
				if !errors.Is(err, boom) {
					t.Fatalf("HandleBinlogForTest err = %v, want wrapped %v", err, boom)
				}
				if !xerror.IsCategory(err, xerror.Normal) {
					t.Fatalf("err category is not xerror.Normal: %v", err)
				}

				spec.mu.Lock()
				getViews := spec.getViewsCalls
				dropViews := append([]string(nil), spec.dropViewCalls...)
				dropTables := append([]string(nil), spec.dropTableCalls...)
				spec.mu.Unlock()

				switch failStage {
				case "get_views":
					if getViews != 1 || len(dropViews) != 0 || len(dropTables) != 0 {
						t.Fatalf("unexpected calls: getViews=%d dropViews=%v dropTables=%v", getViews, dropViews, dropTables)
					}
				case "drop_view":
					if getViews != 1 || len(dropViews) != 1 || dropViews[0] != "v1" || len(dropTables) != 0 {
						t.Fatalf("unexpected calls: getViews=%d dropViews=%v dropTables=%v", getViews, dropViews, dropTables)
					}
				case "drop_table":
					if getViews != 1 || len(dropViews) != 1 || dropViews[0] != "v1" || len(dropTables) != 1 || dropTables[0] != "t" {
						t.Fatalf("unexpected calls: getViews=%d dropViews=%v dropTables=%v", getViews, dropViews, dropTables)
					}
				}

				jp := job.GetJobProgress()
				if jp.PrevCommitSeq != 100 {
					t.Fatalf("PrevCommitSeq = %d, want 100", jp.PrevCommitSeq)
				}
				if jp.SyncState != ccr.DBIncrementalSync {
					t.Fatalf("SyncState = %v, want DBIncrementalSync", jp.SyncState)
				}
			})
		}
	}
}

func TestAlterJobSchemaChangeRegisteredHandleRetryProtectsReplacement(t *testing.T) {
	prevPartial := ccr.FeatureSchemaChangePartialSync
	ccr.FeatureSchemaChangePartialSync = false
	defer func() { ccr.FeatureSchemaChangePartialSync = prevPartial }()

	restoreHandles := ccr.SetFeatureSeperatedHandlesForTest(true)
	defer restoreHandles()

	job, _, _, destMeta, spec := newAlterJobTestEnv(t)
	spec.onGetViews = func(string) ([]string, error) {
		return []string{"`v1`", "`v2`"}, nil
	}

	failDropTableOnce := true
	spec.onDropTable = func(name string, _ bool) error {
		destMeta.dropByName(name)
		if failDropTableOnce {
			failDropTableOnce = false
			return io.ErrUnexpectedEOF
		}
		return nil
	}

	binlog := makeAlterJobV2Binlog(t, 101)
	if err := job.HandleBinlogForTest(binlog); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("first attempt err = %v, want unexpected EOF", err)
	}

	// Simulate rollback and replacement table creation before retry.
	job.GetJobProgress().Rollback()
	destMeta.add(3001, "t", record.TableTypeOlap)

	if err := job.HandleBinlogForTest(binlog); err != nil {
		t.Fatalf("retry attempt err = %v, want nil", err)
	}

	if !destMeta.exists(3001) {
		t.Fatalf("replacement table id=3001 was mistakenly dropped")
	}
	if destMeta.exists(2001) {
		t.Fatalf("old table id=2001 still exists")
	}

	jp := job.GetJobProgress()
	if jp.SyncState != ccr.DBFullSync || jp.SubSyncState != ccr.BeginCreateSnapshot {
		t.Fatalf("unexpected sync state after retry: %v / %v", jp.SyncState, jp.SubSyncState)
	}
	if jp.PrevCommitSeq != 100 {
		t.Fatalf("PrevCommitSeq = %d, want 100", jp.PrevCommitSeq)
	}
	if jp.PendingSchemaChangeCleanup != nil {
		t.Fatalf("PendingSchemaChangeCleanup should be cleared after entering DBFullSync")
	}

	spec.mu.Lock()
	getViews := spec.getViewsCalls
	dropTables := append([]string(nil), spec.dropTableCalls...)
	spec.mu.Unlock()
	if getViews != 1 {
		t.Fatalf("getViewsCalls = %d, want 1", getViews)
	}
	if len(dropTables) != 1 {
		t.Fatalf("dropTableCalls = %v, want single attempt", dropTables)
	}
}

func TestAlterJobSchemaChangeRegisteredHandlePartialViewRetry(t *testing.T) {
	prevPartial := ccr.FeatureSchemaChangePartialSync
	ccr.FeatureSchemaChangePartialSync = false
	defer func() { ccr.FeatureSchemaChangePartialSync = prevPartial }()

	restoreHandles := ccr.SetFeatureSeperatedHandlesForTest(true)
	defer restoreHandles()

	job, _, _, destMeta, spec := newAlterJobTestEnv(t)
	spec.onGetViews = func(string) ([]string, error) {
		return []string{"`v1`", "`v2`"}, nil
	}

	failV2Once := true
	spec.onDropView = func(name string) error {
		if name == "v2" && failV2Once {
			failV2Once = false
			return io.ErrUnexpectedEOF
		}
		destMeta.dropByName(name)
		return nil
	}

	binlog := makeAlterJobV2Binlog(t, 101)
	if err := job.HandleBinlogForTest(binlog); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("first attempt err = %v, want unexpected EOF", err)
	}

	// Simulate rollback and recreation of same-named view v1 before retry.
	job.GetJobProgress().Rollback()
	destMeta.add(9901, "v1", record.TableTypeView)

	if err := job.HandleBinlogForTest(binlog); err != nil {
		t.Fatalf("retry attempt err = %v, want nil", err)
	}

	if !destMeta.exists(9901) {
		t.Fatalf("same-named replacement view v1 (id=9901) was mistakenly dropped")
	}
	if destMeta.exists(9002) || destMeta.exists(2001) {
		t.Fatalf("expected old v2 and table t to be dropped")
	}

	spec.mu.Lock()
	getViews := spec.getViewsCalls
	dropViews := append([]string(nil), spec.dropViewCalls...)
	dropTables := append([]string(nil), spec.dropTableCalls...)
	spec.mu.Unlock()
	if getViews != 1 {
		t.Fatalf("getViewsCalls = %d, want 1", getViews)
	}
	if fmt.Sprintf("%v", dropViews) != "[v1 v2 v2]" {
		t.Fatalf("dropViewCalls = %v, want [v1 v2 v2]", dropViews)
	}
	if fmt.Sprintf("%v", dropTables) != "[t]" {
		t.Fatalf("dropTableCalls = %v, want [t]", dropTables)
	}
}

func TestAlterJobSchemaChangeRegisteredHandleDefaultPartialSync(t *testing.T) {
	prevPartial := ccr.FeatureSchemaChangePartialSync
	ccr.FeatureSchemaChangePartialSync = true
	defer func() { ccr.FeatureSchemaChangePartialSync = prevPartial }()

	restoreHandles := ccr.SetFeatureSeperatedHandlesForTest(true)
	defer restoreHandles()

	job, _, _, _, spec := newAlterJobTestEnv(t)
	spec.onGetViews = func(string) ([]string, error) {
		t.Fatal("GetAllViewsFromTable must not be called when FeatureSchemaChangePartialSync is true")
		return nil, nil
	}

	binlog := makeAlterJobV2Binlog(t, 101)
	if err := job.HandleBinlogForTest(binlog); err != nil {
		t.Fatalf("HandleBinlogForTest err = %v", err)
	}
	jp := job.GetJobProgress()
	if jp.SyncState != ccr.DBPartialSync || jp.SubSyncState != ccr.BeginCreateSnapshot {
		t.Fatalf("unexpected state: %v / %v", jp.SyncState, jp.SubSyncState)
	}
	if jp.PrevCommitSeq != 100 {
		t.Fatalf("PrevCommitSeq = %d, want 100", jp.PrevCommitSeq)
	}
}
