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
	"sync"
	"testing"

	"github.com/selectdb/ccr_syncer/pkg/ccr"
	"github.com/selectdb/ccr_syncer/pkg/ccr/base"
	_ "github.com/selectdb/ccr_syncer/pkg/ccr/handle"
	"github.com/selectdb/ccr_syncer/pkg/ccr/record"
	"github.com/selectdb/ccr_syncer/pkg/rpc"
	festruct "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/frontendservice"
	"github.com/selectdb/ccr_syncer/pkg/storage"
)

type fakeHandleMeta struct {
	ccr.Metaer
	mu     sync.Mutex
	tables map[int64]string
}

func (m *fakeHandleMeta) GetTableNameById(tableId int64) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.tables[tableId], nil
}

func (m *fakeHandleMeta) ClearTablesCache() {}

type fakeHandleMetaFactory struct {
	src  *fakeHandleMeta
	dest *fakeHandleMeta
}

func (f *fakeHandleMetaFactory) NewMeta(spec *base.Spec) ccr.Metaer {
	if spec.Host == "src" {
		return f.src
	}
	return f.dest
}

type fakeHandleSpecer struct {
	base.Specer
	mu     sync.Mutex
	tables map[int64]string
}

func (s *fakeHandleSpecer) DropTable(tableName string, force bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for id, name := range s.tables {
		if name == tableName {
			delete(s.tables, id)
			return nil
		}
	}
	return nil
}

func (s *fakeHandleSpecer) CheckTableExistsByName(tableName string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, name := range s.tables {
		if name == tableName {
			return true, nil
		}
	}
	return false, nil
}

func (s *fakeHandleSpecer) RenameTableWithName(oldName, newName string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for id, name := range s.tables {
		if name == oldName {
			s.tables[id] = newName
			return nil
		}
	}
	return nil
}

func (s *fakeHandleSpecer) ReplaceTable(fromName, toName string, swap bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	var fromId, toId int64
	for id, name := range s.tables {
		if name == fromName {
			fromId = id
		}
		if name == toName {
			toId = id
		}
	}
	if swap {
		s.tables[fromId] = toName
		s.tables[toId] = fromName
	} else {
		delete(s.tables, toId)
		s.tables[fromId] = toName
	}
	return nil
}

func (m *fakeHandleMeta) GetTables() (map[int64]*ccr.TableMeta, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[int64]*ccr.TableMeta, len(m.tables))
	for id, n := range m.tables {
		out[id] = &ccr.TableMeta{Id: id, Name: n}
	}
	return out, nil
}

func (m *fakeHandleMeta) GetTableId(tableName string) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for id, n := range m.tables {
		if n == tableName {
			return id, nil
		}
	}
	return 0, nil
}

type fakeHandleSpecerFactory struct {
	spec *fakeHandleSpecer
}

func (f *fakeHandleSpecerFactory) NewSpecer(*base.Spec) base.Specer { return f.spec }

type fakeHandleRpcFactory struct{}

func (f *fakeHandleRpcFactory) NewFeRpc(*base.Spec) (rpc.IFeRpc, error)    { return nil, nil }
func (f *fakeHandleRpcFactory) NewBeRpc(*base.Backend) (rpc.IBeRpc, error) { return nil, nil }

type fakeHandleThriftFactory struct{}

func (f *fakeHandleThriftFactory) NewThriftMeta(*base.Spec, rpc.IRpcFactory, []int64) (*ccr.ThriftMeta, error) {
	return nil, nil
}

func TestDropTableHandleVerifiesMappedDestTable(t *testing.T) {
	db, err := storage.NewSQLiteDB(filepath.Join(t.TempDir(), "handle.db"))
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	tables := map[int64]string{2001: "t", 9001: "u"}
	srcMeta := &fakeHandleMeta{tables: map[int64]string{}}
	destMeta := &fakeHandleMeta{tables: tables}
	specer := &fakeHandleSpecer{tables: tables}
	factory := ccr.NewFactory(
		&fakeHandleRpcFactory{},
		&fakeHandleMetaFactory{src: srcMeta, dest: destMeta},
		&fakeHandleSpecerFactory{spec: specer},
		&fakeHandleThriftFactory{},
	)
	p := ccr.NewJobProgress("drop_handle_job", ccr.DBSync, db)
	p.SyncState = ccr.DBTablesIncrementalSync
	p.SubSyncState = ccr.Done
	p.CommitSeq = 102
	p.PrevCommitSeq = 100
	p.TableMapping = map[int64]int64{1001: 2001}
	p.TableNameMapping = map[int64]string{1001: "t"}
	p.TableCommitSeqMap = map[int64]int64{1001: math.MaxInt64}
	p.Persist()

	jobCfg, err := json.Marshal(map[string]any{
		"name":      "drop_handle_job",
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

	raw, err := json.Marshal(&record.DropTable{TableId: 1001, TableName: "u"})
	if err != nil {
		t.Fatalf("marshal DropTable: %v", err)
	}
	data := string(raw)
	seq := int64(102)
	typ := festruct.TBinlogType_DROP_TABLE
	binlog := &festruct.TBinlog{CommitSeq: &seq, Type: &typ, Data: &data}

	// Case 1: mapped target table t:2001 is dropped while unrelated u:9001 stays intact.
	if err := ccr.HandleBinlog(job, binlog); err != nil {
		t.Fatalf("HandleBinlog(DROP_TABLE): %v", err)
	}
	if len(tables) != 1 || tables[9001] != "u" {
		t.Fatalf("dest tables = %v, want only {9001: u}", tables)
	}
	jp := job.GetJobProgress()
	if _, ok := jp.TableMapping[1001]; ok {
		t.Fatalf("TableMapping still contains 1001")
	}
	if _, ok := jp.TableCommitSeqMap[1001]; ok {
		t.Fatalf("TableCommitSeqMap still contains 1001")
	}

	// Case 2: mapped dest table has unexpected name "z" -> stop with error and preserve TableMapping.
	tables[2001] = "z"
	jp.TableMapping = map[int64]int64{1001: 2001}
	jp.TableNameMapping = map[int64]string{1001: "t"}
	if err := ccr.HandleBinlog(job, binlog); err == nil {
		t.Fatalf("expected error when mapped dest table name is unexpected")
	}
	if tables[2001] != "z" || tables[9001] != "u" {
		t.Fatalf("dest tables modified unexpectedly: %v", tables)
	}
	if jp.TableMapping[1001] != 2001 {
		t.Fatalf("TableMapping lost on error: %v", jp.TableMapping)
	}
}

func TestReplaceTableHandleVerifiesMappedDestTables(t *testing.T) {
	db, err := storage.NewSQLiteDB(filepath.Join(t.TempDir(), "replace_handle.db"))
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	tables := map[int64]string{2001: "t", 2002: "u", 9001: "v"}
	srcMeta := &fakeHandleMeta{tables: map[int64]string{}}
	destMeta := &fakeHandleMeta{tables: tables}
	specer := &fakeHandleSpecer{tables: tables}
	factory := ccr.NewFactory(
		&fakeHandleRpcFactory{},
		&fakeHandleMetaFactory{src: srcMeta, dest: destMeta},
		&fakeHandleSpecerFactory{spec: specer},
		&fakeHandleThriftFactory{},
	)
	p := ccr.NewJobProgress("replace_handle_job", ccr.DBSync, db)
	p.SyncState = ccr.DBTablesIncrementalSync
	p.SubSyncState = ccr.Done
	p.CommitSeq = 102
	p.PrevCommitSeq = 100
	p.TableMapping = map[int64]int64{1001: 2001, 1002: 2002}
	p.TableNameMapping = map[int64]string{1001: "t", 1002: "u"}
	p.TableCommitSeqMap = map[int64]int64{1001: math.MaxInt64}
	p.Persist()

	jobCfg, err := json.Marshal(map[string]any{
		"name":      "replace_handle_job",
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

	raw, err := json.Marshal(&record.ReplaceTableRecord{
		OriginTableId:   1001,
		OriginTableName: "v",
		NewTableId:      1002,
		NewTableName:    "u",
		SwapTable:       false,
	})
	if err != nil {
		t.Fatalf("marshal ReplaceTableRecord: %v", err)
	}
	data := string(raw)
	seq := int64(102)
	typ := festruct.TBinlogType_REPLACE_TABLE
	binlog := &festruct.TBinlog{CommitSeq: &seq, Type: &typ, Data: &data}

	// Case 1: unrelated independent table v:9001 exists -> must refuse and keep all tables & mappings intact.
	if err := ccr.HandleBinlog(job, binlog); err == nil {
		t.Fatalf("expected error refusing to overwrite independent table v:9001 in generic ReplaceTableHandle")
	}
	if tables[2001] != "t" || tables[2002] != "u" || tables[9001] != "v" {
		t.Fatalf("dest tables modified unexpectedly: %v", tables)
	}

	// Case 2: remove unrelated v:9001 -> generic ReplaceTableHandle must execute under MaxInt64 sentinel,
	// leave {2002: v}, and clean up 1001 from TableMapping and TableCommitSeqMap.
	delete(tables, 9001)
	if err := ccr.HandleBinlog(job, binlog); err != nil {
		t.Fatalf("HandleBinlog(REPLACE_TABLE) without conflict: %v", err)
	}
	if len(tables) != 1 || tables[2002] != "v" {
		t.Fatalf("dest tables = %v, want only {2002: v}", tables)
	}
	jp := job.GetJobProgress()
	if _, ok := jp.TableMapping[1001]; ok {
		t.Fatalf("TableMapping still contains 1001")
	}
	if _, ok := jp.TableCommitSeqMap[1001]; ok {
		t.Fatalf("TableCommitSeqMap still contains 1001")
	}
}

// Exercises the registered pkg/ccr/handle ReplaceTableHandle.IsBinlogCommitted retry & restart
// path (used by cmd/ccr_syncer regardless of feature_seperated_handles): a pre-DDL conflict on
// independent table v:9001 must NOT trigger DBFullSync on Rollback + replay, and must complete
// once v:9001 is removed.
func TestReplaceTableHandleConflictRetryAndRestartProtectsIndependentTable(t *testing.T) {
	for _, seperatedHandles := range []bool{false, true} {
		for _, withRestart := range []bool{false, true} {
			name := fmt.Sprintf("seperated=%t/restart=%t", seperatedHandles, withRestart)
			t.Run(name, func(t *testing.T) {
				defer ccr.SetFeatureSeperatedHandlesForTest(seperatedHandles)()

				db, err := storage.NewSQLiteDB(filepath.Join(t.TempDir(), "replace_retry.db"))
				if err != nil {
					t.Fatalf("open sqlite: %v", err)
				}
				tables := map[int64]string{2001: "t", 2002: "u", 9001: "v"}
				srcMeta := &fakeHandleMeta{tables: map[int64]string{}}
				destMeta := &fakeHandleMeta{tables: tables}
				specer := &fakeHandleSpecer{tables: tables}
				factory := ccr.NewFactory(
					&fakeHandleRpcFactory{},
					&fakeHandleMetaFactory{src: srcMeta, dest: destMeta},
					&fakeHandleSpecerFactory{spec: specer},
					&fakeHandleThriftFactory{},
				)

				p := ccr.NewJobProgress("replace_retry_job", ccr.DBSync, db)
				p.SyncState = ccr.DBTablesIncrementalSync
				p.SubSyncState = ccr.Done
				p.CommitSeq = 101
				p.PrevCommitSeq = 101
				p.TableMapping = map[int64]int64{1001: 2001, 1002: 2002}
				p.TableNameMapping = map[int64]string{1001: "t", 1002: "u"}
				p.TableCommitSeqMap = map[int64]int64{1001: math.MaxInt64}
				p.Persist()

				jobCfg, err := json.Marshal(map[string]any{
					"name":      "replace_retry_job",
					"sync_type": ccr.DBSync,
					"src":       base.Spec{Frontend: base.Frontend{Host: "src", Port: "9030", ThriftPort: "9020"}, Database: "src_db"},
					"dest":      base.Spec{Frontend: base.Frontend{Host: "dest", Port: "9030", ThriftPort: "9020"}, Database: "dest_db"},
				})
				if err != nil {
					t.Fatalf("marshal job: %v", err)
				}
				newLoadedJob := func() *ccr.Job {
					j, err := ccr.NewJobFromJson(string(jobCfg), db, factory)
					if err != nil {
						t.Fatalf("NewJobFromJson: %v", err)
					}
					if err := j.RecoverJobProgressForTest(); err != nil {
						t.Fatalf("RecoverJobProgressForTest: %v", err)
					}
					return j
				}
				job := newLoadedJob()

				raw, err := json.Marshal(&record.ReplaceTableRecord{
					OriginTableId:   1001,
					OriginTableName: "v",
					NewTableId:      1002,
					NewTableName:    "u",
					SwapTable:       false,
				})
				if err != nil {
					t.Fatalf("marshal ReplaceTableRecord: %v", err)
				}
				data := string(raw)
				seq := int64(102)
				typ := festruct.TBinlogType_REPLACE_TABLE
				binlog := &festruct.TBinlog{CommitSeq: &seq, Type: &typ, Data: &data}

				// Attempt 1: fails before DDL and persists ReplaceTableConflict.
				if err := job.HandleBinlogForTest(binlog); err == nil {
					t.Fatalf("expected attempt 1 to fail on independent v:9001")
				}

				// Rollback + repeated retries (optionally across restart) must NOT enter DBFullSync.
				for round := 0; round < 2; round++ {
					if withRestart {
						job = newLoadedJob()
					}
					job.GetJobProgress().Rollback()
					if withRestart {
						job = newLoadedJob()
					}
					if err := job.HandleBinlogForTest(binlog); err == nil {
						t.Fatalf("round %d expected replay to keep failing on independent v:9001", round)
					}
					if job.GetJobProgress().SyncState == ccr.DBFullSync {
						t.Fatalf("round %d unexpectedly triggered DBFullSync", round)
					}
					if tables[2001] != "t" || tables[2002] != "u" || tables[9001] != "v" || len(tables) != 3 {
						t.Fatalf("round %d dest tables modified unexpectedly: %v", round, tables)
					}
				}

				// Remove independent v:9001 -> next replay succeeds and clears ReplaceTableConflict.
				delete(tables, 9001)
				if withRestart {
					job = newLoadedJob()
				}
				job.GetJobProgress().Rollback()
				if err := job.HandleBinlogForTest(binlog); err != nil {
					t.Fatalf("expected replay to succeed after conflict resolved: %v", err)
				}
				job.GetJobProgress().Done()
				if len(tables) != 1 || tables[2002] != "v" {
					t.Fatalf("final dest tables = %v, want only {2002: v}", tables)
				}
				stored, err := ccr.NewJobProgressFromJson("replace_retry_job", db)
				if err != nil {
					t.Fatalf("load persisted progress: %v", err)
				}
				if stored.ReplaceTableConflict != nil {
					t.Fatalf("persisted ReplaceTableConflict not cleared: %+v", stored.ReplaceTableConflict)
				}
			})
		}
	}
}

// Exercises generic ReplaceTableHandle (feature_seperated_handles=true and false) for:
//   - Round 5 P1-1: originTableSynced/newTableSynced && SwapTable protecting independent tables and
//     launching renamed partial sync with OldDestTableId/OldDestTableName preserved.
//   - Round 5 P1-2: transient failure / crash before ReplaceTableConflict persists still blocked on
//     replay by live unmanaged-table verification in ReplaceTableHandle.IsBinlogCommitted.
//   - Round 5 P2-1: newTableSynced && !SwapTable dropping verified old origin table and cleaning maps.
func TestReplaceTableHandleRound5Paths(t *testing.T) {
	newTestJob := func(t *testing.T, db storage.DB, jobName string, tables map[int64]string, p *ccr.JobProgress) *ccr.Job {
		t.Helper()
		p.Persist()
		srcMeta := &fakeHandleMeta{tables: map[int64]string{}}
		destMeta := &fakeHandleMeta{tables: tables}
		specer := &fakeHandleSpecer{tables: tables}
		factory := ccr.NewFactory(
			&fakeHandleRpcFactory{},
			&fakeHandleMetaFactory{src: srcMeta, dest: destMeta},
			&fakeHandleSpecerFactory{spec: specer},
			&fakeHandleThriftFactory{},
		)
		jobCfg, err := json.Marshal(map[string]any{
			"name":      jobName,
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
		return job
	}

	makeBinlog := func(t *testing.T, seq int64, r *record.ReplaceTableRecord) *festruct.TBinlog {
		t.Helper()
		raw, err := json.Marshal(r)
		if err != nil {
			t.Fatalf("marshal ReplaceTableRecord: %v", err)
		}
		data := string(raw)
		typ := festruct.TBinlogType_REPLACE_TABLE
		return &festruct.TBinlog{CommitSeq: &seq, Type: &typ, Data: &data}
	}

	t.Run("P1-1_origin_synced_swap_protects_independent_and_preserves_old_dest", func(t *testing.T) {
		defer ccr.SetFeatureSeperatedHandlesForTest(true)()
		db, err := storage.NewSQLiteDB(filepath.Join(t.TempDir(), "p1_1.db"))
		if err != nil {
			t.Fatalf("open sqlite: %v", err)
		}
		tables := map[int64]string{2001: "t", 2002: "u", 9001: "v"}
		p := ccr.NewJobProgress("p1_1_job", ccr.DBSync, db)
		p.SyncState = ccr.DBTablesIncrementalSync
		p.SubSyncState = ccr.Done
		p.CommitSeq = 101
		p.PrevCommitSeq = 101
		p.TableMapping = map[int64]int64{1001: 2001, 1002: 2002}
		p.TableNameMapping = map[int64]string{1001: "t", 1002: "u"}
		p.TableCommitSeqMap = map[int64]int64{1001: 102}
		job := newTestJob(t, db, "p1_1_job", tables, p)

		binlog := makeBinlog(t, 102, &record.ReplaceTableRecord{
			OriginTableId:   1001,
			OriginTableName: "v",
			NewTableId:      1002,
			NewTableName:    "u",
			SwapTable:       true,
		})

		// Blocked by independent v:9001.
		if err := job.HandleBinlogForTest(binlog); err == nil {
			t.Fatalf("expected error protecting v:9001 in generic ReplaceTableHandle")
		}
		if job.GetJobProgress().ReplaceTableConflict == nil {
			t.Fatalf("expected ReplaceTableConflict persisted")
		}
		// Rollback + replay still blocked (no DBFullSync).
		job.GetJobProgress().Rollback()
		if err := job.HandleBinlogForTest(binlog); err == nil {
			t.Fatalf("expected replay to keep protecting v:9001")
		}
		if job.GetJobProgress().SyncState == ccr.DBFullSync {
			t.Fatalf("unexpectedly entered DBFullSync")
		}

		// Remove v:9001 -> starts renamed partial sync preserving old dest table u:2002.
		delete(tables, 9001)
		job.GetJobProgress().Rollback()
		if err := job.HandleBinlogForTest(binlog); err != nil {
			t.Fatalf("expected swap partial sync to start after conflict removed: %v", err)
		}
		jp := job.GetJobProgress()
		if jp.SyncState != ccr.DBPartialSync || jp.PartialSyncData == nil ||
			!jp.PartialSyncData.Renamed || jp.PartialSyncData.OldDestTableId != 2002 ||
			jp.PartialSyncData.OldDestTableName != "u" {
			t.Fatalf("unexpected partial sync state: state=%s data=%+v", jp.SyncState, jp.PartialSyncData)
		}
	})

	t.Run("P1-2_crash_before_conflict_persist_blocked_on_replay", func(t *testing.T) {
		defer ccr.SetFeatureSeperatedHandlesForTest(true)()
		db, err := storage.NewSQLiteDB(filepath.Join(t.TempDir(), "p1_2.db"))
		if err != nil {
			t.Fatalf("open sqlite: %v", err)
		}
		tables := map[int64]string{2001: "t", 2002: "u", 9001: "v"}
		// Simulate crash right after StartHandle(102) before ReplaceTableConflict was persisted.
		p := ccr.NewJobProgress("p1_2_job", ccr.DBSync, db)
		p.SyncState = ccr.DBTablesIncrementalSync
		p.SubSyncState = ccr.Done
		p.CommitSeq = 102
		p.PrevCommitSeq = 101
		p.TableMapping = map[int64]int64{1001: 2001, 1002: 2002}
		p.TableNameMapping = map[int64]string{1001: "t", 1002: "u"}
		p.TableCommitSeqMap = map[int64]int64{1001: 101}
		job := newTestJob(t, db, "p1_2_job", tables, p)

		binlog := makeBinlog(t, 102, &record.ReplaceTableRecord{
			OriginTableId:   1001,
			OriginTableName: "v",
			NewTableId:      1002,
			NewTableName:    "u",
			SwapTable:       false,
		})

		job.GetJobProgress().Rollback()
		if err := job.HandleBinlogForTest(binlog); err == nil {
			t.Fatalf("expected live check in ReplaceTableHandle.IsBinlogCommitted to refuse DBFullSync")
		}
		if job.GetJobProgress().SyncState == ccr.DBFullSync {
			t.Fatalf("unexpectedly triggered DBFullSync with unmanaged v:9001")
		}
		if job.GetJobProgress().ReplaceTableConflict == nil || job.GetJobProgress().ReplaceTableConflict.ConflictDestId != 9001 {
			t.Fatalf("expected ReplaceTableConflict persisted for v:9001, got %+v", job.GetJobProgress().ReplaceTableConflict)
		}
	})

	t.Run("P2-1_new_synced_no_swap_drops_old_origin_and_cleans_mapping", func(t *testing.T) {
		defer ccr.SetFeatureSeperatedHandlesForTest(true)()
		db, err := storage.NewSQLiteDB(filepath.Join(t.TempDir(), "p2_1.db"))
		if err != nil {
			t.Fatalf("open sqlite: %v", err)
		}
		tables := map[int64]string{2001: "t", 2003: "v", 9001: "indep"}
		p := ccr.NewJobProgress("p2_1_job", ccr.DBSync, db)
		p.SyncState = ccr.DBTablesIncrementalSync
		p.SubSyncState = ccr.Done
		p.CommitSeq = 102
		p.PrevCommitSeq = 101
		p.TableMapping = map[int64]int64{1001: 2001, 1002: 2003}
		p.TableNameMapping = map[int64]string{1001: "t", 1002: "v"}
		p.TableCommitSeqMap = map[int64]int64{1001: 101, 1002: 102}
		job := newTestJob(t, db, "p2_1_job", tables, p)

		binlog := makeBinlog(t, 102, &record.ReplaceTableRecord{
			OriginTableId:   1001,
			OriginTableName: "v",
			NewTableId:      1002,
			NewTableName:    "u",
			SwapTable:       false,
		})
		if err := ccr.HandleBinlog(job, binlog); err != nil {
			t.Fatalf("HandleBinlog(REPLACE_TABLE): %v", err)
		}
		if len(tables) != 2 || tables[2003] != "v" || tables[9001] != "indep" {
			t.Fatalf("dest tables = %v, want {2003: v, 9001: indep}", tables)
		}
		jp := job.GetJobProgress()
		if _, ok := jp.TableMapping[1001]; ok {
			t.Fatalf("TableMapping still contains 1001")
		}
		if _, ok := jp.TableNameMapping[1001]; ok {
			t.Fatalf("TableNameMapping still contains 1001")
		}
		if _, ok := jp.TableCommitSeqMap[1001]; ok {
			t.Fatalf("TableCommitSeqMap still contains 1001")
		}
	})
}
