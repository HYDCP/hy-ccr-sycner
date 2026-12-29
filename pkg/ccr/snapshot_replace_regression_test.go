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
	"context"
	"encoding/json"
	"errors"
	"math"
	"path/filepath"
	"testing"

	"github.com/selectdb/ccr_syncer/pkg/ccr/base"
	"github.com/selectdb/ccr_syncer/pkg/ccr/record"
	"github.com/selectdb/ccr_syncer/pkg/rpc"
	fe "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/frontendservice"
	tstatus "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/status"
	"github.com/selectdb/ccr_syncer/pkg/storage"
	"github.com/stretchr/testify/require"
)

type issue57SpecStub struct {
	base.Specer
	validRestoreLabel    string
	validRestoreErr      error
	restoreFinished      bool
	restoreCheckErr      error
	sigMismatchName      string
	sigMismatchIsTable   bool
	sigMismatchErr       error
	dropTableErr         error
	dropViewErr          error
	dropTableCalls       []string
	dropViewCalls        []string
	replaceCalls         []issue57ReplaceCall
	enableRestoreCompr   bool
	tableExistsByNameMap map[string]bool
	lowerCaseTableNames  int
	onReplace            func(fromName, toName string, swap bool)
}

type issue57ReplaceCall struct {
	from string
	to   string
	swap bool
}

func (s *issue57SpecStub) GetValidRestoreJob(string) (string, error) {
	if s.validRestoreErr != nil {
		return "", s.validRestoreErr
	}
	return s.validRestoreLabel, nil
}
func (s *issue57SpecStub) IsEnableRestoreSnapshotCompression() (bool, error) {
	return s.enableRestoreCompr, nil
}
func (s *issue57SpecStub) CheckRestoreFinished(string) (bool, error) {
	if s.restoreCheckErr != nil {
		return false, s.restoreCheckErr
	}
	return s.restoreFinished, nil
}
func (s *issue57SpecStub) GetRestoreSignatureNotMatchedTableOrView(string) (string, bool, error) {
	return s.sigMismatchName, s.sigMismatchIsTable, s.sigMismatchErr
}
func (s *issue57SpecStub) DropTable(tableName string, _ bool) error {
	s.dropTableCalls = append(s.dropTableCalls, tableName)
	return s.dropTableErr
}
func (s *issue57SpecStub) DropView(viewName string) error {
	s.dropViewCalls = append(s.dropViewCalls, viewName)
	return s.dropViewErr
}
func (s *issue57SpecStub) CheckTableExistsByName(name string) (bool, error) {
	if s.tableExistsByNameMap == nil {
		return false, nil
	}
	return s.tableExistsByNameMap[name], nil
}
func (s *issue57SpecStub) GetLowerCaseTableNames() (int, error) {
	return s.lowerCaseTableNames, nil
}
func (s *issue57SpecStub) ReplaceTable(fromName, toName string, swap bool) error {
	s.replaceCalls = append(s.replaceCalls, issue57ReplaceCall{from: fromName, to: toName, swap: swap})
	if s.onReplace != nil {
		s.onReplace(fromName, toName, swap)
	}
	return nil
}

type issue57MetaStub struct {
	Metaer
	token         string
	backends      []*base.Backend
	tablesByName  map[string]*TableMeta
	tableNameById map[int64]string
}

func (m *issue57MetaStub) GetMasterToken(rpc.IRpcFactory) (string, error) { return m.token, nil }
func (m *issue57MetaStub) GetBackends() ([]*base.Backend, error)          { return m.backends, nil }
func (m *issue57MetaStub) ClearTablesCache()                              {}
func (m *issue57MetaStub) GetTables() (map[int64]*TableMeta, error) {
	res := make(map[int64]*TableMeta)
	for name, tm := range m.tablesByName {
		if tm != nil {
			res[tm.Id] = tm
			continue
		}
		_ = name
	}
	for id, name := range m.tableNameById {
		if _, ok := res[id]; !ok {
			res[id] = &TableMeta{Id: id, Name: name, Type: record.TableTypeOlap}
		}
	}
	return res, nil
}
func (m *issue57MetaStub) GetTableId(tableName string) (int64, error) {
	if t, ok := m.tablesByName[tableName]; ok && t != nil {
		return t.Id, nil
	}
	for id, name := range m.tableNameById {
		if name == tableName {
			return id, nil
		}
	}
	return 0, errors.New("table not found: " + tableName)
}
func (m *issue57MetaStub) UpdateTable(tableName string, tableId int64) (*TableMeta, error) {
	if t, ok := m.tablesByName[tableName]; ok && t != nil {
		return t, nil
	}
	if name, ok := m.tableNameById[tableId]; ok {
		return &TableMeta{Id: tableId, Name: name, Type: record.TableTypeOlap}, nil
	}
	return nil, errors.New("table not found: " + tableName)
}
func (m *issue57MetaStub) GetTableNameById(id int64) (string, error) {
	if name, ok := m.tableNameById[id]; ok {
		return name, nil
	}
	for _, tm := range m.tablesByName {
		if tm != nil && tm.Id == id {
			return tm.Name, nil
		}
	}
	return "", nil
}

type issue57RpcStub struct {
	rpc.IRpcFactory
	rpc.IFeRpc
	snapshotResp  *fe.TGetSnapshotResult_
	restoreCalled int
}

func (r *issue57RpcStub) NewFeRpc(*base.Spec) (rpc.IFeRpc, error) { return r, nil }
func (r *issue57RpcStub) GetSnapshot(*base.Spec, string, bool) (*fe.TGetSnapshotResult_, error) {
	return r.snapshotResp, nil
}
func (r *issue57RpcStub) RestoreSnapshot(*base.Spec, *rpc.RestoreSnapshotRequest) (*fe.TRestoreSnapshotResult_, error) {
	r.restoreCalled++
	return &fe.TRestoreSnapshotResult_{
		Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
	}, nil
}

type issue57FailingUpdateJobDB struct {
	storage.DB
	failUpdateJob bool
}

func (d *issue57FailingUpdateJobDB) UpdateJob(jobName, jobInfo string) error {
	if d.failUpdateJob {
		return errors.New("injected update job error")
	}
	return d.DB.UpdateJob(jobName, jobInfo)
}

func issue57NewDB(t *testing.T, jobName, jobJSON string, mode SyncType, state SyncState, sub SubSyncState, commitSeq int64) storage.DB {
	t.Helper()
	db, err := storage.NewSQLiteDB(filepath.Join(t.TempDir(), "issue57.db"))
	require.NoError(t, err)
	require.NoError(t, db.AddSyncer("syncer1"))
	require.NoError(t, db.AddJob(jobName, jobJSON, "syncer1"))
	p := NewJobProgress(jobName, mode, db)
	p.NextWithPersist(commitSeq, state, sub, "")
	return db
}

func TestFullSyncOnlyViewsFallbackCommitSeqAndNilBackupObjects(t *testing.T) {
	t.Run("only_views_zero_commit_seq_falls_back_to_zero_never_MaxInt64", func(t *testing.T) {
		jobName := "issue57_views_only_zero"
		db := issue57NewDB(t, jobName, "{}", DBSync, DBFullSync, GetSnapshotInfo, 0)
		p, err := NewJobProgressFromJson(jobName, db)
		require.NoError(t, err)
		p.NextSubCheckpoint(GetSnapshotInfo, "ccrs_views_1_100")

		jobInfoJSON := `{"table_commit_seq_map":null,"backup_objects":{},"new_backup_objects":{"views":[{"id":9001,"name":"v1"}]}}`
		zeroSeq := int64(0)
		rpcStub := &issue57RpcStub{
			snapshotResp: &fe.TGetSnapshotResult_{
				Status:    &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
				JobInfo:   []byte(jobInfoJSON),
				Meta:      []byte("meta"),
				CommitSeq: &zeroSeq,
			},
		}
		j := &Job{
			Name:     jobName,
			SyncType: DBSync,
			Src:      base.Spec{Database: "src_db"},
			Dest:     base.Spec{Database: "dest_db"},
			ISrc:     &issue57SpecStub{},
			IDest:    &issue57SpecStub{restoreFinished: true},
			srcMeta:  &issue57MetaStub{token: "tok", backends: []*base.Backend{}},
			destMeta: &issue57MetaStub{tablesByName: map[string]*TableMeta{"v1": {Id: 9101, Name: "v1", Type: record.TableTypeView}}},
			db:       db,
			progress: p,
			factory:  NewFactory(rpcStub, nil, nil, nil),
			ctx:      context.Background(),
		}

		require.NoError(t, j.fullSync())
		require.Equal(t, WaitRestoreDone, j.progress.SubSyncState)

		require.NoError(t, j.fullSync())

		saved, err := NewJobProgressFromJson(jobName, db)
		require.NoError(t, err)
		require.Equal(t, DBTablesIncrementalSync, saved.SyncState)
		require.Equal(t, int64(0), saved.PrevCommitSeq)
		require.Equal(t, int64(0), saved.CommitSeq)
		require.NotEqual(t, int64(math.MaxInt64), saved.PrevCommitSeq)
		require.Equal(t, int64(9101), saved.TableMapping[9001])
	})

	t.Run("only_views_zero_commit_seq_uses_locked_or_prev_commit_seq", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			lockedSeq int64
			prevSeq   int64
			wantSeq   int64
		}{
			{name: "uses_locked_seq", lockedSeq: 77, prevSeq: 20, wantSeq: 77},
			{name: "uses_prev_seq_after_restart", lockedSeq: 0, prevSeq: 500, wantSeq: 500},
		} {
			t.Run(tc.name, func(t *testing.T) {
				jobName := "issue57_views_" + tc.name
				db := issue57NewDB(t, jobName, "{}", DBSync, DBFullSync, GetSnapshotInfo, tc.prevSeq)
				p, err := NewJobProgressFromJson(jobName, db)
				require.NoError(t, err)
				p.PrevCommitSeq = tc.prevSeq
				p.LockedCommitSeq = tc.lockedSeq
				p.NextSubCheckpoint(GetSnapshotInfo, "ccrs_views_2_100")

				jobInfoJSON := `{"table_commit_seq_map":{},"backup_objects":{},"new_backup_objects":{"views":[{"id":9001,"name":"v1"}]}}`
				zeroSeq := int64(0)
				rpcStub := &issue57RpcStub{
					snapshotResp: &fe.TGetSnapshotResult_{
						Status:    &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
						JobInfo:   []byte(jobInfoJSON),
						Meta:      []byte("meta"),
						CommitSeq: &zeroSeq,
					},
				}
				j := &Job{
					Name:     jobName,
					SyncType: DBSync,
					Src:      base.Spec{Database: "src_db"},
					Dest:     base.Spec{Database: "dest_db"},
					ISrc:     &issue57SpecStub{},
					IDest:    &issue57SpecStub{restoreFinished: true},
					srcMeta:  &issue57MetaStub{token: "tok", backends: []*base.Backend{}},
					destMeta: &issue57MetaStub{tablesByName: map[string]*TableMeta{"v1": {Id: 9101, Name: "v1", Type: record.TableTypeView}}},
					db:       db,
					progress: p,
					factory:  NewFactory(rpcStub, nil, nil, nil),
					ctx:      context.Background(),
				}

				require.NoError(t, j.fullSync())
				require.NoError(t, j.fullSync())

				saved, err := NewJobProgressFromJson(jobName, db)
				require.NoError(t, err)
				require.Equal(t, tc.wantSeq, saved.PrevCommitSeq)
				require.Equal(t, tc.wantSeq, saved.CommitSeq)
			})
		}
	})

	t.Run("nil_new_backup_objects_does_not_panic", func(t *testing.T) {
		jobName := "issue57_nil_new_backup_obj"
		db := issue57NewDB(t, jobName, "{}", DBSync, DBFullSync, GetSnapshotInfo, 0)
		p, err := NewJobProgressFromJson(jobName, db)
		require.NoError(t, err)
		p.NextSubCheckpoint(GetSnapshotInfo, "ccrs_nil_1_100")

		jobInfoJSON := `{"table_commit_seq_map":{"101":50},"backup_objects":{"t1":{"id":101,"partitions":{}}}}`
		rpcStub := &issue57RpcStub{
			snapshotResp: &fe.TGetSnapshotResult_{
				Status:  &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
				JobInfo: []byte(jobInfoJSON),
				Meta:    []byte("meta"),
			},
		}
		j := &Job{
			Name:     jobName,
			SyncType: DBSync,
			Src:      base.Spec{Database: "src_db"},
			Dest:     base.Spec{Database: "dest_db"},
			ISrc:     &issue57SpecStub{},
			IDest:    &issue57SpecStub{restoreFinished: true},
			srcMeta:  &issue57MetaStub{token: "tok", backends: []*base.Backend{}},
			destMeta: &issue57MetaStub{},
			db:       db,
			progress: p,
			factory:  NewFactory(rpcStub, nil, nil, nil),
			ctx:      context.Background(),
		}

		require.NotPanics(t, func() {
			require.NoError(t, j.fullSync())
		})
		require.Equal(t, WaitRestoreDone, j.progress.SubSyncState)
	})

	t.Run("partial_sync_view_with_null_table_commit_seq_map_no_panic", func(t *testing.T) {
		jobName := "issue57_partial_view_null_map"
		db := issue57NewDB(t, jobName, "{}", DBSync, DBPartialSync, GetSnapshotInfo, 10)
		p, err := NewJobProgressFromJson(jobName, db)
		require.NoError(t, err)
		p.PartialSyncData = &JobPartialSyncData{TableId: 9001, Table: "v1", IsView: true}
		p.NextSubCheckpoint(GetSnapshotInfo, "ccrps_view_1_100")

		seq := int64(25)
		rpcStub := &issue57RpcStub{
			snapshotResp: &fe.TGetSnapshotResult_{
				Status:    &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
				JobInfo:   []byte(`{"table_commit_seq_map":null,"backup_objects":{},"new_backup_objects":{"views":[{"id":9001,"name":"v1"}]}}`),
				Meta:      []byte("meta"),
				CommitSeq: &seq,
			},
		}
		j := &Job{
			Name:     jobName,
			SyncType: DBSync,
			Src:      base.Spec{Database: "src_db"},
			Dest:     base.Spec{Database: "dest_db"},
			ISrc:     &issue57SpecStub{},
			IDest:    &issue57SpecStub{},
			srcMeta:  &issue57MetaStub{token: "tok", backends: []*base.Backend{}},
			destMeta: &issue57MetaStub{},
			db:       db,
			progress: p,
			factory:  NewFactory(rpcStub, nil, nil, nil),
			ctx:      context.Background(),
		}

		require.NotPanics(t, func() {
			require.NoError(t, j.partialSync())
		})
		require.Equal(t, WaitRestoreDone, j.progress.SubSyncState)
	})
}

func TestTableSyncReplaceCrashBeforePersistRestoreInfoKeepsNewSrcTableId(t *testing.T) {
	t.Run("normal_replace_persists_src_table_id_before_crash", func(t *testing.T) {
		jobName := "issue57_tablesync_replace_normal"
		initJob := &Job{
			Name:     jobName,
			SyncType: TableSync,
			Src:      base.Spec{Database: "src_db", Table: "t1", TableId: 100},
			Dest:     base.Spec{Database: "dest_db", Table: "t1", TableId: 200},
		}
		initBytes, err := json.Marshal(initJob)
		require.NoError(t, err)

		db := issue57NewDB(t, jobName, string(initBytes), TableSync, TableIncrementalSync, Done, 100)
		p, err := NewJobProgressFromJson(jobName, db)
		require.NoError(t, err)

		rpcStub := &issue57RpcStub{
			snapshotResp: &fe.TGetSnapshotResult_{
				Status:  &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
				JobInfo: []byte(`{"table_commit_seq_map":{"101":500},"backup_objects":{"t1":{"id":101,"partitions":{}}}}`),
				Meta:    []byte("meta"),
			},
		}
		srcMeta := &issue57MetaStub{token: "tok", backends: []*base.Backend{}}
		destMeta := &issue57MetaStub{tablesByName: map[string]*TableMeta{"t1": {Id: 201, Name: "t1"}}}
		factory := NewFactory(rpcStub,
			&issue57MetaFactory{src: srcMeta, dest: destMeta},
			&issue57SpecFactory{src: &issue57SpecStub{}, dest: &issue57SpecStub{restoreFinished: true}},
			nil)

		job1, err := NewJobFromJson(string(initBytes), db, factory)
		require.NoError(t, err)
		job1.progress = p
		job1.ctx = context.Background()

		replacePayload := `{"dbId":1,"origTblId":100,"origTblName":"t1","newTblName":101,"actualNewTblName":"t2","swapTable":true,"isForce":false}`
		seq := int64(101)
		bt := fe.TBinlogType_REPLACE_TABLE
		require.NoError(t, job1.handleReplaceTable(&fe.TBinlog{Type: &bt, CommitSeq: &seq, Data: &replacePayload}))
		require.Equal(t, int64(101), job1.Src.TableId)

		job1.progress.NextSubCheckpoint(GetSnapshotInfo, "ccrs_ts_1_100")
		require.NoError(t, job1.fullSync())
		require.Equal(t, WaitRestoreDone, job1.progress.SubSyncState)

		// Crash right after WaitRestoreDone transitions to PersistRestoreInfo.
		job1.progress.CommitNextSubWithPersist(500, PersistRestoreInfo, "ccrs_ts_1_100_r_200")

		persistedJSON, err := db.GetJobInfo(jobName)
		require.NoError(t, err)
		job2, err := NewJobFromJson(persistedJSON, db, factory)
		require.NoError(t, err)
		job2.progress, err = NewJobProgressFromJson(jobName, db)
		require.NoError(t, err)
		job2.ctx = context.Background()
		require.Equal(t, int64(101), job2.Src.TableId)

		require.NoError(t, job2.fullSync())
		require.Equal(t, TableIncrementalSync, job2.progress.SyncState)

		finalJSON, err := db.GetJobInfo(jobName)
		require.NoError(t, err)
		job3, err := NewJobFromJson(finalJSON, db, factory)
		require.NoError(t, err)
		job3.progress, err = NewJobProgressFromJson(jobName, db)
		require.NoError(t, err)
		require.Equal(t, int64(101), job3.Src.TableId)
		require.Equal(t, int64(201), job3.Dest.TableId)

		upsertRealT1, err := record.NewUpsertFromJson(`{"commitSeq":502,"tableRecords":{"101":{"partitionRecords":[{"partitionId":1002,"version":2}]}}}`)
		require.NoError(t, err)
		recs, err := job3.getRelatedTableRecords(upsertRealT1)
		require.NoError(t, err)
		require.Len(t, recs, 1)
		require.Equal(t, int64(101), recs[0].Id)
	})

	t.Run("transient_persist_failure_at_replace_still_persists_before_PersistRestoreInfo", func(t *testing.T) {
		jobName := "issue57_tablesync_replace_transient_fail"
		initJob := &Job{
			Name:     jobName,
			SyncType: TableSync,
			Src:      base.Spec{Database: "src_db", Table: "t1", TableId: 100},
			Dest:     base.Spec{Database: "dest_db", Table: "t1", TableId: 200},
		}
		initBytes, err := json.Marshal(initJob)
		require.NoError(t, err)

		sqliteDB := issue57NewDB(t, jobName, string(initBytes), TableSync, TableIncrementalSync, Done, 100)
		db := &issue57FailingUpdateJobDB{DB: sqliteDB, failUpdateJob: true}
		p, err := NewJobProgressFromJson(jobName, db)
		require.NoError(t, err)

		rpcStub := &issue57RpcStub{
			snapshotResp: &fe.TGetSnapshotResult_{
				Status:  &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
				JobInfo: []byte(`{"table_commit_seq_map":{"101":500},"backup_objects":{"t1":{"id":101,"partitions":{}}}}`),
				Meta:    []byte("meta"),
			},
		}
		srcMeta := &issue57MetaStub{token: "tok", backends: []*base.Backend{}}
		destMeta := &issue57MetaStub{tablesByName: map[string]*TableMeta{"t1": {Id: 201, Name: "t1"}}}
		factory := NewFactory(rpcStub,
			&issue57MetaFactory{src: srcMeta, dest: destMeta},
			&issue57SpecFactory{src: &issue57SpecStub{}, dest: &issue57SpecStub{restoreFinished: true}},
			nil)

		job1, err := NewJobFromJson(string(initBytes), db, factory)
		require.NoError(t, err)
		job1.progress = p
		job1.ctx = context.Background()

		// 1. REPLACE_TABLE persists progress to TableFullSync, while UpdateJob transiently fails.
		replacePayload := `{"dbId":1,"origTblId":100,"origTblName":"t1","newTblName":101,"actualNewTblName":"t2","swapTable":true,"isForce":false}`
		seq := int64(101)
		bt := fe.TBinlogType_REPLACE_TABLE
		require.NoError(t, job1.handleReplaceTable(&fe.TBinlog{Type: &bt, CommitSeq: &seq, Data: &replacePayload}))
		require.Equal(t, int64(101), job1.Src.TableId)

		// 2. Same process advances to WaitRestoreDone while DB still holds old Src.TableId=100.
		job1.progress.NextSubCheckpoint(GetSnapshotInfo, "ccrs_ts_2_100")
		require.NoError(t, job1.fullSync())
		require.Equal(t, WaitRestoreDone, job1.progress.SubSyncState)

		// While UpdateJob is still failing, WaitRestoreDone MUST return error and NOT advance to PersistRestoreInfo.
		require.Error(t, job1.fullSync())
		require.Equal(t, WaitRestoreDone, job1.progress.SubSyncState)

		// 3. Once UpdateJob recovers, WaitRestoreDone persists Src.TableId=101 before PersistRestoreInfo.
		db.failUpdateJob = false
		require.NoError(t, job1.fullSync())
		require.Equal(t, TableIncrementalSync, job1.progress.SyncState)

		finalJSON, err := db.GetJobInfo(jobName)
		require.NoError(t, err)
		var stored Job
		require.NoError(t, json.Unmarshal([]byte(finalJSON), &stored))
		require.Equal(t, int64(101), stored.Src.TableId)
		require.Equal(t, int64(201), stored.Dest.TableId)
	})
}

func TestWaitRestoreDoneExitsOnErrorsAndContextCancel(t *testing.T) {
	oldAliasFlag := featureReplaceNotMatchedWithAlias
	featureReplaceNotMatchedWithAlias = false
	defer func() { featureReplaceNotMatchedWithAlias = oldAliasFlag }()

	makeWaitingJob := func(t *testing.T, name string, destSpec *issue57SpecStub, ctx context.Context) *Job {
		t.Helper()
		db := issue57NewDB(t, name, "{}", DBSync, DBFullSync, GetSnapshotInfo, 0)
		p, err := NewJobProgressFromJson(name, db)
		require.NoError(t, err)
		p.NextSubCheckpoint(GetSnapshotInfo, "ccrs_wait_1_100")
		rpcStub := &issue57RpcStub{
			snapshotResp: &fe.TGetSnapshotResult_{
				Status:  &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
				JobInfo: []byte(`{"table_commit_seq_map":{"101":50},"backup_objects":{"t1":{"id":101,"partitions":{}}}}`),
				Meta:    []byte("meta"),
			},
		}
		j := &Job{
			Name:     name,
			SyncType: DBSync,
			Src:      base.Spec{Database: "src_db"},
			Dest:     base.Spec{Database: "dest_db"},
			ISrc:     &issue57SpecStub{},
			IDest:    destSpec,
			srcMeta:  &issue57MetaStub{token: "tok", backends: []*base.Backend{}},
			destMeta: &issue57MetaStub{},
			db:       db,
			progress: p,
			factory:  NewFactory(rpcStub, nil, nil, nil),
			ctx:      ctx,
		}
		require.NoError(t, j.fullSync())
		require.Equal(t, WaitRestoreDone, j.progress.SubSyncState)
		return j
	}

	t.Run("signature_mismatch_lookup_error_returns_error", func(t *testing.T) {
		wantErr := errors.New("lookup signature mismatch failed")
		destSpec := &issue57SpecStub{
			restoreCheckErr: base.ErrRestoreSignatureNotMatched,
			sigMismatchErr:  wantErr,
		}
		j := makeWaitingJob(t, "issue57_sig_err", destSpec, context.Background())
		err := j.fullSync()
		require.ErrorIs(t, err, wantErr)
	})

	t.Run("signature_mismatch_empty_name_returns_error", func(t *testing.T) {
		destSpec := &issue57SpecStub{
			restoreCheckErr:    base.ErrRestoreSignatureNotMatched,
			sigMismatchName:    "",
			sigMismatchIsTable: true,
		}
		j := makeWaitingJob(t, "issue57_sig_empty", destSpec, context.Background())
		err := j.fullSync()
		require.Error(t, err)
		require.Contains(t, err.Error(), "table or view name is empty")
	})

	t.Run("signature_mismatch_drop_table_error_returns_error", func(t *testing.T) {
		dropErr := errors.New("drop table permission denied")
		destSpec := &issue57SpecStub{
			restoreCheckErr:    base.ErrRestoreSignatureNotMatched,
			sigMismatchName:    "t1",
			sigMismatchIsTable: true,
			dropTableErr:       dropErr,
		}
		j := makeWaitingJob(t, "issue57_drop_err", destSpec, context.Background())
		err := j.fullSync()
		require.ErrorIs(t, err, dropErr)
		require.Equal(t, []string{"t1"}, destSpec.dropTableCalls)
	})

	t.Run("context_cancelled_exits_wait_restore_done", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		destSpec := &issue57SpecStub{restoreFinished: false}
		j := makeWaitingJob(t, "issue57_ctx_cancel", destSpec, ctx)
		cancel()
		err := j.fullSync()
		require.ErrorIs(t, err, context.Canceled)
	})
}

func TestGetValidRestoreJobErrorPropagatesAndReleasesPermit(t *testing.T) {
	oldReuse := featureReuseRunningBackupRestoreJob
	oldLimit := flagMaxBackupRestoreConcurrencyPerTarget
	featureReuseRunningBackupRestoreJob = true
	flagMaxBackupRestoreConcurrencyPerTarget = 1
	defer func() {
		featureReuseRunningBackupRestoreJob = oldReuse
		flagMaxBackupRestoreConcurrencyPerTarget = oldLimit
	}()

	t.Run("full_sync_propagates_error_and_releases_permit", func(t *testing.T) {
		wantErr := errors.New("show restore failed")
		jobName := "issue57_restore_err_full"
		db := issue57NewDB(t, jobName, "{}", DBSync, DBFullSync, GetSnapshotInfo, 0)
		p, err := NewJobProgressFromJson(jobName, db)
		require.NoError(t, err)
		p.NextSubCheckpoint(GetSnapshotInfo, "ccrs_reuse_1_100")

		rpcStub := &issue57RpcStub{
			snapshotResp: &fe.TGetSnapshotResult_{
				Status:  &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
				JobInfo: []byte(`{"table_commit_seq_map":{"101":50},"backup_objects":{"t1":{"id":101,"partitions":{}}}}`),
				Meta:    []byte("meta"),
			},
		}
		factory := NewFactory(rpcStub, nil, nil, nil)
		destSpec := &issue57SpecStub{validRestoreErr: wantErr}
		j := &Job{
			Name:     jobName,
			SyncType: DBSync,
			Src:      base.Spec{Frontend: base.Frontend{Host: "127.0.0.1", Port: "9030", ThriftPort: "9020"}, Database: "src_db"},
			Dest:     base.Spec{Frontend: base.Frontend{Host: "127.0.0.2", Port: "9030", ThriftPort: "9020"}, Database: "dest_db"},
			ISrc:     &issue57SpecStub{},
			IDest:    destSpec,
			srcMeta:  &issue57MetaStub{token: "tok", backends: []*base.Backend{}},
			destMeta: &issue57MetaStub{},
			db:       db,
			progress: p,
			factory:  factory,
			ctx:      context.Background(),
		}

		err = j.fullSync()
		require.ErrorIs(t, err, wantErr)
		require.Empty(t, j.syncPermitKey, "restore permit must be released on GetValidRestoreJob error")

		// Another job targeting the same dest cluster must be able to acquire the permit immediately.
		key := buildBackupRestoreLimitKey(restoreLimitResource, j.Dest)
		require.True(t, factory.backupRestoreLimiter.TryAcquire(key, 1))
		factory.backupRestoreLimiter.Release(key)
	})

	t.Run("partial_sync_propagates_error", func(t *testing.T) {
		wantErr := errors.New("partial show restore failed")
		jobName := "issue57_restore_err_partial"
		db := issue57NewDB(t, jobName, "{}", DBSync, DBPartialSync, GetSnapshotInfo, 10)
		p, err := NewJobProgressFromJson(jobName, db)
		require.NoError(t, err)
		p.PartialSyncData = &JobPartialSyncData{TableId: 101, Table: "t1"}
		p.NextSubCheckpoint(GetSnapshotInfo, "ccrps_reuse_1_100")

		rpcStub := &issue57RpcStub{
			snapshotResp: &fe.TGetSnapshotResult_{
				Status:  &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
				JobInfo: []byte(`{"table_commit_seq_map":{"101":50},"backup_objects":{"t1":{"id":101,"partitions":{}}}}`),
				Meta:    []byte("meta"),
			},
		}
		j := &Job{
			Name:     jobName,
			SyncType: DBSync,
			Src:      base.Spec{Database: "src_db"},
			Dest:     base.Spec{Database: "dest_db"},
			ISrc:     &issue57SpecStub{},
			IDest:    &issue57SpecStub{validRestoreErr: wantErr},
			srcMeta:  &issue57MetaStub{token: "tok", backends: []*base.Backend{}},
			destMeta: &issue57MetaStub{},
			db:       db,
			progress: p,
			factory:  NewFactory(rpcStub, nil, nil, nil),
			ctx:      context.Background(),
		}

		err = j.partialSync()
		require.ErrorIs(t, err, wantErr)
	})
}

func TestReplaceTableNonSwapOriginSyncedDoesNotSkip(t *testing.T) {
	t.Run("origin_exists_on_dest_executes_replace_and_updates_mappings", func(t *testing.T) {
		jobName := "issue57_replace_nonswap_exec"
		db := issue57NewDB(t, jobName, "{}", DBSync, DBTablesIncrementalSync, Done, 100)
		p, err := NewJobProgressFromJson(jobName, db)
		require.NoError(t, err)
		p.TableMapping = map[int64]int64{10: 110, 20: 120}
		p.TableNameMapping = map[int64]string{10: "t1", 20: "t2"}
		p.TableCommitSeqMap = map[int64]int64{10: 200, 20: 100}

		destMeta := &issue57MetaStub{
			tableNameById: map[int64]string{110: "t1", 120: "t2"},
		}
		destSpec := &issue57SpecStub{
			tableExistsByNameMap: map[string]bool{"t1": true, "t2": true},
		}
		j := &Job{
			Name:     jobName,
			SyncType: DBSync,
			IDest:    destSpec,
			srcMeta:  &issue57MetaStub{},
			destMeta: destMeta,
			db:       db,
			progress: p,
		}

		seq := int64(150)
		bt := fe.TBinlogType_REPLACE_TABLE
		payload := `{"dbId":1,"origTblId":10,"origTblName":"t1","newTblName":20,"actualNewTblName":"t2","swapTable":false,"isForce":false}`
		require.NoError(t, j.handleReplaceTable(&fe.TBinlog{Type: &bt, CommitSeq: &seq, Data: &payload}))

		require.Equal(t, []issue57ReplaceCall{{from: "t2", to: "t1", swap: false}}, destSpec.replaceCalls)
		_, hasOldMap := j.progress.TableMapping[10]
		require.False(t, hasOldMap)
		_, hasOldName := j.progress.TableNameMapping[10]
		require.False(t, hasOldName)
		_, hasOldSeq := j.progress.TableCommitSeqMap[10]
		require.False(t, hasOldSeq)
		require.Equal(t, "t1", j.progress.TableNameMapping[20])
	})

	t.Run("origin_absent_on_dest_cleans_origin_and_partial_syncs_new_table", func(t *testing.T) {
		jobName := "issue57_replace_nonswap_partial"
		db := issue57NewDB(t, jobName, "{}", DBSync, DBTablesIncrementalSync, Done, 100)
		p, err := NewJobProgressFromJson(jobName, db)
		require.NoError(t, err)
		p.TableMapping = map[int64]int64{10: 110, 20: 120}
		p.TableNameMapping = map[int64]string{10: "t1", 20: "t2"}
		p.TableCommitSeqMap = map[int64]int64{10: 200, 20: 100}

		destMeta := &issue57MetaStub{
			tableNameById: map[int64]string{120: "t2"}, // origin 110 already gone
		}
		destSpec := &issue57SpecStub{
			tableExistsByNameMap: map[string]bool{"t2": true},
		}
		j := &Job{
			Name:     jobName,
			SyncType: DBSync,
			IDest:    destSpec,
			srcMeta:  &issue57MetaStub{},
			destMeta: destMeta,
			db:       db,
			progress: p,
		}

		seq := int64(150)
		bt := fe.TBinlogType_REPLACE_TABLE
		payload := `{"dbId":1,"origTblId":10,"origTblName":"t1","newTblName":20,"actualNewTblName":"t2","swapTable":false,"isForce":false}`
		require.NoError(t, j.handleReplaceTable(&fe.TBinlog{Type: &bt, CommitSeq: &seq, Data: &payload}))

		_, hasOldMap := j.progress.TableMapping[10]
		require.False(t, hasOldMap)
		require.Equal(t, DBPartialSync, j.progress.SyncState)
		require.NotNil(t, j.progress.PartialSyncData)
		require.Equal(t, int64(20), j.progress.PartialSyncData.TableId)
		require.Equal(t, "t1", j.progress.PartialSyncData.Table)
		require.Equal(t, int64(120), j.progress.PartialSyncData.OldDestTableId)
		require.Equal(t, "t2", j.progress.PartialSyncData.OldDestTableName)
		require.NotEmpty(t, j.progress.TableAliases["t1"], "must use replace=true alias restore")
	})
}

func TestReplaceTableSwapReplayBlockedWhenIdempotentDDLOff(t *testing.T) {
	oldFlag := featureIdempotentDDL
	featureIdempotentDDL = false
	defer func() { featureIdempotentDDL = oldFlag }()

	jobName := "issue57_swap_replay_off"
	db := issue57NewDB(t, jobName, "{}", DBSync, DBIncrementalSync, Done, 100)
	p, err := NewJobProgressFromJson(jobName, db)
	require.NoError(t, err)
	p.TableMapping = map[int64]int64{10: 110, 20: 120}
	p.TableNameMapping = map[int64]string{10: "t1", 20: "t2"}

	destMeta := &issue57MetaStub{
		tableNameById: map[int64]string{110: "t1", 120: "t2"},
	}
	destSpec := &issue57SpecStub{
		tableExistsByNameMap: map[string]bool{"t1": true, "t2": true},
		onReplace: func(fromName, toName string, swap bool) {
			if swap {
				// Simulate real Doris swap: dest IDs exchange names.
				destMeta.tableNameById[110], destMeta.tableNameById[120] = destMeta.tableNameById[120], destMeta.tableNameById[110]
			}
		},
	}
	j := &Job{
		Name:     jobName,
		SyncType: DBSync,
		IDest:    destSpec,
		srcMeta:  &issue57MetaStub{},
		destMeta: destMeta,
		db:       db,
		progress: p,
		ctx:      context.Background(),
	}

	seq := int64(150)
	bt := fe.TBinlogType_REPLACE_TABLE
	payload := `{"dbId":1,"origTblId":10,"origTblName":"t1","newTblName":20,"actualNewTblName":"t2","swapTable":true,"isForce":false}`
	binlog := &fe.TBinlog{Type: &bt, CommitSeq: &seq, Data: &payload}

	// First execution swaps dest names (110->"t2", 120->"t1"), then crashes before Done().
	j.progress.StartHandle(seq)
	require.NoError(t, j.handleNonBarrierBinlog(binlog))
	require.Len(t, destSpec.replaceCalls, 1)
	j.progress.Rollback()

	// Replay with featureIdempotentDDL=false must be rejected by PrepareDestReplaceTables,
	// never executing a second swap that would revert the tables back.
	j.progress.StartHandle(seq)
	err = j.handleNonBarrierBinlog(binlog)
	require.Error(t, err)
	require.Len(t, destSpec.replaceCalls, 1, "must never execute second swap on replay")
}

func TestIsRenameTableCommittedRefreshesTableNameMapping(t *testing.T) {
	jobName := "issue57_rename_refresh"
	db := issue57NewDB(t, jobName, "{}", DBSync, DBIncrementalSync, Done, 100)
	p, err := NewJobProgressFromJson(jobName, db)
	require.NoError(t, err)
	p.TableMapping = map[int64]int64{10: 110}
	p.TableNameMapping = map[int64]string{10: "t_old"}
	p.CommitSeq = 105
	p.Rollback()

	destMeta := &issue57MetaStub{
		tableNameById: map[int64]string{110: "t_new"},
	}
	destSpec := &issue57SpecStub{
		tableExistsByNameMap: map[string]bool{"t_new": true},
	}
	j := &Job{
		Name:     jobName,
		SyncType: DBSync,
		IDest:    destSpec,
		destMeta: destMeta,
		db:       db,
		progress: p,
		ctx:      context.Background(),
	}

	seq := int64(105)
	bt := fe.TBinlogType_RENAME_TABLE
	payload := `{"db":1,"tb":10,"oT":"t_old","nT":"t_new"}`
	err, back := j.handleBinlog(&fe.TBinlog{Type: &bt, CommitSeq: &seq, Data: &payload})
	require.NoError(t, err)
	require.False(t, back)

	saved, err := NewJobProgressFromJson(jobName, db)
	require.NoError(t, err)
	require.Equal(t, int64(105), saved.PrevCommitSeq)
	require.Equal(t, "t_new", saved.TableNameMapping[10])
}

type issue57SpecFactory struct {
	src  base.Specer
	dest base.Specer
}

func (f *issue57SpecFactory) NewSpecer(spec *base.Spec) base.Specer {
	if spec.Database == "src_db" {
		return f.src
	}
	return f.dest
}

type issue57MetaFactory struct {
	src  Metaer
	dest Metaer
}

func (f *issue57MetaFactory) NewMeta(spec *base.Spec) Metaer {
	if spec.Database == "src_db" {
		return f.src
	}
	return f.dest
}
