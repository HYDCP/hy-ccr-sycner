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
	"errors"
	"path/filepath"
	"sync"
	"testing"

	"github.com/selectdb/ccr_syncer/pkg/ccr/base"
	"github.com/selectdb/ccr_syncer/pkg/ccr/record"
	"github.com/selectdb/ccr_syncer/pkg/rpc"
	be "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/backendservice"
	fe "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/frontendservice"
	"github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/status"
	"github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/types"
	"github.com/selectdb/ccr_syncer/pkg/storage"
	"github.com/selectdb/ccr_syncer/pkg/xerror"
	"github.com/stretchr/testify/require"
)

func newPipelineTestDB(t *testing.T, mode SyncType, initSeq int64) storage.DB {
	t.Helper()
	db, err := storage.NewSQLiteDB(filepath.Join(t.TempDir(), "pipeline_reg.db"))
	require.NoError(t, err)
	require.NoError(t, db.AddSyncer("S1"))
	require.NoError(t, db.AddJob("pjob", "{}", "S1"))
	p := NewJobProgress("pjob", mode, db)
	if mode == DBSync {
		p.NextWithPersist(initSeq, DBTablesIncrementalSync, Done, "")
	} else {
		p.NextWithPersist(initSeq, TableIncrementalSync, Done, "")
	}
	return db
}

func reloadPipelineProgress(t *testing.T, db storage.DB) *JobProgress {
	t.Helper()
	p, err := NewJobProgressFromJson("pjob", db)
	require.NoError(t, err)
	return p
}

func makeTestUpsertBinlog(seq int64, payload string) *fe.TBinlog {
	kind := fe.TBinlogType_UPSERT
	return &fe.TBinlog{
		Type:      &kind,
		CommitSeq: &seq,
		Data:      &payload,
	}
}

func makeTestDummyBinlog(seq int64) *fe.TBinlog {
	kind := fe.TBinlogType_DUMMY
	payload := `{"commitSeq":` + string(rune('0')) + `}`
	return &fe.TBinlog{
		Type:      &kind,
		CommitSeq: &seq,
		Data:      &payload,
	}
}

type pipelineStubRpc struct {
	rpc.IRpcFactory
	rpc.IFeRpc
	rpc.IBeRpc

	mu sync.Mutex

	getBinlogFn   func(spec *base.Spec, prev, num int64) (*fe.TGetBinlogResult_, error)
	beginTxnFn    func(spec *base.Spec, label string, tableIds []int64) (*fe.TBeginTxnResult_, error)
	commitTxnFn   func(spec *base.Spec, txnId int64, commitInfos []*types.TTabletCommitInfo, onlyCommit bool, ccrSources ...*fe.TCcrPartitionSource) (*fe.TCommitTxnResult_, error)
	rollbackTxnFn func(spec *base.Spec, txnId int64) (*fe.TRollbackTxnResult_, error)
	lockBinlogFn  func(spec *base.Spec, jobUniqueId string, tableId int64, commitSeq int64) (*fe.TLockBinlogResult_, error)
}

func (s *pipelineStubRpc) NewFeRpc(*base.Spec) (rpc.IFeRpc, error)    { return s, nil }
func (s *pipelineStubRpc) NewBeRpc(*base.Backend) (rpc.IBeRpc, error) { return s, nil }

func (s *pipelineStubRpc) GetBinlog(spec *base.Spec, prev, num int64) (*fe.TGetBinlogResult_, error) {
	if s.getBinlogFn != nil {
		return s.getBinlogFn(spec, prev, num)
	}
	return nil, errors.New("unexpected GetBinlog")
}

func (s *pipelineStubRpc) BeginTransaction(spec *base.Spec, label string, tableIds []int64) (*fe.TBeginTxnResult_, error) {
	if s.beginTxnFn != nil {
		return s.beginTxnFn(spec, label, tableIds)
	}
	return nil, errors.New("unexpected BeginTransaction")
}

func (s *pipelineStubRpc) CommitTransaction(spec *base.Spec, txnId int64, commitInfos []*types.TTabletCommitInfo, onlyCommit bool, ccrSources ...*fe.TCcrPartitionSource) (*fe.TCommitTxnResult_, error) {
	if s.commitTxnFn != nil {
		return s.commitTxnFn(spec, txnId, commitInfos, onlyCommit, ccrSources...)
	}
	return &fe.TCommitTxnResult_{Status: &status.TStatus{StatusCode: status.TStatusCode_OK}}, nil
}

func (s *pipelineStubRpc) RollbackTransaction(spec *base.Spec, txnId int64) (*fe.TRollbackTxnResult_, error) {
	if s.rollbackTxnFn != nil {
		return s.rollbackTxnFn(spec, txnId)
	}
	return &fe.TRollbackTxnResult_{Status: &status.TStatus{StatusCode: status.TStatusCode_OK}}, nil
}

func (s *pipelineStubRpc) LockBinlog(spec *base.Spec, jobUniqueId string, tableId int64, commitSeq int64) (*fe.TLockBinlogResult_, error) {
	if s.lockBinlogFn != nil {
		return s.lockBinlogFn(spec, jobUniqueId, tableId, commitSeq)
	}
	return &fe.TLockBinlogResult_{
		Status:          &status.TStatus{StatusCode: status.TStatusCode_OK},
		LockedCommitSeq: &commitSeq,
	}, nil
}

func (s *pipelineStubRpc) IngestBinlog(ctx context.Context, req *be.TIngestBinlogRequest, opts ...rpc.BeRpcOption) (*be.TIngestBinlogResult_, error) {
	return &be.TIngestBinlogResult_{Status: &status.TStatus{StatusCode: status.TStatusCode_OK}}, nil
}

func TestBinlogTooOldReturnsMetaAndPreservesGapMarker(t *testing.T) {
	t.Run("pipeline_with_data_returns_meta_and_does_not_skip_gap", func(t *testing.T) {
		db := newPipelineTestDB(t, TableSync, 100)
		stub := &pipelineStubRpc{
			getBinlogFn: func(_ *base.Spec, prev, _ int64) (*fe.TGetBinlogResult_, error) {
				require.Equal(t, int64(100), prev)
				return &fe.TGetBinlogResult_{
					Status:  &status.TStatus{StatusCode: status.TStatusCode_BINLOG_TOO_OLD_COMMIT_SEQ},
					Binlogs: []*fe.TBinlog{makeTestUpsertBinlog(500, `{"commitSeq":500}`)},
				}, nil
			},
		}
		j := &Job{
			Name:     "pjob",
			SyncType: TableSync,
			db:       db,
			progress: reloadPipelineProgress(t, db),
			factory:  &Factory{IRpcFactory: stub},
		}
		j.initializePipelineContext()

		err := j.getNextBinlogs()
		require.Error(t, err)
		require.True(t, xerror.IsCategory(err, xerror.Meta), "expected xerror.Meta, got %v", err)
		require.Equal(t, int64(100), j.pipelineCtx.NextCommitSeq)
		require.Empty(t, j.pipelineCtx.Binlogs)
		require.True(t, j.Status().BinlogGapSuspected)
		require.Equal(t, int64(100), j.Status().BinlogGapCommitSeq)

		require.NoError(t, j.handleError(j.Name, err))
		saved := reloadPipelineProgress(t, db)
		require.Equal(t, TableFullSync, saved.SyncState)
		require.Nil(t, j.pipelineCtx)
	})

	t.Run("pipeline_empty_returns_meta_and_triggers_full_sync", func(t *testing.T) {
		db := newPipelineTestDB(t, TableSync, 100)
		stub := &pipelineStubRpc{
			getBinlogFn: func(_ *base.Spec, _ int64, _ int64) (*fe.TGetBinlogResult_, error) {
				return &fe.TGetBinlogResult_{
					Status:  &status.TStatus{StatusCode: status.TStatusCode_BINLOG_TOO_OLD_COMMIT_SEQ},
					Binlogs: nil,
				}, nil
			},
		}
		j := &Job{
			Name:     "pjob",
			SyncType: TableSync,
			db:       db,
			progress: reloadPipelineProgress(t, db),
			factory:  &Factory{IRpcFactory: stub},
		}
		j.initializePipelineContext()

		err := j.getNextBinlogs()
		require.Error(t, err)
		require.True(t, xerror.IsCategory(err, xerror.Meta), "expected xerror.Meta, got %v", err)
		require.True(t, j.Status().BinlogGapSuspected)

		require.NoError(t, j.handleError(j.Name, err))
		saved := reloadPipelineProgress(t, db)
		require.Equal(t, TableFullSync, saved.SyncState)
		require.Nil(t, j.pipelineCtx)
	})

	t.Run("incremental_with_data_returns_meta_and_does_not_skip_gap", func(t *testing.T) {
		db := newPipelineTestDB(t, TableSync, 100)
		stub := &pipelineStubRpc{
			getBinlogFn: func(_ *base.Spec, prev, _ int64) (*fe.TGetBinlogResult_, error) {
				require.Equal(t, int64(100), prev)
				return &fe.TGetBinlogResult_{
					Status:  &status.TStatus{StatusCode: status.TStatusCode_BINLOG_TOO_OLD_COMMIT_SEQ},
					Binlogs: []*fe.TBinlog{makeTestUpsertBinlog(500, `{"commitSeq":500}`)},
				}, nil
			},
		}
		j := &Job{
			Name:     "pjob",
			SyncType: TableSync,
			db:       db,
			progress: reloadPipelineProgress(t, db),
			factory:  &Factory{IRpcFactory: stub},
		}

		err := j.incrementalSyncInternal()
		require.Error(t, err)
		require.True(t, xerror.IsCategory(err, xerror.Meta), "expected xerror.Meta, got %v", err)
		require.True(t, j.Status().BinlogGapSuspected)
		require.Equal(t, int64(100), j.progress.PrevCommitSeq)

		require.NoError(t, j.handleError(j.Name, err))
		saved := reloadPipelineProgress(t, db)
		require.Equal(t, TableFullSync, saved.SyncState)
	})

	t.Run("incremental_empty_returns_meta_and_triggers_full_sync", func(t *testing.T) {
		db := newPipelineTestDB(t, TableSync, 100)
		stub := &pipelineStubRpc{
			getBinlogFn: func(_ *base.Spec, _ int64, _ int64) (*fe.TGetBinlogResult_, error) {
				return &fe.TGetBinlogResult_{
					Status:  &status.TStatus{StatusCode: status.TStatusCode_BINLOG_TOO_OLD_COMMIT_SEQ},
					Binlogs: nil,
				}, nil
			},
		}
		j := &Job{
			Name:     "pjob",
			SyncType: TableSync,
			db:       db,
			progress: reloadPipelineProgress(t, db),
			factory:  &Factory{IRpcFactory: stub},
		}

		err := j.incrementalSyncInternal()
		require.Error(t, err)
		require.True(t, xerror.IsCategory(err, xerror.Meta), "expected xerror.Meta, got %v", err)
		require.True(t, j.Status().BinlogGapSuspected)

		require.NoError(t, j.handleError(j.Name, err))
		saved := reloadPipelineProgress(t, db)
		require.Equal(t, TableFullSync, saved.SyncState)
	})

	t.Run("specified_binlog_returns_meta_and_marks_gap", func(t *testing.T) {
		db := newPipelineTestDB(t, TableSync, 100)
		seq150 := int64(150)
		dummy := fe.TBinlogType_DUMMY
		stub := &pipelineStubRpc{
			getBinlogFn: func(_ *base.Spec, prev, _ int64) (*fe.TGetBinlogResult_, error) {
				require.Equal(t, int64(100), prev)
				return &fe.TGetBinlogResult_{
					Status:  &status.TStatus{StatusCode: status.TStatusCode_BINLOG_TOO_OLD_COMMIT_SEQ},
					Binlogs: []*fe.TBinlog{{CommitSeq: &seq150, Type: &dummy}},
				}, nil
			},
		}
		j := &Job{
			Name:     "pjob",
			SyncType: TableSync,
			db:       db,
			progress: reloadPipelineProgress(t, db),
			factory:  &Factory{IRpcFactory: stub},
		}

		_, err := j.GetSpecifiedBinlog(101)
		require.Error(t, err)
		require.True(t, xerror.IsCategory(err, xerror.Meta), "expected xerror.Meta, got %v", err)
		require.True(t, j.Status().BinlogGapSuspected)
		require.Equal(t, int64(100), j.Status().BinlogGapCommitSeq)
	})
}

func TestPipelineFilteredOnlyBatchAdvancesProgressAndSwitchesState(t *testing.T) {
	t.Run("filtered_batch_then_too_new_persists_progress_and_locks_binlog", func(t *testing.T) {
		db := newPipelineTestDB(t, DBSync, 100)
		p := reloadPipelineProgress(t, db)
		p.TableMapping = map[int64]int64{11: 21}
		p.TableCommitSeqMap = map[int64]int64{11: 120}
		p.Persist()

		calls := 0
		var lockedSeqs []int64
		stub := &pipelineStubRpc{
			getBinlogFn: func(_ *base.Spec, prev, _ int64) (*fe.TGetBinlogResult_, error) {
				calls++
				if calls == 1 {
					require.Equal(t, int64(100), prev)
					return &fe.TGetBinlogResult_{
						Status: &status.TStatus{StatusCode: status.TStatusCode_OK},
						Binlogs: []*fe.TBinlog{
							makeTestUpsertBinlog(101, `{"commitSeq":101,"tableRecords":{"11":{"partitionRecords":[{"partitionId":111,"version":2}]}}}`),
							makeTestUpsertBinlog(102, `{"commitSeq":102,"tableRecords":{"11":{"partitionRecords":[{"partitionId":111,"version":3}]}}}`),
							makeTestUpsertBinlog(103, `{"commitSeq":103,"tableRecords":{"11":{"partitionRecords":[{"partitionId":111,"version":4}]}}}`),
						},
					}, nil
				}
				require.Equal(t, int64(103), prev)
				return &fe.TGetBinlogResult_{
					Status: &status.TStatus{StatusCode: status.TStatusCode_BINLOG_TOO_NEW_COMMIT_SEQ},
				}, nil
			},
			lockBinlogFn: func(_ *base.Spec, _ string, _ int64, seq int64) (*fe.TLockBinlogResult_, error) {
				lockedSeqs = append(lockedSeqs, seq)
				return &fe.TLockBinlogResult_{
					Status:          &status.TStatus{StatusCode: status.TStatusCode_OK},
					LockedCommitSeq: &seq,
				}, nil
			},
		}

		j := &Job{
			Name:     "pjob",
			Id:       "id1",
			SyncType: DBSync,
			db:       db,
			progress: reloadPipelineProgress(t, db),
			factory:  &Factory{IRpcFactory: stub},
		}
		defer func() {
			if j.pipelineCtx != nil {
				j.resetPipeline()
			}
		}()

		require.NoError(t, j.pipelineSync())
		saved := reloadPipelineProgress(t, db)
		require.Equal(t, int64(103), saved.PrevCommitSeq)
		require.Equal(t, int64(103), saved.CommitSeq)
		require.Equal(t, int64(103), j.Status().CommitSeq)
		require.Equal(t, []int64{103}, lockedSeqs)
	})

	t.Run("filtered_batch_switches_db_tables_incremental_to_db_incremental", func(t *testing.T) {
		db := newPipelineTestDB(t, DBSync, 100)
		p := reloadPipelineProgress(t, db)
		p.TableMapping = map[int64]int64{11: 21}
		p.TableCommitSeqMap = map[int64]int64{11: 102}
		p.Persist()

		calls := 0
		stub := &pipelineStubRpc{
			getBinlogFn: func(_ *base.Spec, prev, _ int64) (*fe.TGetBinlogResult_, error) {
				calls++
				if calls == 1 {
					return &fe.TGetBinlogResult_{
						Status: &status.TStatus{StatusCode: status.TStatusCode_OK},
						Binlogs: []*fe.TBinlog{
							makeTestUpsertBinlog(101, `{"commitSeq":101,"tableRecords":{"11":{"partitionRecords":[{"partitionId":111,"version":2}]}}}`),
							makeTestUpsertBinlog(102, `{"commitSeq":102,"tableRecords":{"11":{"partitionRecords":[{"partitionId":111,"version":3}]}}}`),
						},
					}, nil
				}
				return &fe.TGetBinlogResult_{
					Status: &status.TStatus{StatusCode: status.TStatusCode_BINLOG_TOO_NEW_COMMIT_SEQ},
				}, nil
			},
		}

		j := &Job{
			Name:     "pjob",
			Id:       "id1",
			SyncType: DBSync,
			db:       db,
			progress: reloadPipelineProgress(t, db),
			factory:  &Factory{IRpcFactory: stub},
		}
		defer func() {
			if j.pipelineCtx != nil {
				j.resetPipeline()
			}
		}()

		require.NoError(t, j.pipelineSync())
		saved := reloadPipelineProgress(t, db)
		require.Equal(t, int64(102), saved.PrevCommitSeq)
		require.Equal(t, int64(102), saved.CommitSeq)
		require.Equal(t, DBIncrementalSync, saved.SyncState)
		require.Nil(t, saved.TableCommitSeqMap)
	})

	t.Run("filtered_batch_before_non_upsert_advances_before_done", func(t *testing.T) {
		db := newPipelineTestDB(t, DBSync, 100)
		p := reloadPipelineProgress(t, db)
		p.TableMapping = map[int64]int64{11: 21}
		p.TableCommitSeqMap = map[int64]int64{11: 120}
		p.Persist()

		calls := 0
		stub := &pipelineStubRpc{
			getBinlogFn: func(_ *base.Spec, prev, _ int64) (*fe.TGetBinlogResult_, error) {
				calls++
				if calls == 1 {
					return &fe.TGetBinlogResult_{
						Status: &status.TStatus{StatusCode: status.TStatusCode_OK},
						Binlogs: []*fe.TBinlog{
							makeTestUpsertBinlog(101, `{"commitSeq":101,"tableRecords":{"11":{"partitionRecords":[{"partitionId":111,"version":2}]}}}`),
							makeTestDummyBinlog(102),
						},
					}, nil
				}
				return &fe.TGetBinlogResult_{
					Status: &status.TStatus{StatusCode: status.TStatusCode_BINLOG_TOO_NEW_COMMIT_SEQ},
				}, nil
			},
		}

		j := &Job{
			Name:     "pjob",
			Id:       "id1",
			SyncType: DBSync,
			db:       db,
			progress: reloadPipelineProgress(t, db),
			factory:  &Factory{IRpcFactory: stub},
		}
		defer func() {
			if j.pipelineCtx != nil {
				j.resetPipeline()
			}
		}()

		// DUMMY binlog triggers NewSnapshot in handleDummy; before handling 102, filtered 101 must already have persisted PrevCommitSeq=101.
		require.NoError(t, j.pipelineSync())
		saved := reloadPipelineProgress(t, db)
		require.Equal(t, DBFullSync, saved.SyncState)
		require.Equal(t, int64(101), saved.PrevCommitSeq)
		require.Nil(t, j.pipelineCtx)
	})

	t.Run("filtered_after_running_txn_advances_after_commit_and_not_on_failure", func(t *testing.T) {
		// Failure case: txn 101 fails after 102 was skipped -> progress must stay at 100.
		dbFail := newPipelineTestDB(t, TableSync, 100)
		jFail := &Job{
			Name:     "pjob",
			Id:       "id1",
			SyncType: TableSync,
			db:       dbFail,
			progress: reloadPipelineProgress(t, dbFail),
			factory:  &Factory{IRpcFactory: &pipelineStubRpc{}},
		}
		jFail.initializePipelineContext()
		txn101 := &TxnContext{CommitSeq: 101, TxnId: 701}
		dataFail := &PipelineInMemoryData{RunningTxnList: []*TxnContext{txn101}}
		jFail.progress.NextSubVolatile(CommitPipeline, dataFail)
		jFail.progress.PersistInMemoryData()
		jFail.recordSkippedCommitSeq(102)
		jFail.pipelineCtx.CommitCh <- TxnIngestResult{Context: txn101, Err: xerror.Errorf(xerror.BE, "101 failed")}

		require.Error(t, jFail.pipelineSync())
		require.Nil(t, jFail.pipelineCtx)
		savedFail := reloadPipelineProgress(t, dbFail)
		require.Equal(t, int64(100), savedFail.PrevCommitSeq)
		require.Equal(t, int64(100), savedFail.CommitSeq)

		// Success case: txn 101 commits, 102 was skipped, then TOO_NEW -> progress advances to 102.
		dbOk := newPipelineTestDB(t, TableSync, 100)
		mysql := newFakeMysql(t, nil)
		destHost, destPort := mysql.hostPort()
		stubOk := &pipelineStubRpc{
			getBinlogFn: func(_ *base.Spec, prev, _ int64) (*fe.TGetBinlogResult_, error) {
				require.Equal(t, int64(102), prev)
				return &fe.TGetBinlogResult_{
					Status: &status.TStatus{StatusCode: status.TStatusCode_BINLOG_TOO_NEW_COMMIT_SEQ},
				}, nil
			},
		}
		jOk := &Job{
			Name:     "pjob",
			Id:       "id1",
			SyncType: TableSync,
			Dest: base.Spec{
				Frontend: base.Frontend{Host: destHost, Port: destPort},
				User:     "root",
				Database: "db",
			},
			db:       dbOk,
			progress: reloadPipelineProgress(t, dbOk),
			factory:  &Factory{IRpcFactory: stubOk},
		}
		jOk.initializePipelineContext()
		jOk.pipelineCtx.NextCommitSeq = 102
		jOk.recordSkippedCommitSeq(102)
		txnOk := &TxnContext{CommitSeq: 101, TxnId: 701, DestTableIds: []int64{21}}
		dataOk := &PipelineInMemoryData{RunningTxnList: []*TxnContext{txnOk}, CommitableTxn: txnOk}
		jOk.progress.NextSubVolatile(CommitPipelineTransaction, dataOk)
		jOk.progress.PersistInMemoryData()
		defer func() {
			if jOk.pipelineCtx != nil {
				jOk.resetPipeline()
			}
		}()

		require.NoError(t, jOk.pipelineSync())
		savedOk := reloadPipelineProgress(t, dbOk)
		require.Equal(t, int64(102), savedOk.PrevCommitSeq)
		require.Equal(t, int64(102), savedOk.CommitSeq)
	})
}

func TestPipelineAndIncrementalFilterStaleDuplicateBatches(t *testing.T) {
	t.Run("pipeline_all_stale_no_begin_no_regression_no_panic", func(t *testing.T) {
		db := newPipelineTestDB(t, TableSync, 100)
		begun := false
		stub := &pipelineStubRpc{
			getBinlogFn: func(_ *base.Spec, prev, _ int64) (*fe.TGetBinlogResult_, error) {
				require.Equal(t, int64(100), prev)
				return &fe.TGetBinlogResult_{
					Status: &status.TStatus{StatusCode: status.TStatusCode_OK},
					Binlogs: []*fe.TBinlog{
						makeTestUpsertBinlog(99, `{"commitSeq":99,"label":"lbl_99","tableRecords":{"11":{"partitionRecords":[{"partitionId":111,"range":"[0,10)","version":2}]}}}`),
						makeTestUpsertBinlog(100, `{"commitSeq":100,"label":"lbl_100","tableRecords":{"11":{"partitionRecords":[{"partitionId":111,"range":"[0,10)","version":3}]}}}`),
					},
				}, nil
			},
			beginTxnFn: func(_ *base.Spec, _ string, _ []int64) (*fe.TBeginTxnResult_, error) {
				begun = true
				return nil, errors.New("stale binlog must not reach BeginTransaction")
			},
		}
		j := &Job{
			Name:     "pjob",
			SyncType: TableSync,
			Src:      base.Spec{TableId: 11, Table: "t1"},
			Dest:     base.Spec{TableId: 21, Table: "t1"},
			db:       db,
			progress: reloadPipelineProgress(t, db),
			factory:  &Factory{IRpcFactory: stub},
		}
		defer func() {
			if j.pipelineCtx != nil {
				j.resetPipeline()
			}
		}()

		require.NoError(t, j.pipelineSync())
		require.False(t, begun, "stale binlogs must never reach BeginTransaction")
		require.Equal(t, int64(100), j.pipelineCtx.NextCommitSeq)
		require.Empty(t, j.pipelineCtx.Binlogs)

		// Subsequent getNextBinlogs must not panic and must keep NextCommitSeq=100.
		require.NotPanics(t, func() {
			require.NoError(t, j.getNextBinlogs())
		})
		require.Equal(t, int64(100), j.pipelineCtx.NextCommitSeq)
	})

	t.Run("pipeline_mixed_stale_and_fresh_keeps_only_fresh", func(t *testing.T) {
		db := newPipelineTestDB(t, TableSync, 100)
		stub := &pipelineStubRpc{
			getBinlogFn: func(_ *base.Spec, prev, _ int64) (*fe.TGetBinlogResult_, error) {
				return &fe.TGetBinlogResult_{
					Status: &status.TStatus{StatusCode: status.TStatusCode_OK},
					Binlogs: []*fe.TBinlog{
						makeTestUpsertBinlog(99, `{"commitSeq":99}`),
						makeTestUpsertBinlog(100, `{"commitSeq":100}`),
						makeTestUpsertBinlog(101, `{"commitSeq":101}`),
						makeTestUpsertBinlog(102, `{"commitSeq":102}`),
					},
				}, nil
			},
		}
		j := &Job{
			Name:     "pjob",
			SyncType: TableSync,
			db:       db,
			progress: reloadPipelineProgress(t, db),
			factory:  &Factory{IRpcFactory: stub},
		}
		j.initializePipelineContext()
		defer j.resetPipeline()

		require.NoError(t, j.getNextBinlogs())
		require.Len(t, j.pipelineCtx.Binlogs, 2)
		require.Equal(t, int64(101), j.pipelineCtx.Binlogs[0].GetCommitSeq())
		require.Equal(t, int64(102), j.pipelineCtx.Binlogs[1].GetCommitSeq())
		require.Equal(t, int64(102), j.pipelineCtx.NextCommitSeq)
	})

	t.Run("incremental_all_stale_no_replay_no_regression", func(t *testing.T) {
		db := newPipelineTestDB(t, TableSync, 100)
		calls := 0
		stub := &pipelineStubRpc{
			getBinlogFn: func(_ *base.Spec, prev, _ int64) (*fe.TGetBinlogResult_, error) {
				calls++
				require.Equal(t, int64(100), prev)
				return &fe.TGetBinlogResult_{
					Status: &status.TStatus{StatusCode: status.TStatusCode_OK},
					Binlogs: []*fe.TBinlog{
						makeTestUpsertBinlog(99, `{"commitSeq":99}`),
						makeTestUpsertBinlog(100, `{"commitSeq":100}`),
					},
				}, nil
			},
		}
		j := &Job{
			Name:     "pjob",
			SyncType: TableSync,
			db:       db,
			progress: reloadPipelineProgress(t, db),
			factory:  &Factory{IRpcFactory: stub},
		}

		require.NoError(t, j.incrementalSyncInternal())
		require.Equal(t, 1, calls, "all-stale batch must yield immediately instead of spinning")
		saved := reloadPipelineProgress(t, db)
		require.Equal(t, int64(100), saved.PrevCommitSeq)
		require.Equal(t, int64(100), saved.CommitSeq)
	})
}

func TestMetaErrorAndSnapshotResetPipelineCtxNoPanicAfterFullSync(t *testing.T) {
	t.Run("handleError_meta_resets_pipelineCtx_and_resumes_cleanly_after_full_sync", func(t *testing.T) {
		db := newPipelineTestDB(t, TableSync, 100)
		stub := &pipelineStubRpc{
			getBinlogFn: func(_ *base.Spec, prev, _ int64) (*fe.TGetBinlogResult_, error) {
				require.Equal(t, int64(500), prev)
				return &fe.TGetBinlogResult_{
					Status: &status.TStatus{StatusCode: status.TStatusCode_BINLOG_TOO_NEW_COMMIT_SEQ},
				}, nil
			},
		}
		j := &Job{
			Name:     "pjob",
			SyncType: TableSync,
			db:       db,
			progress: reloadPipelineProgress(t, db),
			factory:  &Factory{IRpcFactory: stub},
		}
		j.initializePipelineContext()
		oldCtx := j.pipelineCtx.Context
		j.pipelineCtx.NextCommitSeq = 105
		j.pipelineCtx.Binlogs = []*fe.TBinlog{makeTestUpsertBinlog(105, `{"commitSeq":105}`)}

		metaErr := xerror.Errorf(xerror.Meta, "simulated meta error during pipeline")
		require.NoError(t, j.handleError(j.Name, metaErr))
		require.Equal(t, TableFullSync, j.progress.SyncState)
		require.Nil(t, j.pipelineCtx, "NewSnapshot must clear stale pipelineCtx")
		require.ErrorIs(t, oldCtx.Err(), context.Canceled, "old pipelineCtx must be canceled")

		// Full sync finishes at 500 and switches back to TableIncrementalSync.
		j.progress.NextWithPersist(500, TableIncrementalSync, Done, "")
		defer func() {
			if j.pipelineCtx != nil {
				j.resetPipeline()
			}
		}()

		require.NotPanics(t, func() {
			require.NoError(t, j.pipelineSync())
		})
		require.NotNil(t, j.pipelineCtx)
		require.Equal(t, int64(500), j.pipelineCtx.NextCommitSeq)
	})

	t.Run("newPartialSnapshot_resets_pipelineCtx", func(t *testing.T) {
		db := newPipelineTestDB(t, TableSync, 100)
		j := &Job{
			Name:     "pjob",
			SyncType: TableSync,
			Src:      base.Spec{TableId: 11, Table: "t1"},
			db:       db,
			progress: reloadPipelineProgress(t, db),
			factory:  &Factory{IRpcFactory: &pipelineStubRpc{}},
		}
		j.initializePipelineContext()
		oldCtx := j.pipelineCtx.Context

		require.NoError(t, j.NewPartialSnapshot(11, "t1", nil, true, false))
		require.Nil(t, j.pipelineCtx)
		require.ErrorIs(t, oldCtx.Err(), context.Canceled)
		require.Equal(t, TablePartialSync, j.progress.SyncState)
	})

	t.Run("pipelineSync_too_old_resets_pipelineCtx_and_recovers_after_full_sync", func(t *testing.T) {
		db := newPipelineTestDB(t, TableSync, 100)
		phase := 0
		stub := &pipelineStubRpc{
			getBinlogFn: func(_ *base.Spec, prev, _ int64) (*fe.TGetBinlogResult_, error) {
				phase++
				if phase == 1 {
					require.Equal(t, int64(100), prev)
					return &fe.TGetBinlogResult_{
						Status:  &status.TStatus{StatusCode: status.TStatusCode_BINLOG_TOO_OLD_COMMIT_SEQ},
						Binlogs: []*fe.TBinlog{makeTestUpsertBinlog(500, `{"commitSeq":500}`)},
					}, nil
				}
				require.Equal(t, int64(500), prev)
				return &fe.TGetBinlogResult_{
					Status: &status.TStatus{StatusCode: status.TStatusCode_BINLOG_TOO_NEW_COMMIT_SEQ},
				}, nil
			},
		}
		j := &Job{
			Name:     "pjob",
			SyncType: TableSync,
			db:       db,
			progress: reloadPipelineProgress(t, db),
			factory:  &Factory{IRpcFactory: stub},
		}

		err := j.pipelineSync()
		require.Error(t, err)
		require.True(t, xerror.IsCategory(err, xerror.Meta))
		require.Nil(t, j.pipelineCtx)
		require.True(t, j.Status().BinlogGapSuspected)

		require.NoError(t, j.handleError(j.Name, err))
		require.Equal(t, TableFullSync, j.progress.SyncState)

		// Full sync finishes at 500 -> clears binlogGap and resumes incremental sync.
		j.progress.NextWithPersist(500, TableIncrementalSync, Done, "")
		j.clearBinlogGapIfFullSynced()
		require.False(t, j.Status().BinlogGapSuspected)
		defer func() {
			if j.pipelineCtx != nil {
				j.resetPipeline()
			}
		}()

		require.NotPanics(t, func() {
			require.NoError(t, j.pipelineSync())
		})
		require.Equal(t, int64(500), j.pipelineCtx.NextCommitSeq)
	})
}

func TestLockBinlogPostRestartLowCommitSeqAndThrottle(t *testing.T) {
	t.Run("first_lock_after_restart_below_256_is_not_skipped", func(t *testing.T) {
		db := newPipelineTestDB(t, TableSync, 100)
		var lockedSeqs []int64
		stub := &pipelineStubRpc{
			lockBinlogFn: func(_ *base.Spec, _ string, _ int64, seq int64) (*fe.TLockBinlogResult_, error) {
				lockedSeqs = append(lockedSeqs, seq)
				return &fe.TLockBinlogResult_{
					Status:          &status.TStatus{StatusCode: status.TStatusCode_OK},
					LockedCommitSeq: &seq,
				}, nil
			},
		}
		j := &Job{
			Name:     "pjob",
			Id:       "id1",
			SyncType: TableSync,
			Src:      base.Spec{TableId: 11},
			db:       db,
			progress: reloadPipelineProgress(t, db),
			factory:  &Factory{IRpcFactory: stub},
		}

		// Post-restart LockedCommitSeq=0: first call at low seq (100 < 256) MUST register lock.
		require.NoError(t, j.lockBinlog(100))
		require.Equal(t, []int64{100}, lockedSeqs)

		// Throttle boundary: 100+255=355 skipped, 100+256=356 locked.
		require.NoError(t, j.lockBinlog(355))
		require.Equal(t, []int64{100}, lockedSeqs)
		require.NoError(t, j.lockBinlog(356))
		require.Equal(t, []int64{100, 356}, lockedSeqs)

		// LockLastBinlogCommitSeq (-1) always bypasses throttle.
		require.NoError(t, j.lockBinlog(LockLastBinlogCommitSeq))
		require.Equal(t, []int64{100, 356, LockLastBinlogCommitSeq}, lockedSeqs)
	})

	t.Run("zero_locked_seq_response_still_throttles_next_calls", func(t *testing.T) {
		db := newPipelineTestDB(t, TableSync, 100)
		var lockedSeqs []int64
		stub := &pipelineStubRpc{
			lockBinlogFn: func(_ *base.Spec, _ string, _ int64, seq int64) (*fe.TLockBinlogResult_, error) {
				lockedSeqs = append(lockedSeqs, seq)
				zero := int64(0)
				return &fe.TLockBinlogResult_{
					Status:          &status.TStatus{StatusCode: status.TStatusCode_OK},
					LockedCommitSeq: &zero,
				}, nil
			},
		}
		j := &Job{
			Name:     "pjob",
			Id:       "id1",
			SyncType: TableSync,
			Src:      base.Spec{TableId: 11},
			db:       db,
			progress: reloadPipelineProgress(t, db),
			factory:  &Factory{IRpcFactory: stub},
		}

		require.NoError(t, j.lockBinlog(100))
		require.Equal(t, []int64{100}, lockedSeqs)
		// Even if FE returned 0, binlogLocked is now true so 101..255 are throttled.
		require.NoError(t, j.lockBinlog(255))
		require.Equal(t, []int64{100}, lockedSeqs)
		require.NoError(t, j.lockBinlog(256))
		require.Equal(t, []int64{100, 256}, lockedSeqs)
	})
}

func TestBeginTxnTableNotFoundPreservesRollbackPipelineAndPersistsMapping(t *testing.T) {
	db := newPipelineTestDB(t, DBSync, 100)
	p := reloadPipelineProgress(t, db)
	p.TableMapping = map[int64]int64{11: 21, 12: 22}
	p.Persist()

	var rolledBack []int64
	stub := &pipelineStubRpc{
		beginTxnFn: func(_ *base.Spec, _ string, _ []int64) (*fe.TBeginTxnResult_, error) {
			return &fe.TBeginTxnResult_{
				Status: &status.TStatus{
					StatusCode: status.TStatusCode_INTERNAL_ERROR,
					ErrorMsgs:  []string{"can't find table id: 22"},
				},
			}, nil
		},
		rollbackTxnFn: func(_ *base.Spec, txnId int64) (*fe.TRollbackTxnResult_, error) {
			rolledBack = append(rolledBack, txnId)
			return &fe.TRollbackTxnResult_{Status: &status.TStatus{StatusCode: status.TStatusCode_OK}}, nil
		},
		getBinlogFn: func(_ *base.Spec, _ int64, _ int64) (*fe.TGetBinlogResult_, error) {
			return &fe.TGetBinlogResult_{Status: &status.TStatus{StatusCode: status.TStatusCode_BINLOG_TOO_NEW_COMMIT_SEQ}}, nil
		},
	}

	j := &Job{
		Name:     "pjob",
		SyncType: DBSync,
		db:       db,
		progress: reloadPipelineProgress(t, db),
		factory:  &Factory{IRpcFactory: stub},
	}
	j.initializePipelineContext()

	data := &PipelineInMemoryData{
		RunningTxnList: []*TxnContext{{CommitSeq: 101, TxnId: 701}},
	}
	j.progress.NextSubVolatile(LaunchTransaction, data)
	j.progress.PersistInMemoryData()

	txn102 := &TxnContext{
		CommitSeq:    102,
		DestTableIds: []int64{22},
		TableRecords: []*record.TableRecord{{Id: 12}},
	}
	err := j.beginTxn(txn102)
	require.Error(t, err)
	j.resetPipeline()

	require.True(t, j.isNeedRollbackPipeline(), "prior inflight txn 701 must still trigger RollbackPipeline")
	saved := reloadPipelineProgress(t, db)
	require.Equal(t, LaunchTransaction, saved.SubSyncState)
	_, stillPresent := saved.TableMapping[12]
	require.False(t, stillPresent, "stale TableMapping[12] deletion must be persisted")
	require.Equal(t, int64(21), saved.TableMapping[11])

	// Simulate next tick (or restart): RollbackPipeline rolls back txn 701 cleanly.
	j.progress = reloadPipelineProgress(t, db)
	defer func() {
		if j.pipelineCtx != nil {
			j.resetPipeline()
		}
	}()
	require.NoError(t, j.pipelineSync())
	require.Equal(t, []int64{701}, rolledBack)
}

func TestResetPipelineClearsPartialSnapshotParams(t *testing.T) {
	t.Run("earlier_txn_failure_clears_later_partial_snapshot_params", func(t *testing.T) {
		db := newPipelineTestDB(t, TableSync, 100)
		var rolledBack []int64
		stub := &pipelineStubRpc{
			rollbackTxnFn: func(_ *base.Spec, txnId int64) (*fe.TRollbackTxnResult_, error) {
				rolledBack = append(rolledBack, txnId)
				return &fe.TRollbackTxnResult_{Status: &status.TStatus{StatusCode: status.TStatusCode_OK}}, nil
			},
			getBinlogFn: func(_ *base.Spec, prev, _ int64) (*fe.TGetBinlogResult_, error) {
				require.Equal(t, int64(100), prev)
				return &fe.TGetBinlogResult_{
					Status: &status.TStatus{StatusCode: status.TStatusCode_BINLOG_TOO_NEW_COMMIT_SEQ},
				}, nil
			},
		}
		j := &Job{
			Name:     "pjob",
			SyncType: TableSync,
			Src:      base.Spec{TableId: 11, Table: "t1"},
			Dest:     base.Spec{TableId: 21, Table: "t1"},
			db:       db,
			progress: reloadPipelineProgress(t, db),
			factory:  &Factory{IRpcFactory: stub},
		}
		j.initializePipelineContext()

		txn101 := &TxnContext{CommitSeq: 101, TxnId: 701}
		txn102 := &TxnContext{CommitSeq: 102, TxnId: 702}
		data := &PipelineInMemoryData{RunningTxnList: []*TxnContext{txn101, txn102}}
		j.progress.NextSubVolatile(CommitPipeline, data)
		j.progress.PersistInMemoryData()

		j.Extra.PartialSnapshotParams = &PartialSnapshotParams{
			TableId:   11,
			TableName: "t1",
			Replace:   true,
		}
		j.pipelineCtx.Close = true
		j.pipelineCtx.CommitCh <- TxnIngestResult{Context: txn101, Err: xerror.Errorf(xerror.BE, "101 ingest timeout")}

		require.Error(t, j.pipelineSync())
		require.Nil(t, j.pipelineCtx)
		require.Nil(t, j.Extra.PartialSnapshotParams, "resetPipeline must clear stale PartialSnapshotParams")

		// Next tick rolls back 701 and 702 and stays in TableIncrementalSync (does NOT jump to TablePartialSync).
		defer func() {
			if j.pipelineCtx != nil {
				j.resetPipeline()
			}
		}()
		require.NoError(t, j.pipelineSync())
		require.Equal(t, []int64{701, 702}, rolledBack)
		saved := reloadPipelineProgress(t, db)
		require.Equal(t, TableIncrementalSync, saved.SyncState)
	})

	t.Run("valid_partial_snapshot_trigger_still_enters_partial_sync_without_nil_panic", func(t *testing.T) {
		db := newPipelineTestDB(t, TableSync, 100)
		var rolledBack []int64
		stub := &pipelineStubRpc{
			rollbackTxnFn: func(_ *base.Spec, txnId int64) (*fe.TRollbackTxnResult_, error) {
				rolledBack = append(rolledBack, txnId)
				return &fe.TRollbackTxnResult_{Status: &status.TStatus{StatusCode: status.TStatusCode_OK}}, nil
			},
		}
		j := &Job{
			Name:     "pjob",
			SyncType: TableSync,
			Src:      base.Spec{TableId: 11, Table: "t1"},
			Dest:     base.Spec{TableId: 21, Table: "t1"},
			db:       db,
			progress: reloadPipelineProgress(t, db),
			factory:  &Factory{IRpcFactory: stub},
		}
		j.initializePipelineContext()

		txn102 := &TxnContext{CommitSeq: 102, TxnId: 702}
		data := &PipelineInMemoryData{RunningTxnList: []*TxnContext{txn102}}
		j.progress.NextSubVolatile(CommitPipeline, data)
		j.progress.PersistInMemoryData()

		j.Extra.PartialSnapshotParams = &PartialSnapshotParams{
			TableId:   11,
			TableName: "t1",
			Replace:   true,
		}
		j.pipelineCtx.Close = true
		j.pipelineCtx.CommitCh <- TxnIngestResult{Context: txn102, Err: errTriggerPartialSnapshot}

		require.NoError(t, j.pipelineSync())
		require.Equal(t, []int64{702}, rolledBack)
		require.Nil(t, j.pipelineCtx)
		require.Nil(t, j.Extra.PartialSnapshotParams)
		saved := reloadPipelineProgress(t, db)
		require.Equal(t, TablePartialSync, saved.SyncState)
	})
}

func TestPipelineHonorsSkipBySilenceForUpsert(t *testing.T) {
	db := newPipelineTestDB(t, TableSync, 100)
	begun := false
	calls := 0
	var lockedSeqs []int64
	stub := &pipelineStubRpc{
		getBinlogFn: func(_ *base.Spec, prev, _ int64) (*fe.TGetBinlogResult_, error) {
			calls++
			if calls == 1 {
				require.Equal(t, int64(100), prev)
				return &fe.TGetBinlogResult_{
					Status: &status.TStatus{StatusCode: status.TStatusCode_OK},
					Binlogs: []*fe.TBinlog{
						makeTestUpsertBinlog(101, `{"commitSeq":101,"tableRecords":{"11":{"partitionRecords":[{"partitionId":111,"range":"[0,10)","version":2}]}}}`),
					},
				}, nil
			}
			require.Equal(t, int64(101), prev)
			return &fe.TGetBinlogResult_{
				Status: &status.TStatus{StatusCode: status.TStatusCode_BINLOG_TOO_NEW_COMMIT_SEQ},
			}, nil
		},
		beginTxnFn: func(_ *base.Spec, _ string, _ []int64) (*fe.TBeginTxnResult_, error) {
			begun = true
			return nil, errors.New("should have been skipped by SkipBySilence")
		},
		lockBinlogFn: func(_ *base.Spec, _ string, _ int64, seq int64) (*fe.TLockBinlogResult_, error) {
			lockedSeqs = append(lockedSeqs, seq)
			return &fe.TLockBinlogResult_{
				Status:          &status.TStatus{StatusCode: status.TStatusCode_OK},
				LockedCommitSeq: &seq,
			}, nil
		},
	}

	j := &Job{
		Name:     "pjob",
		Id:       "id1",
		SyncType: TableSync,
		Src:      base.Spec{TableId: 11, Table: "t1"},
		Dest:     base.Spec{TableId: 21, Table: "t1"},
		Extra: JobExtra{
			SkipBinlog:    true,
			SkipBy:        SkipBySilence,
			SkipCommitSeq: 101,
		},
		db:       db,
		progress: reloadPipelineProgress(t, db),
		factory:  &Factory{IRpcFactory: stub},
	}
	defer func() {
		if j.pipelineCtx != nil {
			j.resetPipeline()
		}
	}()

	require.NoError(t, j.pipelineSync())
	require.False(t, begun, "UPSERT 101 must be silently skipped without BeginTransaction")
	require.False(t, j.Extra.SkipBinlog, "SkipBinlog flag must be cleared once SkipCommitSeq is persisted")
	saved := reloadPipelineProgress(t, db)
	require.Equal(t, int64(101), saved.PrevCommitSeq)
	require.Equal(t, int64(101), saved.CommitSeq)
	require.Equal(t, []int64{101}, lockedSeqs)
}
