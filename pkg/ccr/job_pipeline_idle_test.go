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
	"fmt"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/selectdb/ccr_syncer/pkg/ccr/record"
	festruct "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/frontendservice"
	tstatus "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/status"
)

func makeTooNewBinlogResp() *festruct.TGetBinlogResult_ {
	resp := festruct.NewTGetBinlogResult_()
	resp.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_BINLOG_TOO_NEW_COMMIT_SEQ}
	return resp
}

func makeUpsertBinlog(commitSeq, tableId, partitionId int64) *festruct.TBinlog {
	data := fmt.Sprintf(
		`{"commitSeq":%d,"txnId":%d,"timeStamp":1,"label":"lbl_%d","dbId":10,"tableRecords":{"%d":{"partitionRecords":[{"partitionId":%d,"version":2}]}}}`,
		commitSeq, commitSeq+1000, commitSeq, tableId, partitionId,
	)
	b := festruct.NewTBinlog()
	b.CommitSeq = &commitSeq
	b.Type = festruct.TBinlogTypePtr(festruct.TBinlogType_UPSERT)
	b.Data = &data
	return b
}

func makeAlterDbPropertyBinlog(commitSeq int64) *festruct.TBinlog {
	data := `{}`
	b := festruct.NewTBinlog()
	b.CommitSeq = &commitSeq
	b.Type = festruct.TBinlogTypePtr(festruct.TBinlogType_ALTER_DATABASE_PROPERTY)
	b.Data = &data
	return b
}

func TestPipelineIdleTooNewSkipsRedundantPersist(t *testing.T) {
	withPipelineCommit(t, true)

	for _, syncType := range []SyncType{DBSync, TableSync} {
		t.Run(syncType.String()+"/clean_done_zero_writes", func(t *testing.T) {
			f := newResyncFixture(t)
			var getBinlogCalls atomic.Int64
			f.fe.getBinlog = func() (*festruct.TGetBinlogResult_, error) {
				getBinlogCalls.Add(1)
				return makeTooNewBinlogResp(), nil
			}
			j := f.newJob(syncType, "src_tbl", "dest_tbl", nil)
			writesBefore := len(f.db.history())

			for i := 0; i < 10; i++ {
				if err := j.sync(); err != nil {
					t.Fatalf("round %d sync failed: %v", i, err)
				}
				if j.progress.SubSyncState != Done {
					t.Fatalf("round %d SubSyncState = %s, want Done", i, j.progress.SubSyncState)
				}
			}

			if got := getBinlogCalls.Load(); got != 10 {
				t.Fatalf("GetBinlog calls = %d, want 10", got)
			}
			if got := len(f.db.history()) - writesBefore; got != 0 {
				t.Fatalf("UpdateProgress calls = %d, want 0", got)
			}

			// After restart, loading a clean Done progress from DB must also do 0 writes on TOO_NEW.
			j = f.restart(j)
			writesBefore = len(f.db.history())
			getBinlogCalls.Store(0)
			for i := 0; i < 10; i++ {
				if err := j.sync(); err != nil {
					t.Fatalf("post-restart round %d sync failed: %v", i, err)
				}
			}
			if got := getBinlogCalls.Load(); got != 10 {
				t.Fatalf("post-restart GetBinlog calls = %d, want 10", got)
			}
			if got := len(f.db.history()) - writesBefore; got != 0 {
				t.Fatalf("post-restart UpdateProgress calls = %d, want 0", got)
			}
		})
	}

	t.Run("from_CommitPipeline_persists_once_then_zero", func(t *testing.T) {
		f := newResyncFixture(t)
		f.fe.getBinlog = func() (*festruct.TGetBinlogResult_, error) {
			return makeTooNewBinlogResp(), nil
		}
		j := f.newJob(DBSync, "", "", nil)
		// Simulate an in-process pipeline that previously checkpointed CommitPipeline with "{}".
		j.initializePipelineContext()
		data := &PipelineInMemoryData{}
		j.progress.NextSubVolatile(CommitPipeline, data)
		j.progress.DoneSubCheckpoint(CommitPipeline, data)

		writesBefore := len(f.db.history())
		if err := j.sync(); err != nil {
			t.Fatalf("first idle sync failed: %v", err)
		}
		if got := len(f.db.history()) - writesBefore; got != 1 {
			t.Fatalf("first idle transition UpdateProgress calls = %d, want 1", got)
		}
		stored, _ := f.stored()
		if stored.SubSyncState != Done || stored.PersistData != "" || stored.PrevCommitSeq != resyncCommitSeq {
			t.Fatalf("stored after idle transition = %+v", stored)
		}

		// Subsequent 10 TOO_NEW ticks must perform 0 DB writes.
		writesBefore = len(f.db.history())
		for i := 0; i < 10; i++ {
			if err := j.sync(); err != nil {
				t.Fatalf("idle round %d failed: %v", i, err)
			}
		}
		if got := len(f.db.history()) - writesBefore; got != 0 {
			t.Fatalf("steady idle UpdateProgress calls = %d, want 0", got)
		}
	})

	t.Run("from_nonempty_PersistData_persists_once_then_zero", func(t *testing.T) {
		f := newResyncFixture(t)
		f.fe.getBinlog = func() (*festruct.TGetBinlogResult_, error) {
			return makeTooNewBinlogResp(), nil
		}
		j := f.newJob(DBSync, "", "", nil)
		j.progress.PersistData = `{"stale":"payload"}`
		j.progress.Persist()

		writesBefore := len(f.db.history())
		if err := j.sync(); err != nil {
			t.Fatalf("first idle sync failed: %v", err)
		}
		if got := len(f.db.history()) - writesBefore; got != 1 {
			t.Fatalf("first idle cleanup UpdateProgress calls = %d, want 1", got)
		}
		stored, _ := f.stored()
		if stored.SubSyncState != Done || stored.PersistData != "" {
			t.Fatalf("stored = %+v, want Done with empty PersistData", stored)
		}

		writesBefore = len(f.db.history())
		for i := 0; i < 10; i++ {
			if err := j.sync(); err != nil {
				t.Fatalf("idle round %d failed: %v", i, err)
			}
		}
		if got := len(f.db.history()) - writesBefore; got != 0 {
			t.Fatalf("steady idle UpdateProgress calls = %d, want 0", got)
		}
	})
}

func TestPipelineIdleFilteredUpsertAdvancesAndPersistsOnce(t *testing.T) {
	withPipelineCommit(t, true)
	withFlag(t, &featureSkipCheckAsyncMvTable, true)

	t.Run("db_incremental_filtered_tail", func(t *testing.T) {
		f := newResyncFixture(t)
		const droppedTableId int64 = 9999
		f.thrift.droppedTables = map[int64]struct{}{droppedTableId: {}}

		var batchServed atomic.Bool
		var lastReqSeq atomic.Int64
		f.fe.getBinlog = func() (*festruct.TGetBinlogResult_, error) {
			if batchServed.CompareAndSwap(false, true) {
				resp := festruct.NewTGetBinlogResult_()
				resp.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}
				resp.Binlogs = []*festruct.TBinlog{
					makeUpsertBinlog(101, droppedTableId, 5001),
					makeUpsertBinlog(102, droppedTableId, 5001),
				}
				return resp, nil
			}
			return makeTooNewBinlogResp(), nil
		}

		j := f.newJob(DBSync, "", "", nil)
		writesBefore := len(f.db.history())

		if err := j.sync(); err != nil {
			t.Fatalf("filtered tail sync failed: %v", err)
		}
		if got := len(f.db.history()) - writesBefore; got != 1 {
			t.Fatalf("filtered tail UpdateProgress calls = %d, want 1", got)
		}
		stored, _ := f.stored()
		if stored.PrevCommitSeq != 102 || stored.CommitSeq != 102 || stored.SubSyncState != Done || stored.PersistData != "" {
			t.Fatalf("stored after filtered tail = %+v, want seq 102 Done", stored)
		}

		// Steady idle ticks after filtered advancement must write 0 times.
		writesBefore = len(f.db.history())
		for i := 0; i < 10; i++ {
			if err := j.sync(); err != nil {
				t.Fatalf("idle round %d failed: %v", i, err)
			}
		}
		if got := len(f.db.history()) - writesBefore; got != 0 {
			t.Fatalf("steady idle UpdateProgress calls = %d, want 0", got)
		}

		// Crash recovery: restarted job must resume at 102 (no regression) and do 0 writes on TOO_NEW.
		j = f.restart(j)
		writesBefore = len(f.db.history())
		for i := 0; i < 3; i++ {
			if err := j.sync(); err != nil {
				t.Fatalf("post-restart round %d failed: %v", i, err)
			}
			lastReqSeq.Store(j.pipelineCtx.NextCommitSeq)
		}
		if lastReqSeq.Load() != 102 {
			t.Fatalf("post-restart NextCommitSeq = %d, want 102", lastReqSeq.Load())
		}
		if got := len(f.db.history()) - writesBefore; got != 0 {
			t.Fatalf("post-restart idle UpdateProgress calls = %d, want 0", got)
		}
	})

	t.Run("db_tables_incremental_filtered_tail_switches_sync_state", func(t *testing.T) {
		f := newResyncFixture(t)
		var batchServed atomic.Bool
		f.fe.getBinlog = func() (*festruct.TGetBinlogResult_, error) {
			if batchServed.CompareAndSwap(false, true) {
				resp := festruct.NewTGetBinlogResult_()
				resp.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}
				resp.Binlogs = []*festruct.TBinlog{
					makeUpsertBinlog(101, resyncSrcTableId, 5001),
					makeUpsertBinlog(102, resyncSrcTableId, 5001),
				}
				return resp, nil
			}
			return makeTooNewBinlogResp(), nil
		}

		j := f.newJob(DBSync, "", "", nil)
		j.progress.SyncState = DBTablesIncrementalSync
		j.progress.TableCommitSeqMap = map[int64]int64{resyncSrcTableId: 102}
		j.progress.Persist()

		writesBefore := len(f.db.history())
		if err := j.sync(); err != nil {
			t.Fatalf("sync failed: %v", err)
		}
		if got := len(f.db.history()) - writesBefore; got != 1 {
			t.Fatalf("UpdateProgress calls = %d, want 1", got)
		}
		stored, _ := f.stored()
		if stored.SyncState != DBIncrementalSync || stored.PrevCommitSeq != 102 || stored.CommitSeq != 102 || len(stored.TableCommitSeqMap) != 0 || stored.SubSyncState != Done {
			t.Fatalf("stored after state switch = %+v", stored)
		}

		writesBefore = len(f.db.history())
		for i := 0; i < 10; i++ {
			if err := j.sync(); err != nil {
				t.Fatalf("idle round %d failed: %v", i, err)
			}
		}
		if got := len(f.db.history()) - writesBefore; got != 0 {
			t.Fatalf("steady idle UpdateProgress calls = %d, want 0", got)
		}
	})

	t.Run("filtered_upsert_before_non_upsert_advances_and_handles_ddl", func(t *testing.T) {
		f := newResyncFixture(t)
		const droppedTableId int64 = 9999
		f.thrift.droppedTables = map[int64]struct{}{droppedTableId: {}}

		var batchServed atomic.Bool
		f.fe.getBinlog = func() (*festruct.TGetBinlogResult_, error) {
			if batchServed.CompareAndSwap(false, true) {
				resp := festruct.NewTGetBinlogResult_()
				resp.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}
				resp.Binlogs = []*festruct.TBinlog{
					makeUpsertBinlog(101, droppedTableId, 5001),
					makeAlterDbPropertyBinlog(102),
				}
				return resp, nil
			}
			return makeTooNewBinlogResp(), nil
		}

		j := f.newJob(DBSync, "", "", nil)
		writesBefore := len(f.db.history())
		if err := j.sync(); err != nil {
			t.Fatalf("sync failed: %v", err)
		}
		hist := f.db.history()[writesBefore:]
		saw101 := false
		for _, raw := range hist {
			var p JobProgress
			if err := json.Unmarshal([]byte(raw), &p); err != nil {
				t.Fatalf("unmarshal progress: %v", err)
			}
			if p.PrevCommitSeq == 101 && p.SubSyncState == Done {
				saw101 = true
			}
		}
		if !saw101 {
			t.Fatalf("expected filtered upsert 101 to be checkpointed before DUMMY 102, history=%v", hist)
		}
		stored, _ := f.stored()
		if stored.PrevCommitSeq != 102 || stored.CommitSeq != 102 || stored.SubSyncState != Done {
			t.Fatalf("stored = %+v, want seq 102 Done", stored)
		}

		writesBefore = len(f.db.history())
		for i := 0; i < 10; i++ {
			if err := j.sync(); err != nil {
				t.Fatalf("idle round %d failed: %v", i, err)
			}
		}
		if got := len(f.db.history()) - writesBefore; got != 0 {
			t.Fatalf("steady idle UpdateProgress calls = %d, want 0", got)
		}
	})
}

func TestPipelineCommitAndResyncPersistWithoutLoss(t *testing.T) {
	withPipelineCommit(t, true)
	withFlag(t, resyncNotContinuousPartitions, true)

	t.Run("inflight_commit_and_tail_filtered_upsert", func(t *testing.T) {
		f := newResyncFixture(t)
		f.fe.commitResult = notContinuousCommitResult()
		f.fe.getBinlog = func() (*festruct.TGetBinlogResult_, error) {
			return makeTooNewBinlogResp(), nil
		}

		j := f.newJob(DBSync, "", "", nil)
		j.initializePipelineContext()
		// Use TxnId = -1 so applyTxn sets PrevTxnId = -1 and getNextBinlogs returns TOO_NEW
		// without attempting a SQL TCP wait in this unit test.
		txn := &TxnContext{
			CommitSeq:    101,
			TxnId:        -1,
			DestTableIds: []int64{resyncDestTableId},
		}
		data := &PipelineInMemoryData{
			RunningTxnList: []*TxnContext{txn},
			CommitableTxn:  txn,
		}
		j.pipelineCtx.NextCommitSeq = 102
		// Simulate upsert 102 already filtered while txn 101 is still in-flight.
		j.pipelineCtx.SkippedCommitSeq = 102
		j.progress.NextSubVolatile(CommitPipeline, data)
		j.progress.NextSubCheckpoint(CommitPipelineTransaction, data)

		writesBefore := len(f.db.history())
		if err := j.sync(); err != nil {
			t.Fatalf("sync failed: %v", err)
		}
		hist := f.db.history()[writesBefore:]
		if len(hist) != 2 {
			t.Fatalf("expected 2 writes (commit 101 + advance skipped 102 to Done), got %d: %v", len(hist), hist)
		}
		var first, second JobProgress
		if err := json.Unmarshal([]byte(hist[0]), &first); err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal([]byte(hist[1]), &second); err != nil {
			t.Fatal(err)
		}
		// Txn 101 must be persisted at 101 first (never prematurely jumped to 102 before commit).
		if first.PrevCommitSeq != 101 || first.SubSyncState != CommitPipeline {
			t.Fatalf("first write = %+v, want seq 101 CommitPipeline", first)
		}
		// After RunningTxnList is empty, filtered 102 is advanced and persisted as Done.
		if second.PrevCommitSeq != 102 || second.CommitSeq != 102 || second.SubSyncState != Done || second.PersistData != "" {
			t.Fatalf("second write = %+v, want seq 102 Done", second)
		}

		// Subsequent 10 TOO_NEW ticks must write 0 times.
		writesBefore = len(f.db.history())
		for i := 0; i < 10; i++ {
			if err := j.sync(); err != nil {
				t.Fatalf("idle round %d failed: %v", i, err)
			}
		}
		if got := len(f.db.history()) - writesBefore; got != 0 {
			t.Fatalf("steady idle UpdateProgress calls = %d, want 0", got)
		}
	})

	t.Run("rollback_clears_skipped_commit_seq", func(t *testing.T) {
		f := newResyncFixture(t)
		f.fe.getBinlog = func() (*festruct.TGetBinlogResult_, error) {
			return makeTooNewBinlogResp(), nil
		}

		j := f.newJob(DBSync, "", "", nil)
		j.initializePipelineContext()
		txn := &TxnContext{
			CommitSeq:    101,
			TxnId:        702,
			DestTableIds: []int64{resyncDestTableId},
		}
		data := &PipelineInMemoryData{RunningTxnList: []*TxnContext{txn}}
		j.pipelineCtx.NextCommitSeq = 102
		j.pipelineCtx.SkippedCommitSeq = 102
		j.progress.NextSubVolatile(RollbackPipeline, data)
		j.progress.NextSubCheckpoint(RollbackPipeline, data)

		if err := j.sync(); err != nil {
			t.Fatalf("rollback sync failed: %v", err)
		}
		stored, _ := f.stored()
		if stored.PrevCommitSeq != resyncCommitSeq || stored.CommitSeq != resyncCommitSeq || stored.SubSyncState != Done {
			t.Fatalf("rollback must not advance past rolled-back txn 101: stored = %+v", stored)
		}
		if j.pipelineCtx.SkippedCommitSeq != 0 {
			t.Fatalf("SkippedCommitSeq = %d, want 0 after rollback", j.pipelineCtx.SkippedCommitSeq)
		}
	})

	t.Run("commit_with_ccr_resync_persists_atomically", func(t *testing.T) {
		f := newResyncFixture(t)
		f.fe.commitResult = notContinuousCommitResult(3001)
		f.destMeta.tableNames[resyncDestTableId] = "t1"
		f.destMeta.partitionNames[3001] = "p1"
		f.fe.getBinlog = func() (*festruct.TGetBinlogResult_, error) {
			return makeTooNewBinlogResp(), nil
		}

		j := f.newJob(DBSync, "", "", nil)
		j.cancel() // startCcrResync waits for txn 801 on j.ctx; cancel stops it immediately without TCP
		j.initializePipelineContext()
		txn1 := &TxnContext{
			CommitSeq:    101,
			TxnId:        801,
			DestTableIds: []int64{resyncDestTableId},
			CcrSources:   []*festruct.TCcrPartitionSource{ccrSource(3001, 4001)},
			TableRecords: []*record.TableRecord{ccrTableRecord(resyncSrcTableId, 4001)},
		}
		txn2 := &TxnContext{
			CommitSeq:    102,
			TxnId:        802,
			DestTableIds: []int64{resyncDestTableId},
		}
		data := &PipelineInMemoryData{
			RunningTxnList: []*TxnContext{txn1, txn2},
			CommitableTxn:  txn1,
		}
		j.pipelineCtx.NextCommitSeq = 102
		j.progress.NextSubVolatile(CommitPipeline, data)
		j.progress.NextSubCheckpoint(CommitPipelineTransaction, data)

		writesBefore := len(f.db.history())
		err := j.sync()
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("sync err = %v, want context.Canceled from startCcrResync wait", err)
		}

		sawRollbackResync := false
		for _, raw := range f.db.history()[writesBefore:] {
			var p JobProgress
			if err := json.Unmarshal([]byte(raw), &p); err != nil {
				t.Fatal(err)
			}
			if p.SubSyncState == RollbackPipeline && p.CcrResync != nil && p.PrevCommitSeq == 101 {
				sawRollbackResync = true
			}
		}
		if !sawRollbackResync {
			t.Fatalf("RollbackPipeline with CcrResync was never persisted: %v", f.db.history()[writesBefore:])
		}
		stored, hasResync := f.stored()
		if !hasResync || stored.CcrResync == nil || stored.SubSyncState != Done || stored.PrevCommitSeq != 101 {
			t.Fatalf("CcrResync was not preserved after RollbackPipeline -> Done: stored=%+v, hasResync=%t", stored, hasResync)
		}
		if j.progress.isIdleDonePersisted() {
			t.Fatal("progress with CcrResync must never be treated as idle Done")
		}
	})
}

func TestPipelineIdlePrevTxnIdWaitAndPersist(t *testing.T) {
	withPipelineCommit(t, true)

	t.Run("prev_txn_id_wait_is_not_skipped", func(t *testing.T) {
		f := newResyncFixture(t)
		f.fe.getBinlog = func() (*festruct.TGetBinlogResult_, error) {
			return makeTooNewBinlogResp(), nil
		}

		j := f.newJob(DBSync, "", "", nil)
		j.progress.PrevTxnId = 888
		j.progress.Persist()
		j.initializePipelineContext()
		// Cancel pipelineCtx so WaitTransactionDoneWithContext returns context.Canceled immediately
		// without needing a live SQL port.
		j.pipelineCtx.Cancel()

		writesBefore := len(f.db.history())
		err := j.sync()
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled from WaitTransactionDoneWithContext", err)
		}
		if j.progress.PrevTxnId != 888 {
			t.Fatalf("PrevTxnId = %d, want 888 preserved when wait cancelled", j.progress.PrevTxnId)
		}
		if got := len(f.db.history()) - writesBefore; got != 0 {
			t.Fatalf("UpdateProgress calls = %d, want 0 when wait fails", got)
		}
	})

	t.Run("after_prev_txn_id_cleared_transitions_from_LaunchTransaction_to_Done_once", func(t *testing.T) {
		f := newResyncFixture(t)
		f.fe.getBinlog = func() (*festruct.TGetBinlogResult_, error) {
			return makeTooNewBinlogResp(), nil
		}

		j := f.newJob(DBSync, "", "", nil)
		j.initializePipelineContext()
		// Reproduce the exact DB state left by getNextBinlogs() after waiting on PrevTxnId:
		// PrevTxnId was cleared to -1 and Persist() ran while SubSyncState was LaunchTransaction.
		data := &PipelineInMemoryData{}
		j.progress.NextSubVolatile(LaunchTransaction, data)
		j.progress.PrevTxnId = -1
		j.progress.Persist()

		writesBefore := len(f.db.history())
		if err := j.sync(); err != nil {
			t.Fatalf("sync failed: %v", err)
		}
		if got := len(f.db.history()) - writesBefore; got != 1 {
			t.Fatalf("UpdateProgress calls = %d, want 1 to transition LaunchTransaction -> Done", got)
		}
		stored, _ := f.stored()
		if stored.SubSyncState != Done || stored.PrevTxnId != -1 || stored.PersistData != "" {
			t.Fatalf("stored = %+v, want Done with PrevTxnId=-1", stored)
		}

		// Subsequent 10 TOO_NEW ticks must do 0 writes.
		writesBefore = len(f.db.history())
		for i := 0; i < 10; i++ {
			if err := j.sync(); err != nil {
				t.Fatalf("idle round %d failed: %v", i, err)
			}
		}
		if got := len(f.db.history()) - writesBefore; got != 0 {
			t.Fatalf("steady idle UpdateProgress calls = %d, want 0", got)
		}
	})

	t.Run("unpersisted_in_memory_mutation_forces_persist", func(t *testing.T) {
		f := newResyncFixture(t)
		f.fe.getBinlog = func() (*festruct.TGetBinlogResult_, error) {
			return makeTooNewBinlogResp(), nil
		}

		j := f.newJob(DBSync, "", "", nil)
		// Mutate TableMapping in memory without calling Persist(): idle yield must not skip Persist.
		j.progress.TableMapping[2002] = 3002

		writesBefore := len(f.db.history())
		if err := j.sync(); err != nil {
			t.Fatalf("sync failed: %v", err)
		}
		if got := len(f.db.history()) - writesBefore; got != 1 {
			t.Fatalf("UpdateProgress calls = %d, want 1 for unpersisted TableMapping change", got)
		}
		stored, _ := f.stored()
		if stored.TableMapping[2002] != 3002 {
			t.Fatalf("stored TableMapping = %v, want 2002->3002", stored.TableMapping)
		}
	})
}

func TestPipelineIdleRetryCreateCleanupAndSkipCommand(t *testing.T) {
	withPipelineCommit(t, true)

	t.Run("retry_create_cleanup_failure_no_extra_writes_and_success_persists_once", func(t *testing.T) {
		f, j, fe := ownershipFixture(t)
		fe.onGetBinlog = func(int64) (*festruct.TGetBinlogResult_, error) {
			return makeTooNewBinlogResp(), nil
		}
		alias := "ccr_create_00000000000000000000000000000001"
		aliasId := fe.dest.createTable(alias)
		j.progress.PendingCreateCleanup = []PendingCreate{{
			CommitSeq: 101,
			SrcID:     1005,
			Name:      "x",
			Alias:     alias,
			DestID:    aliasId,
		}}
		j.progress.Persist()

		dest := j.IDest.(*fakeE2ESpecer)
		dest.onDropTable = func(string) error { return io.ErrUnexpectedEOF }

		// Failed DROP must retain PendingCreateCleanup and do 0 progress writes across 10 idle ticks.
		writesBefore := len(f.db.history())
		for i := 0; i < 10; i++ {
			if err := j.sync(); err != nil {
				t.Fatalf("idle round %d failed: %v", i, err)
			}
		}
		if got := len(f.db.history()) - writesBefore; got != 0 {
			t.Fatalf("failed cleanup idle UpdateProgress calls = %d, want 0", got)
		}
		if !fe.dest.exactExistsByName(alias) {
			t.Fatal("alias unexpectedly dropped while DROP failed")
		}

		// Once DROP succeeds and cooldown passes, idle tick must drop alias and persist once with Done.
		dest.onDropTable = nil
		j.nextCreateCleanup = time.Time{}
		writesBefore = len(f.db.history())
		if err := j.sync(); err != nil {
			t.Fatalf("cleanup retry sync failed: %v", err)
		}
		if got := len(f.db.history()) - writesBefore; got != 1 {
			t.Fatalf("successful cleanup UpdateProgress calls = %d, want 1", got)
		}
		stored, _ := f.stored()
		if len(stored.PendingCreateCleanup) != 0 || stored.SubSyncState != Done || fe.dest.exactExistsByName(alias) {
			t.Fatalf("cleanup did not complete cleanly: stored=%+v, aliasExists=%t", stored, fe.dest.exactExistsByName(alias))
		}

		// Steady idle after cleanup must do 0 writes.
		writesBefore = len(f.db.history())
		for i := 0; i < 10; i++ {
			if err := j.sync(); err != nil {
				t.Fatalf("post-cleanup idle round %d failed: %v", i, err)
			}
		}
		if got := len(f.db.history()) - writesBefore; got != 0 {
			t.Fatalf("post-cleanup idle UpdateProgress calls = %d, want 0", got)
		}
	})

	t.Run("pending_skip_fullsync_command_not_lost_while_idle", func(t *testing.T) {
		f := newResyncFixture(t)
		f.fe.getBinlog = func() (*festruct.TGetBinlogResult_, error) {
			return makeTooNewBinlogResp(), nil
		}
		j := f.newJob(DBSync, "", "", nil)

		writesBefore := len(f.db.history())
		for i := 0; i < 5; i++ {
			if err := j.sync(); err != nil {
				t.Fatalf("idle round %d failed: %v", i, err)
			}
		}
		if got := len(f.db.history()) - writesBefore; got != 0 {
			t.Fatalf("idle UpdateProgress calls = %d, want 0", got)
		}

		// Inject user SkipByFullSync command while pipeline is idle.
		j.Extra.SkipBinlog = true
		j.Extra.SkipBy = SkipByFullSync
		writesBefore = len(f.db.history())
		if err := j.sync(); err != nil {
			t.Fatalf("skip fullsync tick failed: %v", err)
		}
		if got := len(f.db.history()) - writesBefore; got == 0 {
			t.Fatal("expected DBFullSync transition to be persisted")
		}
		stored, _ := f.stored()
		if stored.SyncState != DBFullSync || stored.SubSyncState != BeginCreateSnapshot {
			t.Fatalf("stored = %+v, want DBFullSync/BeginCreateSnapshot", stored)
		}
	})
}
