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
	"testing"

	"github.com/selectdb/ccr_syncer/pkg/ccr/base"
	"github.com/selectdb/ccr_syncer/pkg/ccr/record"
	"github.com/selectdb/ccr_syncer/pkg/rpc"
	festruct "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/frontendservice"
	tstatus "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/status"
)

func makeReplaceTableBinlog(t *testing.T, commitSeq, originId int64, originName string,
	newId int64, newName string, swap bool) *festruct.TBinlog {
	t.Helper()
	raw, err := json.Marshal(&record.ReplaceTableRecord{
		OriginTableId:   originId,
		OriginTableName: originName,
		NewTableId:      newId,
		NewTableName:    newName,
		SwapTable:       swap,
	})
	if err != nil {
		t.Fatalf("marshal ReplaceTableRecord: %v", err)
	}
	data := string(raw)
	typ := festruct.TBinlogType_REPLACE_TABLE
	return &festruct.TBinlog{
		CommitSeq: &commitSeq,
		Type:      &typ,
		Data:      &data,
	}
}

// P1-1: Source renames t(1001) -> v at 101, then REPLACE v(1001) WITH u(1002) (swap=false) at 102.
// Target has synced t:2001, u:2002 and unrelated independent table v:9001.
// Skipping 101 and replaying 102 must NOT overwrite v:9001.
func TestCcrResyncReplaceAfterRenameProtectsUnrelatedTable(t *testing.T) {
	for _, tc := range []struct {
		name            string
		droppedTableMap map[int64]int64
	}{
		{name: "with_drop_seq", droppedTableMap: map[int64]int64{1001: 102}},
		{name: "without_drop_seq_old_fe", droppedTableMap: nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dest := newFakeDestCluster(map[int64]string{
				2001: "t",
				2002: "u",
				9001: "v",
			})
			f := newResyncFixture(t)
			srcSpec := &fakeE2ESpecer{
				isSrc: true,
				onCreatePart: func(string, string, []string) error {
					return base.ErrBackupTableNotFound
				},
			}
			destSpec := &fakeE2ESpecer{dest: dest}
			fe := &fakeE2EFeRpc{fakeReviewFeRpc: &fakeReviewFeRpc{fakeResyncFeRpc: f.fe, nextTxnId: 500}, dest: dest}
			thrift := &fakeReviewThriftMetaFactory{
				env:             f.env,
				droppedTables:   map[int64]struct{}{1001: {}},
				droppedTableMap: tc.droppedTableMap,
			}
			f.factory = NewFactory(
				&fakeE2ERpcFactory{fe: fe},
				&fakeE2EMetaFactory{
					src:  &fakeE2EMeta{fakeResyncMeta: f.srcMeta},
					dest: &fakeE2EMeta{fakeResyncMeta: f.destMeta, dest: dest},
				},
				&fakeE2ESpecerFactory{src: srcSpec, dest: destSpec},
				thrift,
			)

			j := f.newJob(DBSync, "", "", nil)
			j.progress.TableMapping = map[int64]int64{1001: 2001, 1002: 2002}
			j.progress.TableNameMapping = map[int64]string{1001: "t", 1002: "u"}
			j.progress.Persist()

			if err := j.NewPartialSnapshot(1001, "t", []string{"p1"}, false, false); err != nil {
				t.Fatalf("NewPartialSnapshot: %v", err)
			}
			if err := j.partialSync(); err != nil {
				t.Fatalf("partialSync: %v", err)
			}
			expectState(t, "after dropped partialSync", j.progress, DBTablesIncrementalSync, Done)

			// 101 RENAME t -> v is skipped.
			j.progress.CommitSeq = 101
			if err := j.handleRenameTable(makeRenameTableBinlog(t, 101, 1001, "t", "v")); err != nil {
				t.Fatalf("handleRenameTable: %v", err)
			}
			j.afterHandleBinlog(101)

			// 102 REPLACE v(1001) WITH u(1002) swap=false must refuse to overwrite independent v:9001.
			j.progress.CommitSeq = 102
			err := j.handleReplaceTable(makeReplaceTableBinlog(t, 102, 1001, "v", 1002, "u", false))
			if err == nil {
				t.Fatalf("expected error refusing to overwrite unrelated target table v:9001")
			}

			gotTables := dest.snapshotTables()
			if gotTables[2001] != "t" || gotTables[2002] != "u" || gotTables[9001] != "v" || len(gotTables) != 3 {
				t.Fatalf("dest tables modified unexpectedly: %v", gotTables)
			}
			if j.progress.TableMapping[1001] != 2001 || j.progress.TableMapping[1002] != 2002 {
				t.Fatalf("TableMapping modified on error: %v", j.progress.TableMapping)
			}
		})
	}
}

// P1-1 positive control: same rename t->v + REPLACE v WITH u (swap=false), without any unrelated v on target.
// Must succeed (both with and without dropSeq) and leave only {2002: v}, cleaning mappings and TableCommitSeqMap.
func TestCcrResyncReplaceAfterRenameWithoutConflictSucceeds(t *testing.T) {
	for _, tc := range []struct {
		name            string
		droppedTableMap map[int64]int64
	}{
		{name: "with_drop_seq", droppedTableMap: map[int64]int64{1001: 102}},
		{name: "without_drop_seq_old_fe", droppedTableMap: nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dest := newFakeDestCluster(map[int64]string{
				2001: "t",
				2002: "u",
			})
			f := newResyncFixture(t)
			srcSpec := &fakeE2ESpecer{
				isSrc: true,
				onCreatePart: func(string, string, []string) error {
					return base.ErrBackupTableNotFound
				},
			}
			destSpec := &fakeE2ESpecer{dest: dest}
			fe := &fakeE2EFeRpc{fakeReviewFeRpc: &fakeReviewFeRpc{fakeResyncFeRpc: f.fe, nextTxnId: 500}, dest: dest}
			thrift := &fakeReviewThriftMetaFactory{
				env:             f.env,
				droppedTables:   map[int64]struct{}{1001: {}},
				droppedTableMap: tc.droppedTableMap,
			}
			f.factory = NewFactory(
				&fakeE2ERpcFactory{fe: fe},
				&fakeE2EMetaFactory{
					src:  &fakeE2EMeta{fakeResyncMeta: f.srcMeta},
					dest: &fakeE2EMeta{fakeResyncMeta: f.destMeta, dest: dest},
				},
				&fakeE2ESpecerFactory{src: srcSpec, dest: destSpec},
				thrift,
			)

			j := f.newJob(DBSync, "", "", nil)
			j.progress.TableMapping = map[int64]int64{1001: 2001, 1002: 2002}
			j.progress.TableNameMapping = map[int64]string{1001: "t", 1002: "u"}
			j.progress.Persist()

			if err := j.NewPartialSnapshot(1001, "t", []string{"p1"}, false, false); err != nil {
				t.Fatalf("NewPartialSnapshot: %v", err)
			}
			if err := j.partialSync(); err != nil {
				t.Fatalf("partialSync: %v", err)
			}
			expectState(t, "after dropped partialSync", j.progress, DBTablesIncrementalSync, Done)

			j.progress.CommitSeq = 101
			if err := j.handleRenameTable(makeRenameTableBinlog(t, 101, 1001, "t", "v")); err != nil {
				t.Fatalf("handleRenameTable: %v", err)
			}
			j.afterHandleBinlog(101)

			j.progress.CommitSeq = 102
			if err := j.handleReplaceTable(makeReplaceTableBinlog(t, 102, 1001, "v", 1002, "u", false)); err != nil {
				t.Fatalf("handleReplaceTable: %v", err)
			}
			j.afterHandleBinlog(102)

			gotTables := dest.snapshotTables()
			if len(gotTables) != 1 || gotTables[2002] != "v" {
				t.Fatalf("dest tables = %v, want only {2002: v}", gotTables)
			}
			if _, ok := j.progress.TableMapping[1001]; ok {
				t.Fatalf("TableMapping still contains replaced origin table 1001")
			}
			if j.progress.TableMapping[1002] != 2002 || j.progress.TableNameMapping[1002] != "v" {
				t.Fatalf("unexpected mappings for 1002: mapping=%v name=%v", j.progress.TableMapping, j.progress.TableNameMapping)
			}
			if _, ok := j.progress.TableCommitSeqMap[1001]; ok {
				t.Fatalf("TableCommitSeqMap still contains 1001")
			}
			if j.progress.SyncState != DBIncrementalSync {
				t.Fatalf("SyncState = %s, want %s", j.progress.SyncState, DBIncrementalSync)
			}
		})
	}
}

// P1-2: Two synced tables t(1001->2001) and u(1002->2002) swap names via REPLACE swap=true
// before t's partial sync backup runs (tbl_replace_swap scenario).
// Must fall back to DBFullSync instead of getting stuck retrying in DBPartialSync/GetSnapshotInfo.
func TestCcrResyncReplaceSwapTwoSyncedTablesFallsBackToFullSync(t *testing.T) {
	dest := newFakeDestCluster(map[int64]string{
		2001: "t",
		2002: "u",
	})
	f := newResyncFixture(t)
	// After swap=true: source table 1001 is now named "u", and snapshot of "t" has id 1002.
	f.srcMeta.tableNames[1001] = "u"
	f.srcMeta.tableNames[1002] = "t"
	srcSpec := &fakeE2ESpecer{isSrc: true}
	destSpec := &fakeE2ESpecer{dest: dest}
	fe := &fakeE2EFeRpc{
		fakeReviewFeRpc: &fakeReviewFeRpc{fakeResyncFeRpc: f.fe, nextTxnId: 500},
		dest:            dest,
		onGetSnapshot: func(string) (*festruct.TGetSnapshotResult_, error) {
			return makeSnapshotResp(t, 102, "t", 1002, map[string]int64{"p1": 4002}), nil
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
	j.progress.TableMapping = map[int64]int64{1001: 2001, 1002: 2002}
	j.progress.TableNameMapping = map[int64]string{1001: "t", 1002: "u"}
	j.progress.Persist()

	if err := j.NewPartialSnapshot(1001, "t", []string{"p1"}, false, false); err != nil {
		t.Fatalf("NewPartialSnapshot: %v", err)
	}
	for step := 0; step < 5 && j.progress.SyncState == DBPartialSync; step++ {
		if err := j.partialSync(); err != nil {
			t.Fatalf("partialSync stuck with error: %v", err)
		}
	}
	expectState(t, "after swap=true table id mismatch", j.progress, DBFullSync, BeginCreateSnapshot)
	stored, _ := f.stored()
	expectState(t, "persisted after swap=true", stored, DBFullSync, BeginCreateSnapshot)
}

// P1-3: Older FE without dropped_table_map (no dropSeq) replaces t(1001) with u(1002) (swap=false)
// before t's partial sync backup runs. Snapshot of "t" returns id 1002 != 1001.
// Must fall back to DBFullSync instead of writing MaxInt64 and skipping REPLACE_TABLE.
func TestCcrResyncReplaceNoSwapOldFeFallsBackToFullSync(t *testing.T) {
	dest := newFakeDestCluster(map[int64]string{
		2001: "t",
		2002: "u",
	})
	f := newResyncFixture(t)
	srcSpec := &fakeE2ESpecer{isSrc: true}
	destSpec := &fakeE2ESpecer{dest: dest}
	fe := &fakeE2EFeRpc{
		fakeReviewFeRpc: &fakeReviewFeRpc{fakeResyncFeRpc: f.fe, nextTxnId: 500},
		dest:            dest,
		onGetSnapshot: func(string) (*festruct.TGetSnapshotResult_, error) {
			return makeSnapshotResp(t, 102, "t", 1002, map[string]int64{"p1": 4002}), nil
		},
	}
	thrift := &fakeReviewThriftMetaFactory{
		env:           f.env,
		droppedTables: map[int64]struct{}{1001: {}},
		// Older FE: droppedTableMap is nil (no dropSeq).
	}
	f.factory = NewFactory(
		&fakeE2ERpcFactory{fe: fe},
		&fakeE2EMetaFactory{
			src:  &fakeE2EMeta{fakeResyncMeta: f.srcMeta},
			dest: &fakeE2EMeta{fakeResyncMeta: f.destMeta, dest: dest},
		},
		&fakeE2ESpecerFactory{src: srcSpec, dest: destSpec},
		thrift,
	)

	j := f.newJob(DBSync, "", "", nil)
	j.progress.TableMapping = map[int64]int64{1001: 2001, 1002: 2002}
	j.progress.TableNameMapping = map[int64]string{1001: "t", 1002: "u"}
	j.progress.Persist()

	if err := j.NewPartialSnapshot(1001, "t", []string{"p1"}, false, false); err != nil {
		t.Fatalf("NewPartialSnapshot: %v", err)
	}
	for step := 0; step < 5 && j.progress.SyncState == DBPartialSync; step++ {
		if err := j.partialSync(); err != nil {
			t.Fatalf("partialSync: %v", err)
		}
	}
	expectState(t, "after swap=false old FE table id mismatch", j.progress, DBFullSync, BeginCreateSnapshot)
}

// Claude P1: When a renamed table's new name collides with another syncer-managed table in
// TableMapping (1. REPLACE t WITH u swap=false on u's partial sync; 2. DROP v + RENAME t->v;
// 3. RENAME t->t_old + RENAME u->t), handlePartialSyncTableNotFound must fall back to DBFullSync
// instead of deadlocking in DBPartialSync with a Normal error.
func TestCcrResyncRenameCollidingWithManagedTableFallsBackToFullSync(t *testing.T) {
	cases := []struct {
		name           string
		initialDest    map[int64]string
		mapping        map[int64]int64
		nameMapping    map[int64]string
		partialSrcId   int64
		partialOldName string
		srcNewName     string
	}{
		{
			name:           "replace_no_swap_on_new_table_partial_sync",
			initialDest:    map[int64]string{9000: "t", 9002: "u"},
			mapping:        map[int64]int64{1001: 9000, 1002: 9002},
			nameMapping:    map[int64]string{1001: "t", 1002: "u"},
			partialSrcId:   1002,
			partialOldName: "u",
			srcNewName:     "t",
		},
		{
			name:           "drop_v_then_rename_t_to_v",
			initialDest:    map[int64]string{9001: "t", 9003: "v"},
			mapping:        map[int64]int64{1001: 9001, 1003: 9003},
			nameMapping:    map[int64]string{1001: "t", 1003: "v"},
			partialSrcId:   1001,
			partialOldName: "t",
			srcNewName:     "v",
		},
		{
			name:           "rename_t_to_t_old_then_rename_u_to_t",
			initialDest:    map[int64]string{9001: "t", 9002: "u"},
			mapping:        map[int64]int64{1001: 9001, 1002: 9002},
			nameMapping:    map[int64]string{1001: "t", 1002: "u"},
			partialSrcId:   1002,
			partialOldName: "u",
			srcNewName:     "t",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dest := newFakeDestCluster(tc.initialDest)
			f := newResyncFixture(t)
			f.srcMeta.tableNames[tc.partialSrcId] = tc.srcNewName
			srcSpec := &fakeE2ESpecer{
				isSrc: true,
				onCreatePart: func(string, string, []string) error {
					return base.ErrBackupTableNotFound
				},
			}
			destSpec := &fakeE2ESpecer{dest: dest}
			fe := &fakeE2EFeRpc{fakeReviewFeRpc: &fakeReviewFeRpc{fakeResyncFeRpc: f.fe, nextTxnId: 500}, dest: dest}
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
			j.progress.TableMapping = tc.mapping
			j.progress.TableNameMapping = tc.nameMapping
			j.progress.Persist()

			if err := j.NewPartialSnapshot(tc.partialSrcId, tc.partialOldName, []string{"p1"}, false, false); err != nil {
				t.Fatalf("NewPartialSnapshot: %v", err)
			}
			if err := j.partialSync(); err != nil {
				t.Fatalf("partialSync deadlocked with error: %v", err)
			}
			expectState(t, "after managed-table rename collision", j.progress, DBFullSync, BeginCreateSnapshot)
			stored, _ := f.stored()
			expectState(t, "persisted after managed-table rename collision", stored, DBFullSync, BeginCreateSnapshot)
		})
	}
}

// Claude P2-1: Case-insensitive target (lower_case_table_names=1) stores lowercase table names
// while binlogs carry uppercase names; DROP_TABLE and REPLACE_TABLE must succeed without stalling.
func TestCcrResyncCaseInsensitiveTargetTableNames(t *testing.T) {
	dest := newFakeDestCluster(map[int64]string{
		2001: "tbl_a",
		2002: "tbl_b",
	})
	f := newResyncFixture(t)
	fe := &fakeE2EFeRpc{fakeReviewFeRpc: &fakeReviewFeRpc{fakeResyncFeRpc: f.fe, nextTxnId: 500}, dest: dest}
	f.factory = NewFactory(
		&fakeE2ERpcFactory{fe: fe},
		&fakeE2EMetaFactory{
			src:  &fakeE2EMeta{fakeResyncMeta: f.srcMeta},
			dest: &fakeE2EMeta{fakeResyncMeta: f.destMeta, dest: dest},
		},
		&fakeE2ESpecerFactory{src: &fakeE2ESpecer{isSrc: true}, dest: &fakeE2ESpecer{dest: dest}},
		&fakeReviewThriftMetaFactory{env: f.env},
	)

	j := f.newJob(DBSync, "", "", nil)
	j.progress.TableMapping = map[int64]int64{1001: 2001, 1002: 2002}
	j.progress.TableNameMapping = map[int64]string{1001: "TBL_A", 1002: "TBL_B"}
	j.progress.CommitSeq = 101
	j.progress.Persist()

	// REPLACE with uppercase binlog names against lowercase target tables.
	if err := j.handleReplaceTable(makeReplaceTableBinlog(t, 101, 1001, "TBL_A", 1002, "TBL_B", false)); err != nil {
		t.Fatalf("handleReplaceTable (case-insensitive): %v", err)
	}
	gotTables := dest.snapshotTables()
	if len(gotTables) != 1 || gotTables[2002] != "tbl_a" {
		t.Fatalf("after case-insensitive replace: dest tables = %v, want {2002: tbl_a}", gotTables)
	}

	// DROP with uppercase binlog name against lowercase target table.
	j.progress.CommitSeq = 102
	if err := j.handleDropTable(makeDropTableBinlog(t, 102, 1002, "TBL_A")); err != nil {
		t.Fatalf("handleDropTable (case-insensitive): %v", err)
	}
	if len(dest.snapshotTables()) != 0 {
		t.Fatalf("after case-insensitive drop: dest tables = %v, want empty", dest.snapshotTables())
	}
}

// Round 4 P1: REPLACE_TABLE(102) rejected due to independent table v:9001 must NOT turn into
// DBFullSync on automatic retry or restart recovery (which would otherwise overwrite v:9001 via
// ForceReplace). Covers all 8 combinations: classic/pipeline x with/without dropSeq x direct
// auto-retry / restart recovery, and verifies clean completion once v:9001 is removed.
func TestCcrResyncReplaceConflictRetryAndRestartProtectsIndependentTable(t *testing.T) {
	oldIdempotent := featureIdempotentDDL
	oldPipeline := featurePipelineCommit
	t.Cleanup(func() {
		featureIdempotentDDL = oldIdempotent
		featurePipelineCommit = oldPipeline
	})
	featureIdempotentDDL = true

	for _, pipeline := range []bool{false, true} {
		for _, withDropSeq := range []bool{true, false} {
			for _, withRestart := range []bool{false, true} {
				name := fmt.Sprintf("pipeline=%t/dropSeq=%t/restart=%t", pipeline, withDropSeq, withRestart)
				t.Run(name, func(t *testing.T) {
					featurePipelineCommit = pipeline

					dest := newFakeDestCluster(map[int64]string{
						2001: "t",
						2002: "u",
						9001: "v",
					})
					f := newResyncFixture(t)
					srcSpec := &fakeE2ESpecer{
						isSrc: true,
						onCreatePart: func(string, string, []string) error {
							return base.ErrBackupTableNotFound
						},
					}
					destSpec := &fakeE2ESpecer{dest: dest}

					binlog101 := makeRenameTableBinlog(t, 101, 1001, "t", "v")
					binlog102 := makeReplaceTableBinlog(t, 102, 1001, "v", 1002, "u", false)
					allBinlogs := []*festruct.TBinlog{binlog101, binlog102}

					fe := &fakeE2EFeRpc{
						fakeReviewFeRpc: &fakeReviewFeRpc{fakeResyncFeRpc: f.fe, nextTxnId: 500},
						dest:            dest,
						onGetBinlog: func(commitSeq int64) (*festruct.TGetBinlogResult_, error) {
							var out []*festruct.TBinlog
							for _, b := range allBinlogs {
								if b.GetCommitSeq() > commitSeq {
									out = append(out, b)
								}
							}
							resp := festruct.NewTGetBinlogResult_()
							if len(out) == 0 {
								resp.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_BINLOG_TOO_NEW_COMMIT_SEQ}
								return resp, nil
							}
							resp.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}
							resp.Binlogs = out
							return resp, nil
						},
					}
					var droppedMap map[int64]int64
					if withDropSeq {
						droppedMap = map[int64]int64{1001: 102}
					}
					thrift := &fakeReviewThriftMetaFactory{
						env:             f.env,
						droppedTables:   map[int64]struct{}{1001: {}},
						droppedTableMap: droppedMap,
					}
					f.factory = NewFactory(
						&fakeE2ERpcFactory{fe: fe},
						&fakeE2EMetaFactory{
							src:  &fakeE2EMeta{fakeResyncMeta: f.srcMeta},
							dest: &fakeE2EMeta{fakeResyncMeta: f.destMeta, dest: dest},
						},
						&fakeE2ESpecerFactory{src: srcSpec, dest: destSpec},
						thrift,
					)

					j := f.newJob(DBSync, "", "", nil)
					j.progress.TableMapping = map[int64]int64{1001: 2001, 1002: 2002}
					j.progress.TableNameMapping = map[int64]string{1001: "t", 1002: "u"}
					j.progress.Persist()

					if err := j.NewPartialSnapshot(1001, "t", []string{"p1"}, false, false); err != nil {
						t.Fatalf("NewPartialSnapshot: %v", err)
					}
					if err := j.sync(); err != nil {
						t.Fatalf("partialSync via sync: %v", err)
					}
					expectState(t, "after dropped partialSync", j.progress, DBTablesIncrementalSync, Done)

					// Tick 1: processes 101 (filtered) and fails on 102 due to independent v:9001.
					if err := j.sync(); err == nil {
						t.Fatalf("expected first Job.sync() to reject REPLACE(102) on independent table v:9001")
					}
					if j.progress.ReplaceTableConflict == nil || j.progress.ReplaceTableConflict.CommitSeq != 102 {
						t.Fatalf("expected persisted ReplaceTableConflict for 102, got %+v", j.progress.ReplaceTableConflict)
					}

					// Repeated automatic retries / restarts must keep rejecting 102 without entering DBFullSync.
					for round := 0; round < 3; round++ {
						if withRestart {
							j = f.restart(j)
						}
						// Rollback tick: recovers !IsDone() -> UnknownCommitSeq = 102.
						if err := j.sync(); err != nil {
							t.Fatalf("round %d rollback tick failed unexpectedly: %v", round, err)
						}
						if j.progress.UnknownCommitSeq != 102 {
							t.Fatalf("round %d UnknownCommitSeq = %d, want 102", round, j.progress.UnknownCommitSeq)
						}
						if withRestart && round == 1 {
							// Also exercise restart right after Rollback() while UnknownCommitSeq==102.
							j = f.restart(j)
						}
						// Replay tick: must hit IsReplaceTableBinlogCommitted and refuse again (no DBFullSync).
						if err := j.sync(); err == nil {
							t.Fatalf("round %d expected replay of 102 to keep refusing conflict on v:9001", round)
						}
						if j.progress.SyncState == DBFullSync {
							t.Fatalf("round %d unexpectedly entered DBFullSync on REPLACE conflict retry", round)
						}
						if fe.restoreCalls != 0 {
							t.Fatalf("round %d RestoreSnapshot called %d times, want 0", round, fe.restoreCalls)
						}
						gotTables := dest.snapshotTables()
						if len(gotTables) != 3 || gotTables[2001] != "t" || gotTables[2002] != "u" || gotTables[9001] != "v" {
							t.Fatalf("round %d dest tables modified unexpectedly: %v", round, gotTables)
						}
						stored, _ := f.stored()
						if stored.SyncState == DBFullSync {
							t.Fatalf("round %d persisted state unexpectedly entered DBFullSync", round)
						}
						if stored.ReplaceTableConflict == nil || stored.ReplaceTableConflict.CommitSeq != 102 {
							t.Fatalf("round %d persisted ReplaceTableConflict lost: %+v", round, stored.ReplaceTableConflict)
						}
					}

					// Operator resolves the conflict by dropping independent table v:9001; job must now complete 102.
					dest.dropByName("v")
					if withRestart {
						j = f.restart(j)
					}
					// Rollback tick + replay tick (plus one extra tick for pipeline if needed).
					for step := 0; step < 4 && j.progress.PrevCommitSeq < 102; step++ {
						if err := j.sync(); err != nil {
							t.Fatalf("recovery step %d failed after conflict resolved: %v", step, err)
						}
					}
					if j.progress.PrevCommitSeq != 102 {
						t.Fatalf("PrevCommitSeq = %d, want 102 after conflict resolved", j.progress.PrevCommitSeq)
					}
					if j.progress.ReplaceTableConflict != nil {
						t.Fatalf("ReplaceTableConflict not cleared after success: %+v", j.progress.ReplaceTableConflict)
					}
					if j.progress.SyncState != DBIncrementalSync {
						t.Fatalf("SyncState = %s, want %s", j.progress.SyncState, DBIncrementalSync)
					}
					gotTables := dest.snapshotTables()
					if len(gotTables) != 1 || gotTables[2002] != "v" {
						t.Fatalf("final dest tables = %v, want only {2002: v}", gotTables)
					}
					if _, ok := j.progress.TableMapping[1001]; ok {
						t.Fatalf("TableMapping still contains replaced origin table 1001: %v", j.progress.TableMapping)
					}
					if j.progress.TableMapping[1002] != 2002 || j.progress.TableNameMapping[1002] != "v" {
						t.Fatalf("unexpected mappings for 1002: mapping=%v name=%v", j.progress.TableMapping, j.progress.TableNameMapping)
					}
				})
			}
		}
	}
}

// Round 4 P2-1: When cross-table REPLACE swap=false causes partial sync to fall back to DBFullSync
// (both via handlePartialSyncTableNotFound managed-table collision and via GetSnapshotInfo
// backupObject.Id != tableId), CleanTables=false leaves obsolete managed table 2002:u on target.
// fullSync PersistRestoreInfo must clean up obsolete managed tables while keeping independent
// tables untouched, including across a restart between fallback and full restore completion.
func TestCcrResyncManagedTableFallbackFullSyncCleansObsoleteDestTables(t *testing.T) {
	oldClean := featureCleanTableAndPartitions
	t.Cleanup(func() { featureCleanTableAndPartitions = oldClean })
	featureCleanTableAndPartitions = false

	cases := []struct {
		name               string
		partialSrcId       int64
		partialOldName     string
		backupTableMissing bool // true: handlePartialSyncTableNotFound; false: GetSnapshotInfo id mismatch
		withRestart        bool
	}{
		{
			name:               "not_found_managed_collision_direct",
			partialSrcId:       1002,
			partialOldName:     "u",
			backupTableMissing: true,
			withRestart:        false,
		},
		{
			name:               "not_found_managed_collision_restart",
			partialSrcId:       1002,
			partialOldName:     "u",
			backupTableMissing: true,
			withRestart:        true,
		},
		{
			name:               "snapshot_id_mismatch_restart",
			partialSrcId:       1001,
			partialOldName:     "t",
			backupTableMissing: false,
			withRestart:        true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dest := newFakeDestCluster(map[int64]string{
				2001: "t",
				2002: "u",
				9001: "indep",
			})
			f := newResyncFixture(t)
			// Source after REPLACE t(1001) WITH u(1002) swap=false: only 1002:t remains.
			f.srcMeta.tableNames[1002] = "t"

			srcSpec := &fakeE2ESpecer{
				isSrc: true,
				onCreatePart: func(string, string, []string) error {
					if tc.backupTableMissing {
						return base.ErrBackupTableNotFound
					}
					return nil
				},
				onGetAllTables: func() ([]string, error) {
					return []string{"t"}, nil
				},
			}
			destSpec := &fakeE2ESpecer{dest: dest}
			fe := &fakeE2EFeRpc{
				fakeReviewFeRpc: &fakeReviewFeRpc{fakeResyncFeRpc: f.fe, nextTxnId: 500},
				dest:            dest,
				onGetSnapshot: func(string) (*festruct.TGetSnapshotResult_, error) {
					return makeSnapshotResp(t, 103, "t", 1002, map[string]int64{"p1": 4002}), nil
				},
				onRestore: func(req *rpc.RestoreSnapshotRequest) (*festruct.TRestoreSnapshotResult_, error) {
					if req.CleanTables {
						t.Fatalf("expected CleanTables=false in test")
					}
					// Simulate Doris FE RestoreJob with AtomicRestore/ForceReplace and CleanTables=false:
					// replaces existing same-name table "t" (2001 -> 10001), leaving 2002:u and 9001:indep untouched.
					dest.mu.Lock()
					delete(dest.tables, 2001)
					dest.tables[10001] = "t"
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
			j.progress.TableMapping = map[int64]int64{1001: 2001, 1002: 2002}
			j.progress.TableNameMapping = map[int64]string{1001: "t", 1002: "u"}
			j.progress.Persist()

			if err := j.NewPartialSnapshot(tc.partialSrcId, tc.partialOldName, []string{"p1"}, false, false); err != nil {
				t.Fatalf("NewPartialSnapshot: %v", err)
			}
			// Drive partialSync until fallback to DBFullSync.
			for step := 0; step < 6 && j.progress.SyncState == DBPartialSync; step++ {
				if err := j.sync(); err != nil {
					t.Fatalf("partialSync step %d: %v", step, err)
				}
			}
			expectState(t, "after fallback to DBFullSync", j.progress, DBFullSync, BeginCreateSnapshot)
			if len(j.progress.PendingDropDestTables) == 0 {
				t.Fatalf("expected PendingDropDestTables persisted before DBFullSync")
			}

			if tc.withRestart {
				j = f.restart(j)
				if len(j.progress.PendingDropDestTables) == 0 {
					t.Fatalf("PendingDropDestTables lost across restart")
				}
			}

			// Drive DBFullSync to completion.
			for step := 0; step < 10 && j.progress.SyncState == DBFullSync; step++ {
				if err := j.sync(); err != nil {
					t.Fatalf("fullSync step %d: %v", step, err)
				}
			}
			expectState(t, "after DBFullSync finished", j.progress, DBTablesIncrementalSync, Done)
			if j.progress.CommitSeq != 103 {
				t.Fatalf("CommitSeq = %d, want 103", j.progress.CommitSeq)
			}

			gotTables := dest.snapshotTables()
			if len(gotTables) != 2 || gotTables[10001] != "t" || gotTables[9001] != "indep" {
				t.Fatalf("final dest tables = %v, want {10001: t, 9001: indep} (obsolete 2002:u dropped, indep preserved)", gotTables)
			}

			stored, _ := f.stored()
			if len(stored.TableMapping) != 1 || stored.TableMapping[1002] != 10001 {
				t.Fatalf("persisted TableMapping = %v, want {1002: 10001}", stored.TableMapping)
			}
			if len(stored.PendingDropDestTables) != 0 {
				t.Fatalf("persisted PendingDropDestTables = %+v, want empty", stored.PendingDropDestTables)
			}
		})
	}
}

// Claude P2: When swap=true REPLACE_TABLE is rejected because independent v:9001 occupies
// OriginTableName, retries/restarts must stay blocked while v:9001 exists; once v:9001 is
// removed, clearing ReplaceTableConflict on retry avoids an infinite mismatch loop and lets the
// job recover cleanly via DBFullSync.
func TestCcrResyncReplaceSwapConflictResolvedDoesNotDeadlock(t *testing.T) {
	oldIdempotent := featureIdempotentDDL
	oldPipeline := featurePipelineCommit
	t.Cleanup(func() {
		featureIdempotentDDL = oldIdempotent
		featurePipelineCommit = oldPipeline
	})
	featureIdempotentDDL = true
	featurePipelineCommit = false

	dest := newFakeDestCluster(map[int64]string{
		2001: "t",
		2002: "u",
		9001: "v",
	})
	f := newResyncFixture(t)
	srcSpec := &fakeE2ESpecer{
		isSrc: true,
		onCreatePart: func(string, string, []string) error {
			return base.ErrBackupTableNotFound
		},
	}
	destSpec := &fakeE2ESpecer{dest: dest}
	binlog101 := makeRenameTableBinlog(t, 101, 1001, "t", "v")
	binlog102 := makeReplaceTableBinlog(t, 102, 1001, "v", 1002, "u", true)
	allBinlogs := []*festruct.TBinlog{binlog101, binlog102}

	fe := &fakeE2EFeRpc{
		fakeReviewFeRpc: &fakeReviewFeRpc{fakeResyncFeRpc: f.fe, nextTxnId: 500},
		dest:            dest,
		onGetBinlog: func(commitSeq int64) (*festruct.TGetBinlogResult_, error) {
			var out []*festruct.TBinlog
			for _, b := range allBinlogs {
				if b.GetCommitSeq() > commitSeq {
					out = append(out, b)
				}
			}
			resp := festruct.NewTGetBinlogResult_()
			if len(out) == 0 {
				resp.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_BINLOG_TOO_NEW_COMMIT_SEQ}
				return resp, nil
			}
			resp.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}
			resp.Binlogs = out
			return resp, nil
		},
	}
	thrift := &fakeReviewThriftMetaFactory{
		env:           f.env,
		droppedTables: map[int64]struct{}{1001: {}},
		// Old FE without dropSeq (MaxInt64 sentinel) or dropSeq=102: 101 is filtered and 102
		// reaches PrepareDestReplaceTables with swap=true.
		droppedTableMap: nil,
	}
	f.factory = NewFactory(
		&fakeE2ERpcFactory{fe: fe},
		&fakeE2EMetaFactory{
			src:  &fakeE2EMeta{fakeResyncMeta: f.srcMeta},
			dest: &fakeE2EMeta{fakeResyncMeta: f.destMeta, dest: dest},
		},
		&fakeE2ESpecerFactory{src: srcSpec, dest: destSpec},
		thrift,
	)

	j := f.newJob(DBSync, "", "", nil)
	j.progress.TableMapping = map[int64]int64{1001: 2001, 1002: 2002}
	j.progress.TableNameMapping = map[int64]string{1001: "t", 1002: "u"}
	j.progress.Persist()

	if err := j.NewPartialSnapshot(1001, "t", []string{"p1"}, false, false); err != nil {
		t.Fatalf("NewPartialSnapshot: %v", err)
	}
	if err := j.sync(); err != nil {
		t.Fatalf("partialSync: %v", err)
	}

	// Attempt 1: 101 skipped, 102 (swap=true) blocked on independent v:9001.
	if err := j.sync(); err == nil {
		t.Fatalf("expected swap=true REPLACE(102) to be blocked by independent v:9001")
	}
	// Retry after restart while v:9001 still exists: must stay blocked (no DBFullSync).
	j = f.restart(j)
	if err := j.sync(); err != nil {
		t.Fatalf("rollback tick: %v", err)
	}
	if err := j.sync(); err == nil {
		t.Fatalf("expected retry to remain blocked while v:9001 exists")
	}
	if j.progress.SyncState == DBFullSync {
		t.Fatalf("unexpectedly entered DBFullSync while v:9001 still exists")
	}
	if got := dest.snapshotTables(); got[9001] != "v" {
		t.Fatalf("independent v:9001 modified: %v", got)
	}

	// Operator removes v:9001 -> must NOT deadlock forever; clears conflict and recovers via DBFullSync.
	dest.dropByName("v")
	for step := 0; step < 6 && j.progress.SyncState != DBFullSync; step++ {
		_ = j.sync()
	}
	expectState(t, "after swap=true conflict resolved", j.progress, DBFullSync, BeginCreateSnapshot)
	if j.progress.ReplaceTableConflict != nil {
		t.Fatalf("ReplaceTableConflict not cleared: %+v", j.progress.ReplaceTableConflict)
	}
}
