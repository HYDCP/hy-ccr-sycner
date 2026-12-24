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
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"strings"
	"testing"

	"github.com/selectdb/ccr_syncer/pkg/ccr/base"
	"github.com/selectdb/ccr_syncer/pkg/ccr/record"
	"github.com/selectdb/ccr_syncer/pkg/rpc"
	festruct "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/frontendservice"
	tstatus "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/status"
	"github.com/selectdb/ccr_syncer/pkg/xerror"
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
	dest.caseInsensitive = true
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
// removed, clearing ReplaceTableConflict on retry avoids an infinite mismatch loop, records
// PendingDropDestTables before falling back to DBFullSync, and cleans up obsolete managed tables
// once DBFullSync finishes (with CleanTables=false) while keeping unrelated independent tables.
func TestCcrResyncReplaceSwapConflictResolvedDoesNotDeadlock(t *testing.T) {
	oldIdempotent := featureIdempotentDDL
	oldPipeline := featurePipelineCommit
	oldClean := featureCleanTableAndPartitions
	t.Cleanup(func() {
		featureIdempotentDDL = oldIdempotent
		featurePipelineCommit = oldPipeline
		featureCleanTableAndPartitions = oldClean
	})
	featureIdempotentDDL = true
	featurePipelineCommit = false
	featureCleanTableAndPartitions = false

	dest := newFakeDestCluster(map[int64]string{
		2001: "t",
		2002: "u",
		9001: "v",
		9009: "indep",
	})
	f := newResyncFixture(t)
	// Source after 101: RENAME t->v, 102: REPLACE v(1001) WITH u(1002) swap=true, 103: DROP u(1001):
	// only table 1002 ("v") remains on source.
	f.srcMeta.tableNames[1002] = "v"
	srcSpec := &fakeE2ESpecer{
		isSrc: true,
		onCreatePart: func(string, string, []string) error {
			return base.ErrBackupTableNotFound
		},
		onGetAllTables: func() ([]string, error) {
			return []string{"v"}, nil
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
		onGetSnapshot: func(string) (*festruct.TGetSnapshotResult_, error) {
			return makeSnapshotResp(t, 103, "v", 1002, map[string]int64{"p1": 4002}), nil
		},
		onRestore: func(req *rpc.RestoreSnapshotRequest) (*festruct.TRestoreSnapshotResult_, error) {
			if req.CleanTables {
				t.Fatalf("expected CleanTables=false")
			}
			// Simulate full restore creating v:10002 while leaving obsolete 2001:t, 2002:u and 9009:indep.
			dest.mu.Lock()
			dest.tables[10002] = "v"
			dest.mu.Unlock()
			resp := festruct.NewTRestoreSnapshotResult_()
			resp.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}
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

	// Operator removes v:9001 -> must NOT deadlock forever; clears conflict, records
	// PendingDropDestTables, and recovers via DBFullSync.
	dest.dropByName("v")
	for step := 0; step < 6 && j.progress.SyncState != DBFullSync; step++ {
		_ = j.sync()
	}
	expectState(t, "after swap=true conflict resolved", j.progress, DBFullSync, BeginCreateSnapshot)
	if j.progress.ReplaceTableConflict != nil {
		t.Fatalf("ReplaceTableConflict not cleared: %+v", j.progress.ReplaceTableConflict)
	}
	if len(j.progress.PendingDropDestTables) < 2 {
		t.Fatalf("expected PendingDropDestTables for 2001:t and 2002:u before DBFullSync, got %+v", j.progress.PendingDropDestTables)
	}

	// Drive DBFullSync to completion (with restart) and verify obsolete 2001:t & 2002:u are dropped.
	j = f.restart(j)
	for step := 0; step < 10 && j.progress.SyncState == DBFullSync; step++ {
		if err := j.sync(); err != nil {
			t.Fatalf("fullSync step %d: %v", step, err)
		}
	}
	expectState(t, "after DBFullSync completed", j.progress, DBTablesIncrementalSync, Done)
	gotTables := dest.snapshotTables()
	if len(gotTables) != 2 || gotTables[10002] != "v" || gotTables[9009] != "indep" {
		t.Fatalf("final dest tables = %v, want {10002: v, 9009: indep} (obsolete 2001:t and 2002:u cleaned)", gotTables)
	}
	if len(j.progress.PendingDropDestTables) != 0 {
		t.Fatalf("PendingDropDestTables not cleared: %+v", j.progress.PendingDropDestTables)
	}
}

// Round 5 P1-1: New FE (with dropSeq=103) executes 101: RENAME t->v, 102: REPLACE v WITH u
// (swap=true), 103: DROP u after t(1001) enters partial sync (and symmetric branch for u(1002)).
//  1. When independent table occupies target name (v:9001 or w:9002), must persist
//     ReplaceTableConflict and refuse across retries/restarts without destroying the independent
//     table or entering DBFullSync.
//  2. Once independent table is removed, partial sync restores via alias with renamed=true and
//     oldDestTableId preserved, blocks if another independent table appears before PersistRestoreInfo,
//     and once clear drops the old managed table (u:2002 or t:2001) leaving zero orphan tables.
func TestCcrResyncSwapPartialSyncProtectsIndependentAndCleansOldTable(t *testing.T) {
	oldIdempotent := featureIdempotentDDL
	oldPipeline := featurePipelineCommit
	t.Cleanup(func() {
		featureIdempotentDDL = oldIdempotent
		featurePipelineCommit = oldPipeline
	})
	featureIdempotentDDL = true
	featurePipelineCommit = false

	cases := []struct {
		name               string
		originSynced       bool // true: originTableSynced && SwapTable; false: newTableSynced && SwapTable
		partialSrcId       int64
		partialOldName     string
		targetSrcId        int64
		targetOldDestId    int64
		targetOldDestName  string
		droppedOldDestId   int64
		droppedOldDestName string
		renamedTargetName  string
		conflictDestId     int64
		binlog101          *festruct.TBinlog
		binlog102          *festruct.TBinlog
		binlog103          *festruct.TBinlog
	}{
		{
			name:               "origin_synced_swap_true",
			originSynced:       true,
			partialSrcId:       1001,
			partialOldName:     "t",
			targetSrcId:        1002,
			targetOldDestId:    2002,
			targetOldDestName:  "u",
			droppedOldDestId:   2001,
			droppedOldDestName: "t",
			renamedTargetName:  "v",
			conflictDestId:     9001,
			binlog101:          makeRenameTableBinlog(t, 101, 1001, "t", "v"),
			binlog102:          makeReplaceTableBinlog(t, 102, 1001, "v", 1002, "u", true),
			binlog103:          makeDropTableBinlog(t, 103, 1001, "u"),
		},
		{
			name:               "new_synced_swap_true",
			originSynced:       false,
			partialSrcId:       1002,
			partialOldName:     "u",
			targetSrcId:        1001,
			targetOldDestId:    2001,
			targetOldDestName:  "t",
			droppedOldDestId:   2002,
			droppedOldDestName: "u",
			renamedTargetName:  "w",
			conflictDestId:     9002,
			binlog101:          makeRenameTableBinlog(t, 101, 1002, "u", "w"),
			binlog102:          makeReplaceTableBinlog(t, 102, 1001, "t", 1002, "w", true),
			binlog103:          makeDropTableBinlog(t, 103, 1002, "t"),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dest := newFakeDestCluster(map[int64]string{
				2001:              "t",
				2002:              "u",
				tc.conflictDestId: tc.renamedTargetName,
			})
			dest.nextTableId = 3001
			f := newResyncFixture(t)
			allBinlogs := []*festruct.TBinlog{tc.binlog101, tc.binlog102, tc.binlog103}

			firstPartial := true
			srcSpec := &fakeE2ESpecer{
				isSrc: true,
				onCreatePart: func(snapshotName, table string, partitions []string) error {
					if firstPartial {
						firstPartial = false
						return base.ErrBackupTableNotFound
					}
					return nil
				},
			}
			destSpec := &fakeE2ESpecer{dest: dest}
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
				onGetSnapshot: func(string) (*festruct.TGetSnapshotResult_, error) {
					return makeSnapshotResp(t, 102, tc.renamedTargetName, tc.targetSrcId, map[string]int64{"p1": 4002}), nil
				},
				onRestore: func(req *rpc.RestoreSnapshotRequest) (*festruct.TRestoreSnapshotResult_, error) {
					if len(req.TableRefs) != 1 || req.TableRefs[0].AliasName == nil {
						t.Fatalf("expected alias TableRef for renamed swap partial sync, got %+v", req.TableRefs)
					}
					dest.createTable(*req.TableRefs[0].AliasName)
					// Simulate a new independent table created concurrently during backup/restore,
					// right before PersistRestoreInfo swaps the alias into place.
					dest.mu.Lock()
					dest.tables[9099] = tc.renamedTargetName
					dest.mu.Unlock()
					resp := festruct.NewTRestoreSnapshotResult_()
					resp.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}
					return resp, nil
				},
			}
			thrift := &fakeReviewThriftMetaFactory{
				env:             f.env,
				droppedTables:   map[int64]struct{}{tc.partialSrcId: {}},
				droppedTableMap: map[int64]int64{tc.partialSrcId: 103},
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

			// 100: initial partial sync on dropped table sets TableCommitSeqMap[partialSrcId] = 102.
			if err := j.NewPartialSnapshot(tc.partialSrcId, tc.partialOldName, []string{"p1"}, false, false); err != nil {
				t.Fatalf("NewPartialSnapshot: %v", err)
			}
			if err := j.sync(); err != nil {
				t.Fatalf("partialSync: %v", err)
			}
			expectState(t, "after dropped partialSync", j.progress, DBTablesIncrementalSync, Done)

			// 101 skipped, 102 hits swap partial sync branch and MUST refuse independent table.
			if err := j.sync(); err == nil {
				t.Fatalf("expected 102 to refuse overwriting independent table %s:%d", tc.renamedTargetName, tc.conflictDestId)
			}
			if j.progress.ReplaceTableConflict == nil || j.progress.ReplaceTableConflict.CommitSeq != 102 {
				t.Fatalf("expected persisted ReplaceTableConflict for 102, got %+v", j.progress.ReplaceTableConflict)
			}
			if j.progress.SyncState == DBPartialSync || j.progress.SyncState == DBFullSync {
				t.Fatalf("unexpected state transition on conflict: %s", j.progress.SyncState)
			}

			// Retry + restart while independent table still exists must stay blocked (never DBFullSync).
			for round := 0; round < 2; round++ {
				j = f.restart(j)
				if err := j.sync(); err != nil {
					t.Fatalf("round %d rollback tick: %v", round, err)
				}
				if err := j.sync(); err == nil {
					t.Fatalf("round %d expected replay to keep refusing independent table", round)
				}
				if j.progress.SyncState == DBFullSync || j.progress.SyncState == DBPartialSync {
					t.Fatalf("round %d unexpectedly left incremental sync: %s", round, j.progress.SyncState)
				}
				if got := dest.snapshotTables(); got[tc.conflictDestId] != tc.renamedTargetName {
					t.Fatalf("round %d independent table modified: %v", round, got)
				}
			}

			// Operator removes independent table -> 102 starts renamed partial sync with old dest table metadata.
			dest.dropByName(tc.renamedTargetName)
			j = f.restart(j)
			if err := j.sync(); err != nil {
				t.Fatalf("rollback tick after conflict resolved: %v", err)
			}
			if err := j.sync(); err != nil {
				t.Fatalf("replay tick after conflict resolved: %v", err)
			}
			expectState(t, "after conflict resolved", j.progress, DBPartialSync, BeginCreateSnapshot)
			if !j.progress.PartialSyncData.Renamed ||
				j.progress.PartialSyncData.OldDestTableId != tc.targetOldDestId ||
				j.progress.PartialSyncData.OldDestTableName != tc.targetOldDestName {
				t.Fatalf("expected Renamed=true and OldDestTable=%d:%s, got %+v",
					tc.targetOldDestId, tc.targetOldDestName, j.progress.PartialSyncData)
			}

			// Advance partialSync until PersistRestoreInfo rejects the concurrent independent table 9099.
			var persistErr error
			for step := 0; step < 8 && persistErr == nil; step++ {
				persistErr = j.sync()
			}
			if persistErr == nil {
				t.Fatalf("expected PersistRestoreInfo to refuse newly created independent table %s:9099", tc.renamedTargetName)
			}
			expectState(t, "at PersistRestoreInfo conflict", j.progress, DBPartialSync, PersistRestoreInfo)
			if got := dest.snapshotTables(); got[9099] != tc.renamedTargetName || got[tc.targetOldDestId] != tc.targetOldDestName {
				t.Fatalf("tables modified on PersistRestoreInfo conflict: %v", got)
			}

			// Remove 9099 -> PersistRestoreInfo completes and drops old managed table (targetOldDestId).
			dest.dropByName(tc.renamedTargetName)
			if err := j.sync(); err != nil {
				t.Fatalf("PersistRestoreInfo after clearing 9099: %v", err)
			}
			expectState(t, "after swap partialSync done", j.progress, DBTablesIncrementalSync, Done)
			newMappedId := j.progress.TableMapping[tc.targetSrcId]
			if newMappedId <= 0 || newMappedId == tc.targetOldDestId {
				t.Fatalf("unexpected new dest id for %d: %d", tc.targetSrcId, newMappedId)
			}
			gotAfterPartial := dest.snapshotTables()
			if _, stillExists := gotAfterPartial[tc.targetOldDestId]; stillExists {
				t.Fatalf("old managed table %d:%s leaked after swap partial sync: %v",
					tc.targetOldDestId, tc.targetOldDestName, gotAfterPartial)
			}
			if gotAfterPartial[newMappedId] != tc.renamedTargetName {
				t.Fatalf("expected restored table %d:%s, got %v", newMappedId, tc.renamedTargetName, gotAfterPartial)
			}

			// Next tick executes 103: DROP -> drops droppedOldDestId and finishes DBIncrementalSync.
			if err := j.sync(); err != nil {
				t.Fatalf("tick for 103 DROP: %v", err)
			}
			if j.progress.SyncState != DBIncrementalSync || j.progress.PrevCommitSeq != 103 {
				t.Fatalf("expected DBIncrementalSync at 103, got %s at %d", j.progress.SyncState, j.progress.PrevCommitSeq)
			}
			finalTables := dest.snapshotTables()
			if len(finalTables) != 1 || finalTables[newMappedId] != tc.renamedTargetName {
				t.Fatalf("final dest tables = %v, want only {%d: %s}", finalTables, newMappedId, tc.renamedTargetName)
			}
		})
	}
}

// Round 5 P1-1 (managed-table collision): When originTableSynced && SwapTable targets a name
// currently occupied by another managed table (e.g. t:2001, no rename before swap), it must
// record PendingDropDestTables and fall back to DBFullSync instead of deadlocking or leaking u:2002.
func TestCcrResyncSwapPartialSyncManagedCollisionFallsBackAndCleans(t *testing.T) {
	oldClean := featureCleanTableAndPartitions
	t.Cleanup(func() { featureCleanTableAndPartitions = oldClean })
	featureCleanTableAndPartitions = false

	dest := newFakeDestCluster(map[int64]string{
		2001: "t",
		2002: "u",
		9001: "indep",
	})
	f := newResyncFixture(t)
	// Source after 102: REPLACE t(1001) WITH u(1002) swap=true, 103: DROP u(1001): only 1002:"t" remains.
	f.srcMeta.tableNames[1002] = "t"
	srcSpec := &fakeE2ESpecer{
		isSrc: true,
		onCreatePart: func(string, string, []string) error {
			return base.ErrBackupTableNotFound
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
			dest.mu.Lock()
			delete(dest.tables, 2001)
			dest.tables[10002] = "t"
			dest.mu.Unlock()
			resp := festruct.NewTRestoreSnapshotResult_()
			resp.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}
			return resp, nil
		},
	}
	thrift := &fakeReviewThriftMetaFactory{
		env:             f.env,
		droppedTables:   map[int64]struct{}{1001: {}},
		droppedTableMap: map[int64]int64{1001: 103},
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

	j.progress.CommitSeq = 102
	if err := j.handleReplaceTable(makeReplaceTableBinlog(t, 102, 1001, "t", 1002, "u", true)); err != nil {
		t.Fatalf("handleReplaceTable managed collision: %v", err)
	}
	expectState(t, "after swap managed collision", j.progress, DBFullSync, BeginCreateSnapshot)
	if len(j.progress.PendingDropDestTables) < 2 {
		t.Fatalf("expected PendingDropDestTables for 2001 and 2002, got %+v", j.progress.PendingDropDestTables)
	}

	for step := 0; step < 10 && j.progress.SyncState == DBFullSync; step++ {
		if err := j.sync(); err != nil {
			t.Fatalf("fullSync step %d: %v", step, err)
		}
	}
	expectState(t, "after fullSync finished", j.progress, DBTablesIncrementalSync, Done)
	gotTables := dest.snapshotTables()
	if len(gotTables) != 2 || gotTables[10002] != "t" || gotTables[9001] != "indep" {
		t.Fatalf("final dest tables = %v, want {10002: t, 9001: indep}", gotTables)
	}
}

// Round 5 P1-2: If REPLACE_TABLE fails transiently or crashes after StartHandle(commitSeq) and
// BEFORE recordReplaceTableConflict persists, automatic Rollback + retry (and restart) enters
// IsReplaceTableBinlogCommitted with ReplaceTableConflict == nil. It must still detect unmanaged
// independent table v:9001 live, persist ReplaceTableConflict, and refuse DBFullSync.
func TestCcrResyncReplaceTransientFailureBeforeConflictPersistProtectsIndependentTable(t *testing.T) {
	oldIdempotent := featureIdempotentDDL
	oldPipeline := featurePipelineCommit
	t.Cleanup(func() {
		featureIdempotentDDL = oldIdempotent
		featurePipelineCommit = oldPipeline
	})
	featureIdempotentDDL = true
	featurePipelineCommit = false

	for _, swap := range []bool{false, true} {
		for _, withRestart := range []bool{false, true} {
			name := fmt.Sprintf("swap=%t/restart=%t", swap, withRestart)
			t.Run(name, func(t *testing.T) {
				dest := newFakeDestCluster(map[int64]string{
					2001: "t",
					2002: "u",
					9001: "v",
				})
				f := newResyncFixture(t)
				binlog102 := makeReplaceTableBinlog(t, 102, 1001, "v", 1002, "u", swap)
				fe := &fakeE2EFeRpc{
					fakeReviewFeRpc: &fakeReviewFeRpc{fakeResyncFeRpc: f.fe, nextTxnId: 500},
					dest:            dest,
					onGetBinlog: func(commitSeq int64) (*festruct.TGetBinlogResult_, error) {
						resp := festruct.NewTGetBinlogResult_()
						if commitSeq < 102 {
							resp.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}
							resp.Binlogs = []*festruct.TBinlog{binlog102}
							return resp, nil
						}
						resp.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_BINLOG_TOO_NEW_COMMIT_SEQ}
						return resp, nil
					},
				}
				destMeta := &fakeE2EMeta{fakeResyncMeta: f.destMeta, dest: dest}
				f.factory = NewFactory(
					&fakeE2ERpcFactory{fe: fe},
					&fakeE2EMetaFactory{
						src:  &fakeE2EMeta{fakeResyncMeta: f.srcMeta},
						dest: destMeta,
					},
					&fakeE2ESpecerFactory{src: &fakeE2ESpecer{isSrc: true}, dest: &fakeE2ESpecer{dest: dest}},
					&fakeReviewThriftMetaFactory{env: f.env},
				)

				j := f.newJob(DBSync, "", "", nil)
				j.progress.SyncState = DBTablesIncrementalSync
				j.progress.SubSyncState = Done
				j.progress.CommitSeq = 101
				j.progress.PrevCommitSeq = 101
				j.progress.TableMapping = map[int64]int64{1001: 2001, 1002: 2002}
				j.progress.TableNameMapping = map[int64]string{1001: "t", 1002: "u"}
				j.progress.TableCommitSeqMap = map[int64]int64{1001: 101}
				j.progress.Persist()

				// Inject transient GetTableNameById error on Attempt 1 so PrepareDestReplaceTables
				// fails BEFORE recordReplaceTableConflict can persist.
				destMeta.mu.Lock()
				destMeta.tableNameErr = xerror.Errorf(xerror.Normal, "transient fe error")
				destMeta.mu.Unlock()

				if err := j.sync(); err == nil {
					t.Fatalf("expected Attempt 1 to fail with transient error")
				}
				if j.progress.ReplaceTableConflict != nil {
					t.Fatalf("expected ReplaceTableConflict == nil after transient failure, got %+v", j.progress.ReplaceTableConflict)
				}

				// Clear transient error, rollback (optionally restart), and replay 102.
				destMeta.mu.Lock()
				destMeta.tableNameErr = nil
				destMeta.mu.Unlock()
				if withRestart {
					j = f.restart(j)
				}
				if err := j.sync(); err != nil {
					t.Fatalf("rollback tick: %v", err)
				}
				if j.progress.UnknownCommitSeq != 102 {
					t.Fatalf("UnknownCommitSeq = %d, want 102", j.progress.UnknownCommitSeq)
				}
				if withRestart {
					j = f.restart(j)
				}
				if err := j.sync(); err == nil {
					t.Fatalf("expected replay to detect unmanaged v:9001 live and refuse DBFullSync")
				}
				if j.progress.SyncState == DBFullSync || fe.restoreCalls != 0 {
					t.Fatalf("unexpectedly triggered DBFullSync (state=%s, restoreCalls=%d)", j.progress.SyncState, fe.restoreCalls)
				}
				if j.progress.ReplaceTableConflict == nil || j.progress.ReplaceTableConflict.CommitSeq != 102 {
					t.Fatalf("expected live check to persist ReplaceTableConflict for 102, got %+v", j.progress.ReplaceTableConflict)
				}
				if got := dest.snapshotTables(); len(got) != 3 || got[9001] != "v" {
					t.Fatalf("dest tables modified unexpectedly: %v", got)
				}
			})
		}
	}
}

// Round 5 P1-3: Case-sensitive target (lower_case_table_names=0, Doris default):
//  1. Skipped RENAME t->T + non-swap REPLACE T WITH u must NOT short-circuit via EqualFold;
//     it must rename t->T and replace T with u so target ends with uppercase T matching mapping.
//  2. If independent T:9001 exists, must refuse to overwrite T:9001 across retries.
//  3. Unrelated differently-cased V:9001 must NOT block v; and when both v:9002 and V:9001 exist,
//     dropping v:9002 resolves the conflict without being blocked by V:9001.
//  4. Case-insensitive target (lower_case_table_names=1) still detects V:9001 as conflicting with v.
func TestCcrResyncReplaceCaseSensitiveAndInsensitiveSemantics(t *testing.T) {
	oldIdempotent := featureIdempotentDDL
	oldPipeline := featurePipelineCommit
	t.Cleanup(func() {
		featureIdempotentDDL = oldIdempotent
		featurePipelineCommit = oldPipeline
	})
	featureIdempotentDDL = true
	featurePipelineCommit = false

	t.Run("case_sensitive_rename_t_to_T_replaces_T", func(t *testing.T) {
		dest := newFakeDestCluster(map[int64]string{
			2001: "t",
			2002: "u",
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
		j.progress.TableNameMapping = map[int64]string{1001: "t", 1002: "u"}
		j.progress.CommitSeq = 102
		j.progress.Persist()

		if err := j.handleReplaceTable(makeReplaceTableBinlog(t, 102, 1001, "T", 1002, "u", false)); err != nil {
			t.Fatalf("handleReplaceTable t->T: %v", err)
		}
		got := dest.snapshotTables()
		if len(got) != 1 || got[2002] != "T" {
			t.Fatalf("dest tables = %v, want {2002: T} (case-sensitive align required)", got)
		}
		if j.progress.TableNameMapping[1002] != "T" {
			t.Fatalf("TableNameMapping[1002] = %q, want T", j.progress.TableNameMapping[1002])
		}
	})

	t.Run("case_sensitive_rename_t_to_T_protects_independent_T", func(t *testing.T) {
		dest := newFakeDestCluster(map[int64]string{
			2001: "t",
			2002: "u",
			9001: "T",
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
		j.progress.TableNameMapping = map[int64]string{1001: "t", 1002: "u"}
		j.progress.CommitSeq = 102
		j.progress.Persist()

		binlog := makeReplaceTableBinlog(t, 102, 1001, "T", 1002, "u", false)
		if err := j.handleReplaceTable(binlog); err == nil {
			t.Fatalf("expected error protecting independent T:9001 on case-sensitive cluster")
		}
		if j.progress.ReplaceTableConflict == nil || j.progress.ReplaceTableConflict.TargetTableName != "T" {
			t.Fatalf("expected ReplaceTableConflict for T, got %+v", j.progress.ReplaceTableConflict)
		}
		if got := dest.snapshotTables(); got[2001] != "t" || got[2002] != "u" || got[9001] != "T" {
			t.Fatalf("dest tables modified unexpectedly: %v", got)
		}
	})

	t.Run("case_sensitive_unrelated_V_does_not_block_v_and_dropping_v_resolves", func(t *testing.T) {
		dest := newFakeDestCluster(map[int64]string{
			2001: "t",
			2002: "u",
			9001: "V",
			9002: "v",
		})
		f := newResyncFixture(t)
		binlog102 := makeReplaceTableBinlog(t, 102, 1001, "v", 1002, "u", false)
		fe := &fakeE2EFeRpc{
			fakeReviewFeRpc: &fakeReviewFeRpc{fakeResyncFeRpc: f.fe, nextTxnId: 500},
			dest:            dest,
			onGetBinlog: func(commitSeq int64) (*festruct.TGetBinlogResult_, error) {
				resp := festruct.NewTGetBinlogResult_()
				if commitSeq < 102 {
					resp.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}
					resp.Binlogs = []*festruct.TBinlog{binlog102}
					return resp, nil
				}
				resp.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_BINLOG_TOO_NEW_COMMIT_SEQ}
				return resp, nil
			},
		}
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
		j.progress.SyncState = DBIncrementalSync
		j.progress.SubSyncState = Done
		j.progress.CommitSeq = 101
		j.progress.PrevCommitSeq = 101
		j.progress.TableMapping = map[int64]int64{1001: 2001, 1002: 2002}
		j.progress.TableNameMapping = map[int64]string{1001: "t", 1002: "u"}
		j.progress.Persist()

		// Blocked on exact match v:9002.
		if err := j.sync(); err == nil {
			t.Fatalf("expected block on v:9002")
		}
		if j.progress.ReplaceTableConflict == nil || j.progress.ReplaceTableConflict.ConflictDestId != 9002 {
			t.Fatalf("expected ConflictDestId=9002, got %+v", j.progress.ReplaceTableConflict)
		}

		// Drop v:9002 while keeping unrelated V:9001: conflict must resolve cleanly.
		dest.dropByName("v")
		for step := 0; step < 3 && j.progress.PrevCommitSeq < 102; step++ {
			if err := j.sync(); err != nil {
				t.Fatalf("recovery step %d failed despite only V:9001 remaining: %v", step, err)
			}
		}
		if j.progress.PrevCommitSeq != 102 {
			t.Fatalf("PrevCommitSeq = %d, want 102", j.progress.PrevCommitSeq)
		}
		got := dest.snapshotTables()
		if len(got) != 2 || got[2002] != "v" || got[9001] != "V" {
			t.Fatalf("final dest tables = %v, want {2002: v, 9001: V}", got)
		}
	})

	t.Run("case_insensitive_V_still_blocks_v", func(t *testing.T) {
		dest := newFakeDestCluster(map[int64]string{
			2001: "t",
			2002: "u",
			9001: "V",
		})
		dest.caseInsensitive = true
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
		j.progress.TableNameMapping = map[int64]string{1001: "t", 1002: "u"}
		j.progress.CommitSeq = 102
		j.progress.Persist()

		if err := j.handleReplaceTable(makeReplaceTableBinlog(t, 102, 1001, "v", 1002, "u", false)); err == nil {
			t.Fatalf("expected case-insensitive target to block v when V:9001 exists")
		}
		if j.progress.ReplaceTableConflict == nil || j.progress.ReplaceTableConflict.ConflictDestId != 9001 {
			t.Fatalf("expected ConflictDestId=9001 on case-insensitive target, got %+v", j.progress.ReplaceTableConflict)
		}
	})
}

// Round 5 P2-1: When newTableSynced && !SwapTable filters REPLACE v(1001) WITH u(1002) swap=false
// (after u(1002) was partially synced as v:2003), it must drop verified old target table t:2001
// and clean 1001 from TableMapping / TableNameMapping / TableCommitSeqMap instead of leaving a
// zombie table and mapping behind.
func TestCcrResyncReplaceFilteredNewTableSyncedCleansReplacedOriginTable(t *testing.T) {
	for _, tc := range []struct {
		name           string
		originTableSeq int64
		hasOriginSeq   bool
	}{
		{name: "origin_seq_before_replace", originTableSeq: 101, hasOriginSeq: true},
		{name: "origin_seq_max_int64", originTableSeq: math.MaxInt64, hasOriginSeq: true},
		{name: "origin_seq_absent", hasOriginSeq: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dest := newFakeDestCluster(map[int64]string{
				2001: "t",
				2003: "v",
				9001: "indep",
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
			j.progress.SyncState = DBTablesIncrementalSync
			j.progress.SubSyncState = Done
			j.progress.TableMapping = map[int64]int64{1001: 2001, 1002: 2003}
			j.progress.TableNameMapping = map[int64]string{1001: "t", 1002: "v"}
			j.progress.TableCommitSeqMap = map[int64]int64{1002: 102}
			if tc.hasOriginSeq {
				j.progress.TableCommitSeqMap[1001] = tc.originTableSeq
			}
			j.progress.CommitSeq = 102
			j.progress.Persist()

			if err := j.handleReplaceTable(makeReplaceTableBinlog(t, 102, 1001, "v", 1002, "u", false)); err != nil {
				t.Fatalf("handleReplaceTable: %v", err)
			}
			j.afterHandleBinlog(102)

			got := dest.snapshotTables()
			if len(got) != 2 || got[2003] != "v" || got[9001] != "indep" {
				t.Fatalf("dest tables = %v, want {2003: v, 9001: indep} (old t:2001 dropped)", got)
			}
			if _, ok := j.progress.TableMapping[1001]; ok {
				t.Fatalf("TableMapping still contains 1001: %v", j.progress.TableMapping)
			}
			if _, ok := j.progress.TableNameMapping[1001]; ok {
				t.Fatalf("TableNameMapping still contains 1001: %v", j.progress.TableNameMapping)
			}
			if _, ok := j.progress.TableCommitSeqMap[1001]; ok {
				t.Fatalf("TableCommitSeqMap still contains 1001: %v", j.progress.TableCommitSeqMap)
			}
			if j.progress.SyncState != DBIncrementalSync {
				t.Fatalf("SyncState = %s, want DBIncrementalSync", j.progress.SyncState)
			}
		})
	}

	t.Run("unexpected_origin_name_refuses_drop_and_preserves_mapping", func(t *testing.T) {
		dest := newFakeDestCluster(map[int64]string{
			2001: "unexpected_name",
			2003: "v",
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
		j.progress.SyncState = DBTablesIncrementalSync
		j.progress.SubSyncState = Done
		j.progress.TableMapping = map[int64]int64{1001: 2001, 1002: 2003}
		j.progress.TableNameMapping = map[int64]string{1001: "t", 1002: "v"}
		j.progress.TableCommitSeqMap = map[int64]int64{1002: 102}
		j.progress.CommitSeq = 102
		j.progress.Persist()

		if err := j.handleReplaceTable(makeReplaceTableBinlog(t, 102, 1001, "v", 1002, "u", false)); err == nil {
			t.Fatalf("expected error when replaced origin table has unexpected name")
		}
		if got := dest.snapshotTables(); got[2001] != "unexpected_name" || got[2003] != "v" {
			t.Fatalf("dest tables modified on error: %v", got)
		}
		if j.progress.TableMapping[1001] != 2001 {
			t.Fatalf("TableMapping[1001] lost on error: %v", j.progress.TableMapping)
		}
	})
}

// Round 5 P2-2: In pipelineSync Done state, !IsDone(), maySkipBinlog(), and CcrResync must all
// take precedence over PartialSnapshotParams so a full-sync CcrResync covers a later txn's
// PartialSnapshotParams and user skips / recovery are never bypassed.
func TestPipelineSyncDoneCheckOrderPrioritizesRecoverySkipAndCcrResync(t *testing.T) {
	oldPipeline := featurePipelineCommit
	t.Cleanup(func() { featurePipelineCommit = oldPipeline })
	featurePipelineCommit = true

	t.Run("ccr_resync_before_partial_snapshot_params", func(t *testing.T) {
		f := newResyncFixture(t)
		j := f.newJob(DBSync, "", "", &ccrResync{FullSyncInfo: "two tables not continuous"})
		j.Extra.PartialSnapshotParams = &PartialSnapshotParams{
			TableId:   1001,
			TableName: "t",
			Replace:   true,
		}
		if err := j.sync(); err != nil {
			t.Fatalf("sync: %v", err)
		}
		expectState(t, "CcrResync full sync wins over PartialSnapshotParams", j.progress, DBFullSync, BeginCreateSnapshot)
		if j.Extra.PartialSnapshotParams != nil {
			t.Fatalf("PartialSnapshotParams not cleared by full-sync CcrResync: %+v", j.Extra.PartialSnapshotParams)
		}
		if j.progress.CcrResync != nil {
			t.Fatalf("CcrResync not cleared: %+v", j.progress.CcrResync)
		}
	})

	t.Run("user_skip_before_partial_snapshot_params", func(t *testing.T) {
		f := newResyncFixture(t)
		j := f.newJob(DBSync, "", "", nil)
		j.Extra.SkipBinlog = true
		j.Extra.SkipBy = SkipByFullSync
		j.Extra.PartialSnapshotParams = &PartialSnapshotParams{
			TableId:   1001,
			TableName: "t",
			Replace:   true,
		}
		if err := j.sync(); err != nil {
			t.Fatalf("sync: %v", err)
		}
		expectState(t, "user SkipByFullSync wins over PartialSnapshotParams", j.progress, DBFullSync, BeginCreateSnapshot)
	})

	t.Run("not_done_recovery_before_partial_snapshot_params", func(t *testing.T) {
		f := newResyncFixture(t)
		j := f.newJob(DBSync, "", "", nil)
		j.progress.PrevCommitSeq = 100
		j.progress.CommitSeq = 101 // !IsDone()
		j.progress.Persist()
		j.Extra.PartialSnapshotParams = &PartialSnapshotParams{
			TableId:   1001,
			TableName: "t",
			Replace:   true,
		}
		if err := j.sync(); err != nil {
			t.Fatalf("sync: %v", err)
		}
		// recoverIncrementalSync rolls back 101 -> 100 and sets UnknownCommitSeq=101,
		// instead of jumping straight to DBPartialSync with an unrecovered CommitSeq=101.
		expectState(t, "recovery wins over PartialSnapshotParams", j.progress, DBIncrementalSync, Done)
		if j.progress.CommitSeq != 100 || j.progress.UnknownCommitSeq != 101 {
			t.Fatalf("expected rollback to CommitSeq=100 UnknownCommitSeq=101, got CommitSeq=%d UnknownCommitSeq=%d",
				j.progress.CommitSeq, j.progress.UnknownCommitSeq)
		}
	})
}

// Round 5 P2-3: If newPartialSnapshotWithMeta returns an error inside startCcrResyncInternal,
// j.progress.CcrResync must be restored in memory so it stays consistent with SQLite and is
// retried on the next tick.
func TestStartCcrResyncRestoresInMemoryResyncOnNewPartialSnapshotError(t *testing.T) {
	f := newResyncFixture(t)
	// TableSync where Src.Table == Dest.Table ("t1"), so IsTableSyncWithAlias() == false,
	// while destMeta returns a mismatched name "t2" -> newPartialSnapshotWithMeta rejects it.
	f.destMeta.tableNames[2001] = "t2"
	resync := partialResync(3001)
	j := f.newJob(TableSync, "t1", "t1", resync)

	if err := j.startCcrResync(); err == nil {
		t.Fatalf("expected startCcrResync to fail when newPartialSnapshotWithMeta rejects mismatched table name")
	}
	if j.progress.CcrResync == nil {
		t.Fatalf("j.progress.CcrResync was cleared in memory despite newPartialSnapshotWithMeta error")
	}
	expectResync(t, "in-memory CcrResync restored", j.progress.CcrResync, resync)
	stored, _ := f.stored()
	expectResync(t, "persisted CcrResync intact", stored.CcrResync, resync)
}

type stubConfigConnector struct {
	queryFn func(query string) ([]string, [][]driver.Value, error)
}

func (c *stubConfigConnector) Connect(context.Context) (driver.Conn, error) {
	return &stubConfigConn{queryFn: c.queryFn}, nil
}
func (c *stubConfigConnector) Driver() driver.Driver { return nil }

type stubConfigConn struct {
	queryFn func(query string) ([]string, [][]driver.Value, error)
}

func (c *stubConfigConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("unused") }
func (c *stubConfigConn) Close() error                        { return nil }
func (c *stubConfigConn) Begin() (driver.Tx, error)           { return nil, errors.New("unused") }
func (c *stubConfigConn) QueryContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Rows, error) {
	cols, rows, err := c.queryFn(query)
	if err != nil {
		return nil, err
	}
	return &stubConfigRows{cols: cols, rows: rows}, nil
}

type stubConfigRows struct {
	cols []string
	rows [][]driver.Value
	idx  int
}

func (r *stubConfigRows) Columns() []string { return r.cols }
func (r *stubConfigRows) Close() error      { return nil }
func (r *stubConfigRows) Next(dest []driver.Value) error {
	if r.idx >= len(r.rows) {
		return io.EOF
	}
	copy(dest, r.rows[r.idx])
	r.idx++
	return nil
}

// Round 6 P2: Production Meta.GetLowerCaseTableNames / IsTableNameCaseInsensitive queries
// SHOW VARIABLES LIKE 'lower_case_table_names' (falling back to ADMIN SHOW FRONTEND CONFIG,
// defaulting to 0), caches successful results, and does not cache transient errors.
func TestMetaGetLowerCaseTableNames(t *testing.T) {
	cases := []struct {
		name            string
		showVarVal      string
		showVarFound    bool
		adminCfgVal     string
		adminCfgFound   bool
		wantMode        int
		wantInsensitive bool
	}{
		{
			name:            "show_variables_0_case_sensitive",
			showVarVal:      "0",
			showVarFound:    true,
			wantMode:        0,
			wantInsensitive: false,
		},
		{
			name:            "show_variables_1_case_insensitive",
			showVarVal:      "1",
			showVarFound:    true,
			wantMode:        1,
			wantInsensitive: true,
		},
		{
			name:            "show_variables_2_case_insensitive",
			showVarVal:      "2",
			showVarFound:    true,
			wantMode:        2,
			wantInsensitive: true,
		},
		{
			name:            "fallback_admin_config_1",
			showVarFound:    false,
			adminCfgVal:     "1",
			adminCfgFound:   true,
			wantMode:        1,
			wantInsensitive: true,
		},
		{
			name:            "both_empty_defaults_to_0",
			showVarFound:    false,
			adminCfgFound:   false,
			wantMode:        0,
			wantInsensitive: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var queries []string
			db := sql.OpenDB(&stubConfigConnector{
				queryFn: func(query string) ([]string, [][]driver.Value, error) {
					queries = append(queries, query)
					if strings.HasPrefix(query, "SHOW VARIABLES") {
						if !tc.showVarFound {
							return []string{"Variable_name", "Value"}, nil, nil
						}
						return []string{"Variable_name", "Value"}, [][]driver.Value{
							{"lower_case_table_names", tc.showVarVal},
						}, nil
					}
					if strings.HasPrefix(query, "ADMIN SHOW FRONTEND CONFIG") {
						if !tc.adminCfgFound {
							return []string{"Key", "Value"}, nil, nil
						}
						return []string{"Key", "Value"}, [][]driver.Value{
							{"lower_case_table_names", tc.adminCfgVal},
						}, nil
					}
					return nil, nil, fmt.Errorf("unexpected query: %s", query)
				},
			})
			t.Cleanup(func() { _ = db.Close() })

			meta := NewMeta(&base.Spec{})
			meta.fetchLowerCaseTableNamesFn = func() (int, error) {
				return queryLowerCaseTableNamesFromDB(db)
			}

			gotMode, err := meta.GetLowerCaseTableNames()
			if err != nil {
				t.Fatalf("GetLowerCaseTableNames: %v", err)
			}
			if gotMode != tc.wantMode {
				t.Fatalf("mode = %d, want %d", gotMode, tc.wantMode)
			}
			gotInsensitive, err := meta.IsTableNameCaseInsensitive()
			if err != nil {
				t.Fatalf("IsTableNameCaseInsensitive: %v", err)
			}
			if gotInsensitive != tc.wantInsensitive {
				t.Fatalf("insensitive = %t, want %t", gotInsensitive, tc.wantInsensitive)
			}
			// Second call must hit cache without issuing additional SQL queries.
			queryCount := len(queries)
			if _, err := meta.IsTableNameCaseInsensitive(); err != nil {
				t.Fatalf("cached IsTableNameCaseInsensitive: %v", err)
			}
			if len(queries) != queryCount {
				t.Fatalf("expected cached lookup (queries=%d), got %d", queryCount, len(queries))
			}
		})
	}

	t.Run("transient_error_not_cached", func(t *testing.T) {
		calls := 0
		meta := NewMeta(&base.Spec{})
		meta.fetchLowerCaseTableNamesFn = func() (int, error) {
			calls++
			if calls == 1 {
				return 0, errors.New("temporary fe error")
			}
			return 1, nil
		}
		if _, err := meta.IsTableNameCaseInsensitive(); err == nil {
			t.Fatalf("expected first call error")
		}
		got, err := meta.IsTableNameCaseInsensitive()
		if err != nil {
			t.Fatalf("second call failed: %v", err)
		}
		if !got {
			t.Fatalf("expected case-insensitive=true after retry")
		}
		if calls != 2 {
			t.Fatalf("calls = %d, want 2", calls)
		}
	})
}

func makeCreateTableBinlog(t *testing.T, commitSeq, tableId int64, tableName string) *festruct.TBinlog {
	t.Helper()
	raw, err := json.Marshal(&record.CreateTable{
		DbId:      100,
		TableId:   tableId,
		DbName:    "src_db",
		TableName: tableName,
		Sql:       fmt.Sprintf("CREATE TABLE `%s` (`k` int) DISTRIBUTED BY HASH(`k`) BUCKETS 1", tableName),
	})
	if err != nil {
		t.Fatalf("marshal CreateTable: %v", err)
	}
	data := string(raw)
	typ := festruct.TBinlogType_CREATE_TABLE
	return &festruct.TBinlog{
		CommitSeq: &commitSeq,
		Type:      &typ,
		Data:      &data,
	}
}

// Round 7 P1: Matches regression-test/suites/cross_ds/fullsync/tbl_drop_create:
//  1. DBSync manages t(1001->2001) and u(1002->2002); independent table indep(9001) also exists on target.
//  2. Source drops u(1002) and runs full sync with default CleanTables=false.
//     Target keeps old managed u(2002), while TableMapping is rebuilt to {1001: 2001}.
//     Full sync must retain formerly managed {2002, "u"} across persistence, restarts, and subsequent full syncs.
//  3. Source recreates u(1003) at commitSeq 102; handleCreateTable sees target u exists and starts
//     alias partial sync. PersistRestoreInfo must recognize u(2002) as a retained managed table,
//     replace it with the restored table (10002), clear the retained entry, update TableMapping[1003]=10002,
//     and advance commitSeq to 102 while keeping independent table indep(9001) untouched.
func TestCcrResyncFullSyncDropAndRecreateSameNameTableSucceeds(t *testing.T) {
	withFlag(t, resyncNotContinuousPartitions, false)
	oldClean := featureCleanTableAndPartitions
	oldPipeline := featurePipelineCommit
	t.Cleanup(func() {
		featureCleanTableAndPartitions = oldClean
		featurePipelineCommit = oldPipeline
	})
	featureCleanTableAndPartitions = false

	for _, pipeline := range []bool{false, true} {
		for _, withRestart := range []bool{false, true} {
			name := fmt.Sprintf("pipeline=%t/restart=%t", pipeline, withRestart)
			t.Run(name, func(t *testing.T) {
				featurePipelineCommit = pipeline

				dest := newFakeDestCluster(map[int64]string{
					2001: "t",
					2002: "u",
					9001: "indep",
				})
				f := newResyncFixture(t)
				f.srcMeta.tableNames[1001] = "t"

				fullSyncCount := 0
				createSent := false
				srcSpec := &fakeE2ESpecer{
					isSrc: true,
					onGetAllTables: func() ([]string, error) {
						return []string{"t"}, nil
					},
				}
				destSpec := &fakeE2ESpecer{dest: dest}
				fe := &fakeE2EFeRpc{
					fakeReviewFeRpc: &fakeReviewFeRpc{fakeResyncFeRpc: f.fe, nextTxnId: 500},
					dest:            dest,
					onGetSnapshot: func(label string) (*festruct.TGetSnapshotResult_, error) {
						if strings.HasPrefix(label, "ccrs_") {
							fullSyncCount++
							return makeSnapshotResp(t, 101, "t", 1001, map[string]int64{"p1": 4001}), nil
						}
						return makeSnapshotResp(t, 102, "u", 1003, map[string]int64{"p1": 4003}), nil
					},
					onRestore: func(req *rpc.RestoreSnapshotRequest) (*festruct.TRestoreSnapshotResult_, error) {
						if req.CleanTables {
							t.Fatalf("expected CleanTables=false")
						}
						dest.mu.Lock()
						if strings.HasPrefix(req.SnapshotName, "ccrp_") {
							for _, ref := range req.TableRefs {
								name := ref.GetTable()
								if ref.IsSetAliasName() && ref.GetAliasName() != "" {
									name = ref.GetAliasName()
								}
								dest.tables[10002] = name
							}
						}
						dest.mu.Unlock()
						resp := festruct.NewTRestoreSnapshotResult_()
						resp.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}
						return resp, nil
					},
					onGetBinlog: func(prevSeq int64) (*festruct.TGetBinlogResult_, error) {
						resp := festruct.NewTGetBinlogResult_()
						if prevSeq == 101 && !createSent {
							createSent = true
							resp.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}
							resp.Binlogs = []*festruct.TBinlog{makeCreateTableBinlog(t, 102, 1003, "u")}
							return resp, nil
						}
						resp.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_BINLOG_TOO_NEW_COMMIT_SEQ}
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
				j.progress.CommitSeq = 100
				j.progress.PrevCommitSeq = 100
				j.progress.TableMapping = map[int64]int64{1001: 2001, 1002: 2002}
				j.progress.TableNameMapping = map[int64]string{1001: "t", 1002: "u"}
				j.progress.Persist()

				// Trigger force full sync (same as helper.force_fullsync after dropping u).
				if err := j.NewSnapshot(100, "force full sync after dropping u"); err != nil {
					t.Fatalf("NewSnapshot: %v", err)
				}
				for step := 0; step < 10 && j.progress.SyncState == DBFullSync; step++ {
					if err := j.sync(); err != nil {
						t.Fatalf("fullSync #1 step %d: %v", step, err)
					}
				}
				expectState(t, "after fullSync #1", j.progress, DBTablesIncrementalSync, Done)
				if len(j.progress.RetainedManagedDestTables) != 1 ||
					j.progress.RetainedManagedDestTables[2002] != "u" {
					t.Fatalf("RetainedManagedDestTables after fullSync #1 = %+v, want [{2002 u}]",
						j.progress.RetainedManagedDestTables)
				}

				// A second full sync before recreate must preserve the still-existing retained table {2002, "u"}.
				if err := j.NewSnapshot(101, "second full sync before recreate"); err != nil {
					t.Fatalf("NewSnapshot #2: %v", err)
				}
				for step := 0; step < 10 && j.progress.SyncState == DBFullSync; step++ {
					if err := j.sync(); err != nil {
						t.Fatalf("fullSync #2 step %d: %v", step, err)
					}
				}
				expectState(t, "after fullSync #2", j.progress, DBTablesIncrementalSync, Done)
				if fullSyncCount != 2 {
					t.Fatalf("fullSyncCount = %d, want 2", fullSyncCount)
				}

				if withRestart {
					j = f.restart(j)
				}
				if len(j.progress.RetainedManagedDestTables) != 1 ||
					j.progress.RetainedManagedDestTables[2002] != "u" {
					t.Fatalf("RetainedManagedDestTables lost before recreate: %+v", j.progress.RetainedManagedDestTables)
				}

				// Now source creates u(1003) at commitSeq 102; drive incremental -> DBPartialSync -> incremental.
				f.srcMeta.tableNames[1003] = "u"
				for step := 0; step < 12; step++ {
					if err := j.sync(); err != nil {
						t.Fatalf("recreate sync step %d (state=%s/%s): %v",
							step, j.progress.SyncState, j.progress.SubSyncState, err)
					}
					if withRestart && j.progress.SyncState == DBPartialSync && j.progress.SubSyncState == PersistRestoreInfo {
						j = f.restart(j)
					}
					if j.progress.SyncState == DBTablesIncrementalSync && j.progress.SubSyncState == Done &&
						j.progress.PrevCommitSeq == 102 && j.progress.CommitSeq == 102 {
						break
					}
				}

				expectState(t, "after recreate partial sync", j.progress, DBTablesIncrementalSync, Done)
				if j.progress.PrevCommitSeq != 102 || j.progress.CommitSeq != 102 {
					t.Fatalf("commit seq = (prev=%d, cur=%d), want (102, 102)",
						j.progress.PrevCommitSeq, j.progress.CommitSeq)
				}
				if j.progress.TableMapping[1001] != 2001 || j.progress.TableMapping[1003] != 10002 {
					t.Fatalf("TableMapping = %v, want {1001: 2001, 1003: 10002}", j.progress.TableMapping)
				}
				if len(j.progress.RetainedManagedDestTables) != 0 {
					t.Fatalf("RetainedManagedDestTables = %+v, want empty", j.progress.RetainedManagedDestTables)
				}
				gotTables := dest.snapshotTables()
				if len(gotTables) != 3 || gotTables[2001] != "t" || gotTables[10002] != "u" || gotTables[9001] != "indep" {
					t.Fatalf("final dest tables = %v, want {2001: t, 10002: u, 9001: indep}", gotTables)
				}
				stored, _ := f.stored()
				if stored.TableMapping[1003] != 10002 || len(stored.RetainedManagedDestTables) != 0 {
					t.Fatalf("persisted progress mismatch: mapping=%v retained=%+v",
						stored.TableMapping, stored.RetainedManagedDestTables)
				}
			})
		}
	}
}

// Round 7 P1 negative controls: retaining formerly managed tables across full sync must NEVER
// allow replacing an unrelated independent table, a same-name independent replacement after the
// old managed table was dropped, or an old managed table that was manually renamed on target.
func TestCcrResyncFullSyncDropAndRecreateStillProtectsIndependentTable(t *testing.T) {
	withFlag(t, resyncNotContinuousPartitions, false)
	oldClean := featureCleanTableAndPartitions
	oldPipeline := featurePipelineCommit
	t.Cleanup(func() {
		featureCleanTableAndPartitions = oldClean
		featurePipelineCommit = oldPipeline
	})
	featureCleanTableAndPartitions = false
	featurePipelineCommit = false

	cases := []struct {
		name              string
		initDestTables    map[int64]string
		initMapping       map[int64]int64
		initNameMapping   map[int64]string
		afterFullSyncHook func(dest *fakeDestCluster)
		recreateSrcId     int64
		recreateName      string
		wantProtectedId   int64
	}{
		{
			name:            "never_managed_independent_table",
			initDestTables:  map[int64]string{2001: "t", 9002: "u"},
			initMapping:     map[int64]int64{1001: 2001},
			initNameMapping: map[int64]string{1001: "t"},
			recreateSrcId:   1003,
			recreateName:    "u",
			wantProtectedId: 9002,
		},
		{
			name:            "missing_original_name_cannot_authorize_replacement",
			initDestTables:  map[int64]string{2001: "t", 2002: "u"},
			initMapping:     map[int64]int64{1001: 2001, 1002: 2002},
			initNameMapping: map[int64]string{1001: "t"},
			recreateSrcId:   1003,
			recreateName:    "u",
			wantProtectedId: 2002,
		},
		{
			name:            "retained_table_replaced_by_independent_table",
			initDestTables:  map[int64]string{2001: "t", 2002: "u"},
			initMapping:     map[int64]int64{1001: 2001, 1002: 2002},
			initNameMapping: map[int64]string{1001: "t", 1002: "u"},
			afterFullSyncHook: func(dest *fakeDestCluster) {
				dest.mu.Lock()
				delete(dest.tables, 2002)
				dest.tables[9002] = "u"
				dest.mu.Unlock()
			},
			recreateSrcId:   1003,
			recreateName:    "u",
			wantProtectedId: 9002,
		},
		{
			name:            "retained_table_manually_renamed_on_target",
			initDestTables:  map[int64]string{2001: "t", 2002: "u"},
			initMapping:     map[int64]int64{1001: 2001, 1002: 2002},
			initNameMapping: map[int64]string{1001: "t", 1002: "u"},
			afterFullSyncHook: func(dest *fakeDestCluster) {
				dest.mu.Lock()
				dest.tables[2002] = "manual_u"
				dest.mu.Unlock()
			},
			recreateSrcId:   1004,
			recreateName:    "manual_u",
			wantProtectedId: 2002,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dest := newFakeDestCluster(tc.initDestTables)
			f := newResyncFixture(t)
			f.srcMeta.tableNames[1001] = "t"

			createSent := false
			srcSpec := &fakeE2ESpecer{
				isSrc: true,
				onGetAllTables: func() ([]string, error) {
					return []string{"t"}, nil
				},
			}
			destSpec := &fakeE2ESpecer{dest: dest}
			fe := &fakeE2EFeRpc{
				fakeReviewFeRpc: &fakeReviewFeRpc{fakeResyncFeRpc: f.fe, nextTxnId: 500},
				dest:            dest,
				onGetSnapshot: func(label string) (*festruct.TGetSnapshotResult_, error) {
					if strings.HasPrefix(label, "ccrs_") {
						return makeSnapshotResp(t, 101, "t", 1001, map[string]int64{"p1": 4001}), nil
					}
					return makeSnapshotResp(t, 102, tc.recreateName, tc.recreateSrcId, map[string]int64{"p1": 4003}), nil
				},
				onRestore: func(req *rpc.RestoreSnapshotRequest) (*festruct.TRestoreSnapshotResult_, error) {
					dest.mu.Lock()
					if strings.HasPrefix(req.SnapshotName, "ccrp_") {
						for _, ref := range req.TableRefs {
							name := ref.GetTable()
							if ref.IsSetAliasName() && ref.GetAliasName() != "" {
								name = ref.GetAliasName()
							}
							dest.tables[10002] = name
						}
					}
					dest.mu.Unlock()
					resp := festruct.NewTRestoreSnapshotResult_()
					resp.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}
					return resp, nil
				},
				onGetBinlog: func(prevSeq int64) (*festruct.TGetBinlogResult_, error) {
					resp := festruct.NewTGetBinlogResult_()
					if prevSeq == 101 && !createSent {
						createSent = true
						resp.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}
						resp.Binlogs = []*festruct.TBinlog{makeCreateTableBinlog(t, 102, tc.recreateSrcId, tc.recreateName)}
						return resp, nil
					}
					resp.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_BINLOG_TOO_NEW_COMMIT_SEQ}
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
			j.progress.CommitSeq = 100
			j.progress.PrevCommitSeq = 100
			j.progress.TableMapping = tc.initMapping
			j.progress.TableNameMapping = tc.initNameMapping
			j.progress.Persist()

			if err := j.NewSnapshot(100, "full sync"); err != nil {
				t.Fatalf("NewSnapshot: %v", err)
			}
			for step := 0; step < 10 && j.progress.SyncState == DBFullSync; step++ {
				if err := j.sync(); err != nil {
					t.Fatalf("fullSync step %d: %v", step, err)
				}
			}
			expectState(t, "after fullSync", j.progress, DBTablesIncrementalSync, Done)

			if tc.afterFullSyncHook != nil {
				tc.afterFullSyncHook(dest)
			}

			f.srcMeta.tableNames[tc.recreateSrcId] = tc.recreateName
			var gotErr error
			for step := 0; step < 10; step++ {
				if err := j.sync(); err != nil {
					gotErr = err
					break
				}
			}
			if gotErr == nil || !strings.Contains(gotErr.Error(), "refuse to replace unmanaged target table") {
				t.Fatalf("expected unmanaged target table refusal, got: %v", gotErr)
			}
			gotTables := dest.snapshotTables()
			if gotTables[tc.wantProtectedId] != tc.recreateName {
				t.Fatalf("protected table id %d (%s) was altered or removed: %v",
					tc.wantProtectedId, tc.recreateName, gotTables)
			}
		})
	}
}
