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
	"testing"

	"github.com/selectdb/ccr_syncer/pkg/ccr/base"
	"github.com/selectdb/ccr_syncer/pkg/ccr/record"
	festruct "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/frontendservice"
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
