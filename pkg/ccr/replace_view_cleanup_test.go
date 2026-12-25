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
	"fmt"
	"io"
	"testing"

	"github.com/selectdb/ccr_syncer/pkg/ccr/record"
	"github.com/selectdb/ccr_syncer/pkg/rpc"
	festruct "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/frontendservice"
	tstatus "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/status"
	"github.com/stretchr/testify/require"
)

type retainedViewMeta struct {
	Metaer
	kind string
}

func (m retainedViewMeta) GetTables() (map[int64]*TableMeta, error) {
	tables, err := m.Metaer.GetTables()
	if v := tables[9001]; v != nil {
		v.Type = m.kind
	}
	return tables, err
}

type retainedViewSpec struct {
	*fakeE2ESpecer
	drops           int
	fail, loseReply bool
}

func (s *retainedViewSpec) DropView(name string) error {
	s.drops++
	if id, _ := s.dest.idByName(name); name != "v" || id != 9001 {
		return fmt.Errorf("unexpected DROP VIEW %s (id %d)", name, id)
	}
	if s.fail {
		return io.ErrUnexpectedEOF
	}
	s.dest.dropByName(name)
	if s.loseReply {
		return io.ErrUnexpectedEOF
	}
	return nil
}

func TestReplaceFullSyncViewCleanup(t *testing.T) {
	withFlag(t, resyncNotContinuousPartitions, false)
	withFlag(t, &featureCleanTableAndPartitions, false)
	for _, pipeline := range []bool{false, true} {
		for _, scenario := range []string{"view", "retry", "lost reply", "lost reply and reused name", "renamed", "active", "unknown type", "lookup failure"} {
			t.Run(fmt.Sprintf("pipeline=%t/%s", pipeline, scenario), func(t *testing.T) {
				withFlag(t, &featurePipelineCommit, pipeline)
				checkFullSyncViewCleanup(t, scenario)
			})
		}
	}
}

func checkFullSyncViewCleanup(t *testing.T, scenario string) {
	t.Helper()
	f, j, fe := ownershipFixture(t)
	dest := fe.dest
	// A full sync kept the old view v. The source RENAME t -> v was
	// covered by a partial sync, so the destination still has t and u.
	j.progress.RetainedManagedDestTables = map[int64]string{9001: "v"}
	j.progress.CommitSeq = 103
	j.progress.PrevCommitSeq = 103
	j.progress.Persist()
	spec := &retainedViewSpec{fakeE2ESpecer: j.IDest.(*fakeE2ESpecer)}
	spec.onDropTable = func(name string) error {
		if name != "t" && name != "u" {
			t.Fatalf("unexpected DROP TABLE %s", name)
		}
		return nil
	}
	attach := func() {
		j.destMeta = retainedViewMeta{j.destMeta, record.TableTypeView}
		j.IDest = spec
	}
	attach()
	serveOwnershipBinlogs(fe, makeReplaceTableBinlog(t, 104, 1001, "v", 1002, "u", false))
	require.NoError(t, j.runSyncRound())
	require.Equal(t, DBFullSync, j.progress.SyncState)
	require.Contains(t, j.progress.PendingDropDestTables, PendingDropDestTable{DestTableId: 9001, DestTableName: "v"})

	j = f.restart(j)
	attach()
	// The replacement has already been renamed to w by the time BACKUP runs.
	f.srcMeta.tableNames[1002] = "w"
	fe.onGetSnapshot = func(string) (*festruct.TGetSnapshotResult_, error) {
		r := makeSnapshotResp(t, 105, "w", 1002, nil)
		if scenario == "active" {
			r.JobInfo = []byte(`{"backup_objects":{"w":{"id":1002,"partitions":{}}},"new_backup_objects":{"views":[{"id":1004,"name":"v"}]},"table_commit_seq_map":{"1002":105}}`)
		}
		return r, nil
	}
	var restored int64
	fe.onRestore = func(req *rpc.RestoreSnapshotRequest) (*festruct.TRestoreSnapshotResult_, error) {
		require.False(t, req.CleanTables)
		restored = dest.createTable("w")
		r := festruct.NewTRestoreSnapshotResult_()
		r.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}
		return r, nil
	}
	// WaitRestoreDone persists the cleanup checkpoint and then attempts
	// the pending drops in the same tick.
	for i := 0; i < 12 && j.progress.SubSyncState != WaitRestoreDone; i++ {
		require.NoError(t, j.runSyncRound())
	}
	require.Equal(t, WaitRestoreDone, j.progress.SubSyncState)
	require.Positive(t, restored)
	wantDrops := 1
	var independent int64
	switch scenario {
	case "active":
		wantDrops = 0
	case "renamed":
		require.NoError(t, dest.rename("v", "moved"))
		wantDrops = 0
	case "retry", "lost reply", "lost reply and reused name", "unknown type", "lookup failure":
		switch scenario {
		case "retry":
			spec.fail = true
			wantDrops = 2
		case "lost reply", "lost reply and reused name":
			spec.loseReply = true
		case "unknown type":
			j.destMeta = retainedViewMeta{j.destMeta, "UNKNOWN"}
		case "lookup failure":
			j.destMeta = failTableLookup{j.destMeta}
		}
		require.NoError(t, j.runSyncRound())
		require.EqualValues(t, 1, j.Status().ConsecutiveFailures)
		if scenario == "unknown type" {
			require.Contains(t, j.Status().LastError, "UNKNOWN")
		} else {
			require.Contains(t, j.Status().LastError, io.ErrUnexpectedEOF.Error())
		}
		stored, _ := f.stored()
		require.Equal(t, PersistRestoreInfo, stored.SubSyncState)
		require.EqualValues(t, 103, stored.PrevCommitSeq)
		require.Contains(t, stored.PendingDropDestTables, PendingDropDestTable{DestTableId: 9001, DestTableName: "v"})
		if spec.loseReply {
			require.Empty(t, dest.nameById(9001))
			if scenario == "lost reply and reused name" {
				independent = dest.createTable("v")
			}
		} else {
			require.Equal(t, "v", dest.nameById(9001))
		}
		spec.fail, spec.loseReply = false, false
		j = f.restart(j)
		attach()
	}
	require.NoError(t, j.runSyncRound())
	require.Zero(t, j.Status().ConsecutiveFailures)
	stored, _ := f.stored()
	require.Equal(t, DBTablesIncrementalSync, stored.SyncState)
	require.Empty(t, stored.PendingDropDestTables)
	require.EqualValues(t, 105, stored.PrevCommitSeq)
	require.Equal(t, restored, stored.TableMapping[1002])
	require.Equal(t, "w", dest.nameById(restored))
	require.Equal(t, 1, fe.restoreCalls)
	require.Equal(t, wantDrops, spec.drops)
	require.Empty(t, dest.nameById(2001))
	require.Empty(t, dest.nameById(2002))
	switch scenario {
	case "active":
		require.EqualValues(t, 9001, stored.TableMapping[1004])
		require.Equal(t, "v", dest.nameById(9001))
	case "renamed":
		require.Equal(t, "moved", dest.nameById(9001))
	case "lost reply and reused name":
		require.NotEqualValues(t, 9001, independent)
		require.Equal(t, "v", dest.nameById(independent))
	default:
		require.Empty(t, dest.nameById(9001))
		j = f.restart(j)
		serveOwnershipBinlogs(fe, makeRenameTableBinlog(t, 106, 1002, "w", "v"))
		require.NoError(t, j.runSyncRound())
		stored, _ = f.stored()
		require.EqualValues(t, 106, stored.PrevCommitSeq)
		id, _ := dest.idByName("v")
		require.Equal(t, restored, id)
		require.Equal(t, stored.TableMapping[1002], id)
	}
}
