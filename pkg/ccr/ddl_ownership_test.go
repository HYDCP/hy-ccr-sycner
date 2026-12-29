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
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/selectdb/ccr_syncer/pkg/ccr/base"
	"github.com/selectdb/ccr_syncer/pkg/ccr/record"
	"github.com/selectdb/ccr_syncer/pkg/rpc"
	festruct "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/frontendservice"
	tstatus "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/status"
)

type lostReplySpec struct {
	*fakeE2ESpecer
	lose    string
	created []int64
}

func (s *lostReplySpec) CreateTableOrView(r *record.CreateTable, _ string) error {
	if !strings.HasPrefix(r.Sql, "CREATE TABLE `"+r.TableName+"` (") {
		return fmt.Errorf("unexpected CREATE: %s", r.Sql)
	}
	s.created = append(s.created, s.dest.createTable(r.TableName))
	if s.lose == "create" {
		s.lose = ""
		return io.ErrUnexpectedEOF
	}
	return nil
}

func (s *lostReplySpec) RenameTableWithName(from, to string) error {
	if err := s.dest.rename(from, to); err != nil {
		return err
	}
	if s.lose == "rename" {
		s.lose = ""
		return io.ErrUnexpectedEOF
	}
	return nil
}

func ownershipFixture(t *testing.T) (*resyncFixture, *Job, *fakeE2EFeRpc) {
	f := newResyncFixture(t)
	dest := newFakeDestCluster(map[int64]string{2001: "t", 2002: "u", 9001: "v"})
	dest.nextTableId = 10001
	fe := &fakeE2EFeRpc{fakeReviewFeRpc: &fakeReviewFeRpc{fakeResyncFeRpc: f.fe, nextTxnId: 500}, dest: dest}
	f.factory = NewFactory(&fakeE2ERpcFactory{fe: fe},
		&fakeE2EMetaFactory{src: &fakeE2EMeta{fakeResyncMeta: f.srcMeta}, dest: &fakeE2EMeta{fakeResyncMeta: f.destMeta, dest: dest}},
		&fakeE2ESpecerFactory{src: &fakeE2ESpecer{isSrc: true, onGetAllTables: func() ([]string, error) { return []string{"v"}, nil }}, dest: &fakeE2ESpecer{dest: dest}},
		&fakeReviewThriftMetaFactory{env: f.env})
	j := f.newJob(DBSync, "", "", nil)
	j.progress.CommitSeq = 101
	j.progress.PrevCommitSeq = 101
	j.progress.TableMapping = map[int64]int64{1001: 2001, 1002: 2002}
	j.progress.TableNameMapping = map[int64]string{1001: "t", 1002: "u"}
	j.progress.Persist()
	return f, j, fe
}

func TestOwnedCreateReplay(t *testing.T) {
	withFlag(t, resyncNotContinuousPartitions, false)
	for _, pipeline := range []bool{false, true} {
		for _, lose := range []string{"create", "rename"} {
			for _, conflict := range []bool{false, true} {
				t.Run(fmt.Sprintf("pipeline=%t/lost=%s/conflict=%t", pipeline, lose, conflict), func(t *testing.T) {
					withFlag(t, &featurePipelineCommit, pipeline)
					f, j, fe := ownershipFixture(t)
					spec := &lostReplySpec{fakeE2ESpecer: j.IDest.(*fakeE2ESpecer), lose: lose}
					j.IDest = spec
					fe.onGetBinlog = func(prev int64) (*festruct.TGetBinlogResult_, error) {
						r := festruct.NewTGetBinlogResult_()
						r.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}
						switch prev {
						case 101:
							r.Binlogs = []*festruct.TBinlog{makeCreateTableBinlog(t, 102, 1003, "x")}
						case 102:
							r.Binlogs = []*festruct.TBinlog{makeCreateTableBinlog(t, 103, 1004, "y")}
						default:
							r.Status.StatusCode = tstatus.TStatusCode_BINLOG_TOO_NEW_COMMIT_SEQ
						}
						return r, nil
					}
					if err := j.sync(); err == nil || !strings.Contains(err.Error(), "unexpected EOF") {
						t.Fatalf("expected lost reply, got %v", err)
					}
					stored, _ := f.stored()
					p := stored.PendingCreate
					if p == nil || p.Alias == "x" || p.CommitSeq != 102 || stored.TableMapping[1003] != 0 || len(spec.created) != 1 {
						t.Fatalf("missing checkpoint: %+v", p)
					}
					if lose == "rename" && p.DestID != spec.created[0] {
						t.Fatal("rename without persisted ID")
					}
					if conflict {
						fe.dest.dropByName("x")
						independent := fe.dest.createTable("x")
						for i := 0; i < 2; i++ {
							j = f.restart(j)
							j.IDest = spec
							var err error
							for n := 0; n < 4 && err == nil; n++ {
								err = j.sync()
							}
							if !errors.Is(err, errManualIntervention) || !strings.Contains(err.Error(), "unmanaged target") || fe.dest.nameById(independent) != "x" || j.progress.TableMapping[1003] != 0 || fe.restoreCalls != 0 {
								t.Fatalf("conflict attempt %d: %v, tables=%v", i, err, fe.dest.snapshotTables())
							}
						}
						return
					}
					j = f.restart(j)
					j.IDest = spec
					for n := 0; n < 8 && j.progress.PrevCommitSeq < 103; n++ {
						if err := j.sync(); err != nil {
							t.Fatal(err)
						}
					}
					stored, _ = f.stored()
					if stored.PrevCommitSeq != 103 || stored.PendingCreate != nil || len(spec.created) != 2 || stored.TableMapping[1003] != spec.created[0] || stored.TableMapping[1004] != spec.created[1] || fe.dest.nameById(spec.created[0]) != "x" || fe.restoreCalls != 0 {
						t.Fatalf("replay: %+v, tables=%v", stored, fe.dest.snapshotTables())
					}
				})
			}
		}
	}
}

func TestReplaceSnapshotOwnership(t *testing.T) {
	for _, pipeline := range []bool{false, true} {
		t.Run(fmt.Sprint(pipeline), func(t *testing.T) {
			withFlag(t, &featurePipelineCommit, pipeline)
			f, j, fe := ownershipFixture(t)
			f.srcMeta.tableNames[1002] = "v"
			fe.onGetSnapshot = func(string) (*festruct.TGetSnapshotResult_, error) {
				return makeSnapshotResp(t, 103, "v", 1002, map[string]int64{"p": 4001}), nil
			}
			b := makeReplaceTableBinlog(t, 102, 1001, "t", 1002, "u", false)
			fe.onGetBinlog = func(prev int64) (*festruct.TGetBinlogResult_, error) {
				r := festruct.NewTGetBinlogResult_()
				r.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}
				r.Binlogs = []*festruct.TBinlog{b}
				return r, nil
			}
			meta := j.destMeta.(*fakeE2EMeta)
			meta.tableNameErr = fmt.Errorf("transient FE failure")
			if err := j.sync(); err == nil || !strings.Contains(err.Error(), "transient FE failure") {
				t.Fatalf("first REPLACE: %v", err)
			}
			meta.tableNameErr = nil
			j = f.restart(j)
			if err := j.sync(); err != nil || j.progress.UnknownCommitSeq != 102 {
				t.Fatalf("rollback: %v", err)
			}
			if err := j.sync(); err != nil || j.progress.SyncState != DBFullSync {
				t.Fatalf("fallback: %v, state=%s", err, j.progress.SyncState)
			}
			for attempt := 0; attempt < 2; attempt++ {
				j = f.restart(j)
				var failure error
				for i := 0; i < 10 && failure == nil; i++ {
					failure = j.sync()
				}
				if failure == nil || !strings.Contains(failure.Error(), "unmanaged target table v") || fe.restoreCalls != 0 || fe.dest.nameById(9001) != "v" {
					t.Fatalf("attempt %d: %v, restores=%d", attempt, failure, fe.restoreCalls)
				}
			}
			if err := fe.dest.rename("v", "independent"); err != nil {
				t.Fatal(err)
			}
			if err := j.sync(); err != nil || fe.restoreCalls != 1 {
				t.Fatalf("resolved conflict: %v, restores=%d", err, fe.restoreCalls)
			}
		})
	}
}

// Stop after the ID checkpoint, before the private table is published.
type blockedRenameSpec struct{ *lostReplySpec }

func (s *blockedRenameSpec) RenameTableWithName(string, string) error { return io.ErrClosedPipe }

func TestCreateCleanupAfterForcedFullSync(t *testing.T) {
	withFlag(t, &featureCleanTableAndPartitions, false)
	withFlag(t, resyncNotContinuousPartitions, false)
	for _, pipeline := range []bool{false, true} {
		for _, scenario := range []string{"unknown", "missing", "known", "reused", "retry", "lostDrop"} {
			t.Run(fmt.Sprintf("pipeline=%t/%s", pipeline, scenario), func(t *testing.T) {
				withFlag(t, &featurePipelineCommit, pipeline)
				f, j, fe := ownershipFixture(t)
				dest := j.IDest.(*fakeE2ESpecer)
				spec := &lostReplySpec{fakeE2ESpecer: dest}
				if scenario == "unknown" || scenario == "missing" {
					spec.lose = "create"
				}
				j.IDest = &blockedRenameSpec{spec}
				f.srcMeta.tableNames[1003] = "x"
				b := makeCreateTableBinlog(t, 102, 1003, "x")
				if err, _ := j.handleBinlog(b); err == nil {
					t.Fatal("expected interrupted CREATE")
				}
				saved, _ := f.stored()
				if saved.PendingCreate == nil || len(spec.created) != 1 {
					t.Fatal("missing CREATE side effect or checkpoint")
				}
				p := *saved.PendingCreate
				id := spec.created[0]
				if !strings.HasPrefix(p.Alias, "ccr_create_") || fe.dest.nameById(id) != p.Alias || ((scenario == "unknown" || scenario == "missing") != (p.DestID == 0)) {
					t.Fatalf("bad checkpoint %+v", p)
				}
				switch scenario {
				case "missing":
					fe.dest.dropByName(p.Alias)
				case "reused":
					fe.dest.dropByName(p.Alias)
					id = fe.dest.createTable(p.Alias)
				case "retry", "lostDrop":
					dest.onDropTable = func(name string) error {
						stored, _ := f.stored()
						if name != p.Alias || len(stored.PendingCreateCleanup) != 1 || stored.PendingCreate != nil || !stored.IsDone() {
							t.Fatal("DROP before durable handoff")
						}
						if scenario == "lostDrop" {
							fe.dest.dropByName(name)
						}
						return io.ErrUnexpectedEOF
					}
				}
				fe.onGetSnapshot = func(string) (*festruct.TGetSnapshotResult_, error) {
					return makeSnapshotResp(t, 103, "x", 1003, map[string]int64{"p": 4001}), nil
				}
				fe.onGetBinlog = func(int64) (*festruct.TGetBinlogResult_, error) {
					r := festruct.NewTGetBinlogResult_()
					r.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_BINLOG_TOO_NEW_COMMIT_SEQ}
					return r, nil
				}
				public := fe.dest.createTable("x")
				j.Extra.SkipBinlog = true
				j.Extra.SkipBy = SkipByFullSync
				for step := 0; step < 16 && (fe.restoreCalls == 0 || j.progress.SyncState == DBFullSync); step++ {
					if err := j.sync(); err != nil {
						t.Fatal(err)
					}
				}
				saved, _ = f.stored()
				if fe.restoreCalls != 1 || fe.lastRestoreReq.CleanTables || !saved.IsDone() || saved.PendingCreate != nil || saved.TableMapping[1003] != public {
					t.Fatalf("unexpected full sync result: %+v", saved)
				}
				check := func(want bool) {
					t.Helper()
					s, _ := f.stored()
					if want && (len(s.PendingCreateCleanup) != 1 || s.PendingCreateCleanup[0] != p) || !want && len(s.PendingCreateCleanup) != 0 {
						t.Fatalf("cleanup=%+v, want pending=%t", s.PendingCreateCleanup, want)
					}
					if fe.dest.nameById(public) != "x" {
						t.Fatal("public table lost")
					}
				}
				check(scenario != "known" && scenario != "missing")
				dest.onDropTable = nil
				j = f.restart(j)
				if err := j.sync(); err != nil {
					t.Fatal(err)
				}
				unresolved := scenario == "unknown" || scenario == "reused"
				check(unresolved)
				if unresolved {
					if fe.dest.nameById(id) != p.Alias {
						t.Fatal("deleted unverified table")
					}
					fe.dest.dropByName(p.Alias)
					j = f.restart(j)
					if err := j.sync(); err != nil {
						t.Fatal(err)
					}
					check(false)
				} else if fe.dest.exactExistsByName(p.Alias) {
					t.Fatal("alias leaked")
				}
			})
		}
	}
}

func TestLegacyCreateAliasCleanup(t *testing.T) {
	f, j, fe := ownershipFixture(t)
	old := PendingCreate{SrcID: 1003, CommitSeq: 102, Name: "x", Alias: "__ccr_create_" + strings.Repeat("a", 32)}
	old.DestID = fe.dest.createTable(old.Alias)
	active := PendingCreate{SrcID: 1004, CommitSeq: 103, Name: "y", Alias: "ccr_create_" + strings.Repeat("b", 32)}
	active.DestID = fe.dest.createTable(active.Alias)
	j.progress.TableMapping[1004] = active.DestID
	j.progress.PendingCreateCleanup = []PendingCreate{old, active}
	j.progress.Persist()
	j = f.restart(j)
	j.cleanupCreateAliases()
	s, _ := f.stored()
	if fe.dest.exactExistsByName(old.Alias) || fe.dest.nameById(active.DestID) != active.Alias || len(s.PendingCreateCleanup) != 1 || s.PendingCreateCleanup[0] != active {
		t.Fatalf("unexpected cleanup %+v", s.PendingCreateCleanup)
	}
}

func TestLegacyRejectedCreateAliasReplay(t *testing.T) {
	f, j, fe := ownershipFixture(t)
	j.progress.StartHandle(102)
	j.progress.PendingCreate = &PendingCreate{SrcID: 1003, CommitSeq: 102, Name: "x", Alias: "__ccr_create_" + strings.Repeat("a", 32)}
	j.progress.Persist()
	j = f.restart(j)
	spec := &lostReplySpec{fakeE2ESpecer: j.IDest.(*fakeE2ESpecer), lose: "create"}
	j.IDest = spec
	b := makeCreateTableBinlog(t, 102, 1003, "x")
	if err := j.handleCreateTable(b); err == nil {
		t.Fatal("expected lost reply")
	}
	j = f.restart(j)
	if !strings.HasPrefix(j.progress.PendingCreate.Alias, "ccr_create_") {
		t.Fatal("new SQL alias not persisted")
	}
	if err := j.handleCreateTable(b); err != nil {
		t.Fatal(err)
	}
	j.progress.Done()
	if len(spec.created) != 1 || fe.dest.nameById(spec.created[0]) != "x" {
		t.Fatal("failed to publish staged table")
	}
}

type failTableLookup struct{ Metaer }

func (failTableLookup) GetTables() (map[int64]*TableMeta, error) {
	return nil, io.ErrUnexpectedEOF
}

// Stop at the durable checkpoint so the swap must re-read the live destination after restart.
func restartBeforePartialSwap(t *testing.T, f *resyncFixture, j *Job, fe *fakeE2EFeRpc, name string, seq int64) *Job {
	t.Helper()
	fe.onGetSnapshot = func(string) (*festruct.TGetSnapshotResult_, error) {
		return makeSnapshotResp(t, seq, name, 1003, map[string]int64{"p": 4003}), nil
	}
	fe.onRestore = func(req *rpc.RestoreSnapshotRequest) (*festruct.TRestoreSnapshotResult_, error) {
		if len(req.TableRefs) != 1 || req.TableRefs[0].GetAliasName() == "" {
			t.Fatalf("expected one restore alias, got %v", req.TableRefs)
		}
		fe.dest.createTable(req.TableRefs[0].GetAliasName())
		resp := festruct.NewTRestoreSnapshotResult_()
		resp.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}
		return resp, nil
	}
	for i := 0; i < 12 && j.progress.SyncState == DBPartialSync; i++ {
		if j.progress.SubSyncState == WaitRestoreDone {
			j.destMeta = failTableLookup{j.destMeta}
			if err := j.sync(); err != io.ErrUnexpectedEOF || j.progress.SubSyncState != PersistRestoreInfo {
				t.Fatalf("expected metadata failure before swap: %v, state=%s", err, j.progress.SubSyncState)
			}
			return f.restart(j)
		}
		if err := j.sync(); err != nil {
			t.Fatal(err)
		}
	}
	t.Fatalf("missing swap checkpoint: %+v", j.progress)
	return nil
}

func serveOwnershipBinlogs(fe *fakeE2EFeRpc, binlogs ...*festruct.TBinlog) {
	fe.onGetBinlog = func(prev int64) (*festruct.TGetBinlogResult_, error) {
		r := festruct.NewTGetBinlogResult_()
		r.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_BINLOG_TOO_NEW_COMMIT_SEQ}
		for _, b := range binlogs {
			if b.GetCommitSeq() == prev+1 {
				r.Status.StatusCode = tstatus.TStatusCode_OK
				r.Binlogs = []*festruct.TBinlog{b}
				break
			}
		}
		return r, nil
	}
}

func TestPartialSyncRenamedRetainedTable(t *testing.T) {
	withFlag(t, resyncNotContinuousPartitions, false)
	withFlag(t, &featureCleanTableAndPartitions, false)
	for _, pipeline := range []bool{false, true} {
		for _, conflict := range []string{"none", "different ID", "different recorded name", "changed after precheck"} {
			t.Run(fmt.Sprintf("pipeline=%t/%s", pipeline, conflict), func(t *testing.T) {
				withFlag(t, &featurePipelineCommit, pipeline)
				f, j, fe := ownershipFixture(t)
				f.srcMeta.tableNames[1001] = "t"
				j.ISrc.(*fakeE2ESpecer).onGetAllTables = func() ([]string, error) { return []string{"t"}, nil }
				fe.onGetSnapshot = func(string) (*festruct.TGetSnapshotResult_, error) {
					return makeSnapshotResp(t, 102, "t", 1001, map[string]int64{"p": 4001}), nil
				}
				if err := j.NewSnapshot(101, "full sync after dropping u"); err != nil {
					t.Fatal(err)
				}
				for i := 0; i < 10 && j.progress.SyncState == DBFullSync; i++ {
					if err := j.sync(); err != nil {
						t.Fatal(err)
					}
				}
				j = f.restart(j)
				if fe.restoreCalls != 1 || fe.lastRestoreReq.CleanTables || j.progress.RetainedManagedDestTables[2002] != "u" || j.progress.TableMapping[1002] != 0 {
					t.Fatalf("expected retained u after full sync: %+v", j.progress)
				}
				if conflict == "different recorded name" {
					j.progress.RetainedManagedDestTables[2002] = "other"
				}
				j.progress.Persist()
				f.srcMeta.tableNames[1003] = "u"
				j.ISrc.(*fakeE2ESpecer).onCreatePart = func(_, name string, _ []string) error {
					if name == "x" {
						return base.ErrBackupTableNotFound
					}
					return nil
				}
				b := makeCreateTableBinlog(t, 103, 1003, "x")
				*b.Data = strings.Replace(b.GetData(), "int)", "int, INDEX idx (k) USING INVERTED)", 1)
				serveOwnershipBinlogs(fe, b, makeRenameTableBinlog(t, 104, 1003, "x", "u"))
				if err := j.sync(); err != nil || j.progress.SyncState != DBPartialSync {
					t.Fatalf("indexed CREATE: %v, state=%s", err, j.progress.SyncState)
				}
				destID := int64(2002)
				if conflict == "different ID" {
					fe.dest.dropByName("u")
					destID = fe.dest.createTable("u")
				}
				err := j.sync()
				if conflict == "different ID" || conflict == "different recorded name" {
					if err == nil || !strings.Contains(err.Error(), "unmanaged target table u") || fe.restoreCalls != 1 || fe.dest.nameById(destID) != "u" {
						t.Fatalf("precheck: %v, tables=%v", err, fe.dest.snapshotTables())
					}
					return
				}
				if err != nil {
					t.Fatal(err)
				}
				j = restartBeforePartialSwap(t, f, j, fe, "u", 104)
				if conflict == "changed after precheck" {
					fe.dest.dropByName("u")
					id := fe.dest.createTable("u")
					if err := j.sync(); err == nil || !strings.Contains(err.Error(), "unmanaged target table u") || fe.dest.nameById(id) != "u" || fe.dest.replaceCnt != 0 {
						t.Fatalf("swap: %v, tables=%v", err, fe.dest.snapshotTables())
					}
					return
				}
				if err := j.sync(); err != nil {
					t.Fatal(err)
				}
				if err := j.sync(); err != nil {
					t.Fatal(err)
				}
				stored, _ := f.stored()
				if stored.PrevCommitSeq != 104 || stored.TableMapping[1003] != 10001 || fe.dest.nameById(10001) != "u" || len(stored.RetainedManagedDestTables) != 0 || fe.dest.replaceCnt != 1 {
					t.Fatalf("after RENAME: %+v, tables=%v", stored, fe.dest.snapshotTables())
				}
			})
		}
	}
}

type skipSourceMeta struct{ Metaer }

func (m skipSourceMeta) UpdateTable(_ string, id int64) (*TableMeta, error) {
	name, err := m.GetTableNameById(id)
	return &TableMeta{Id: id, Name: name}, err
}

func skipCreateWithPartialSync(t *testing.T, f *resyncFixture, j *Job, fe *fakeE2EFeRpc) *Job {
	t.Helper()
	j.srcMeta = skipSourceMeta{j.srcMeta}
	if err := j.SkipBinlog(SkipBinlogParams{SkipBy: SkipByPartialSync, SkipTable: "x", SkipTableId: 1003}); err != nil {
		t.Fatal(err)
	}
	j.consumeInterruptSignals()
	for i := 0; i < 2 && j.isIncrementalSync(); i++ {
		if err := j.sync(); err != nil {
			t.Fatal(err)
		}
	}
	return restartBeforePartialSwap(t, f, j, fe, "x", 102)

}

func TestPartialSyncAfterLostRenameReply(t *testing.T) {
	withFlag(t, resyncNotContinuousPartitions, false)
	for _, pipeline := range []bool{false, true} {
		for _, conflict := range []string{"none", "different source", "different name", "unknown ID", "different ID"} {
			t.Run(fmt.Sprintf("pipeline=%t/%s", pipeline, conflict), func(t *testing.T) {
				withFlag(t, &featurePipelineCommit, pipeline)
				f, j, fe := ownershipFixture(t)
				f.srcMeta.tableNames[1003] = "x"
				j.IDest = &lostReplySpec{fakeE2ESpecer: j.IDest.(*fakeE2ESpecer), lose: "rename"}
				b := makeCreateTableBinlog(t, 102, 1003, "x")
				serveOwnershipBinlogs(fe, b, makeCreateTableBinlog(t, 103, 1004, "y"))
				if err := j.sync(); err == nil || !strings.Contains(err.Error(), "unexpected EOF") {
					t.Fatalf("expected lost rename reply: %v", err)
				}
				j = f.restart(j)
				p := j.progress.PendingCreate
				if p == nil || p.DestID != 10001 || fe.dest.nameById(p.DestID) != "x" {
					t.Fatalf("missing published CREATE: %+v", p)
				}
				id := p.DestID
				switch conflict {
				case "different source":
					p.SrcID++
				case "different name":
					p.Name = "other"
				case "unknown ID":
					p.DestID = 0
				case "different ID":
					fe.dest.dropByName("x")
					id = fe.dest.createTable("x")
				}
				j = skipCreateWithPartialSync(t, f, j, fe)
				err := j.sync()
				stored, _ := f.stored()
				if conflict != "none" {
					if err == nil || !strings.Contains(err.Error(), "unmanaged target table x") || fe.dest.replaceCnt != 0 || fe.dest.nameById(id) != "x" || stored.PendingCreate == nil || stored.TableMapping[1003] != 0 {
						t.Fatalf("swap: %v, tables=%v, pending=%+v", err, fe.dest.snapshotTables(), stored.PendingCreate)
					}
					return
				}
				if err != nil {
					t.Fatal(err)
				}
				if stored.PendingCreate != nil || stored.TableMapping[1003] != 10002 || fe.dest.nameById(10002) != "x" || fe.dest.replaceCnt != 1 {
					t.Fatalf("partial sync: %+v, tables=%v", stored, fe.dest.snapshotTables())
				}
				j = f.restart(j)
				j.IDest = &lostReplySpec{fakeE2ESpecer: j.IDest.(*fakeE2ESpecer)}
				for i := 0; i < 4 && j.progress.PrevCommitSeq < 103; i++ {
					if err := j.sync(); err != nil {
						t.Fatal(err)
					}
				}
				stored, _ = f.stored()
				if stored.PrevCommitSeq != 103 || stored.TableMapping[1003] != 10002 || stored.TableMapping[1004] != 10003 {
					t.Fatalf("replay: %+v", stored)
				}
			})
		}
	}
}

func TestPartialSyncTakesOverStagedCreate(t *testing.T) {
	withFlag(t, resyncNotContinuousPartitions, false)
	for _, pipeline := range []bool{false, true} {
		for _, scenario := range []string{"known", "retry", "reused", "unknown", "missing", "active", "unrelated"} {
			t.Run(fmt.Sprintf("pipeline=%t/%s", pipeline, scenario), func(t *testing.T) {
				withFlag(t, &featurePipelineCommit, pipeline)
				f, j, fe := ownershipFixture(t)
				f.srcMeta.tableNames[1003] = "x"
				spec := &lostReplySpec{fakeE2ESpecer: j.IDest.(*fakeE2ESpecer)}
				if scenario == "unknown" {
					spec.lose = "create"
				}
				j.IDest = &blockedRenameSpec{spec}
				serveOwnershipBinlogs(fe, makeCreateTableBinlog(t, 102, 1003, "x"), makeCreateTableBinlog(t, 103, 1004, "y"))
				if err := j.sync(); err == nil || len(spec.created) != 1 {
					t.Fatalf("expected interrupted CREATE: %v", err)
				}
				j = f.restart(j)
				if j.progress.PendingCreate == nil {
					t.Fatal("missing staged CREATE checkpoint")
				}
				if scenario == "unrelated" {
					j.progress.PendingCreate.SrcID = 1005
				}
				p := *j.progress.PendingCreate
				id := spec.created[0]
				if fe.dest.nameById(id) != p.Alias || (p.DestID == 0) != (scenario == "unknown") {
					t.Fatalf("bad CREATE checkpoint: %+v", p)
				}
				j = skipCreateWithPartialSync(t, f, j, fe)
				switch scenario {
				case "reused":
					fe.dest.dropByName(p.Alias)
					id = fe.dest.createTable(p.Alias)
				case "missing":
					fe.dest.dropByName(p.Alias)
				case "active":
					j.progress.TableMapping[1005] = id
				}
				spec.onDropTable = func(name string) error {
					s, _ := f.stored()
					if name != p.Alias || s.PendingCreate != nil || len(s.PendingCreateCleanup) != 1 || s.PendingCreateCleanup[0] != p || s.TableMapping[1003] != 10002 || !s.IsDone() {
						t.Fatalf("DROP before durable handoff: %s, %+v", name, s)
					}
					if scenario == "retry" {
						return io.ErrUnexpectedEOF
					}
					return nil
				}
				if err := j.sync(); err != nil {
					t.Fatal(err)
				}
				stored, _ := f.stored()
				if scenario == "unrelated" {
					if stored.PendingCreate == nil || *stored.PendingCreate != p || len(stored.PendingCreateCleanup) != 0 || fe.dest.nameById(id) != p.Alias {
						t.Fatalf("unrelated CREATE changed: %+v", stored.PendingCreate)
					}
					return
				}
				if stored.PendingCreate != nil || stored.TableMapping[1003] != 10002 || fe.dest.nameById(10002) != "x" {
					t.Fatalf("partial sync did not take over CREATE: pending=%+v, mapping=%v", stored.PendingCreate, stored.TableMapping)
				}
				if scenario == "known" || scenario == "missing" {
					if len(stored.PendingCreateCleanup) != 0 || fe.dest.nameById(id) != "" {
						t.Fatalf("stale alias after cleanup: %+v", stored.PendingCreateCleanup)
					}
				} else if len(stored.PendingCreateCleanup) != 1 || stored.PendingCreateCleanup[0] != p || fe.dest.nameById(id) != p.Alias {
					t.Fatalf("lost cleanup checkpoint: %+v, tables=%v", stored.PendingCreateCleanup, fe.dest.snapshotTables())
				}
				spec.onDropTable = nil
				j = f.restart(j)
				j.IDest = spec
				for step := 0; step < 5 && j.progress.PrevCommitSeq < 103; step++ {
					if err := j.sync(); err != nil {
						t.Fatal(err)
					}
				}
				stored, _ = f.stored()
				unverified := scenario == "reused" || scenario == "unknown" || scenario == "active"
				if stored.PrevCommitSeq != 103 || stored.TableMapping[1003] != 10002 || fe.dest.nameById(10002) != "x" || stored.TableMapping[1004] == 0 ||
					(len(stored.PendingCreateCleanup) > 0) != unverified || (fe.dest.nameById(id) == p.Alias) != unverified {
					t.Fatalf("progress=%+v, cleanup=%+v, tables=%v", stored, stored.PendingCreateCleanup, fe.dest.snapshotTables())
				}
			})
		}
	}
}

func TestReplaceAfterSkippedRenameWithRetainedTarget(t *testing.T) {
	withFlag(t, resyncNotContinuousPartitions, false)
	withFlag(t, &featureCleanTableAndPartitions, false)
	for _, pipeline := range []bool{false, true} {
		for _, scenario := range []string{"first", "legacy conflict", "unknown outcome", "different ID", "different recorded name", "changed before restore",
			"rename back", "lost rename reply", "reused name", "retained renamed"} {
			t.Run(fmt.Sprintf("pipeline=%t/%s", pipeline, scenario), func(t *testing.T) {
				withFlag(t, &featurePipelineCommit, pipeline)
				f, j, fe := ownershipFixture(t)
				j.progress.TableMapping[1003] = 9001
				j.progress.TableNameMapping[1003] = "v"
				f.srcMeta.tableNames[1001] = "t"
				f.srcMeta.tableNames[1002] = "u"
				src := j.ISrc.(*fakeE2ESpecer)
				src.onGetAllTables = func() ([]string, error) { return []string{"t", "u"}, nil }
				fe.onGetSnapshot = func(string) (*festruct.TGetSnapshotResult_, error) {
					resp := makeSnapshotResp(t, 102, "t", 1001, nil)
					resp.JobInfo = []byte(`{
						"name":"snap","db":"src_db","db_id":1,"status":"OK",
						"backup_objects":{"t":{"id":1001,"partitions":{}},"u":{"id":1002,"partitions":{}}},
						"new_backup_objects":{"views":[]},"table_commit_seq_map":{"1001":102,"1002":102}
					}`)
					return resp, nil
				}
				if err := j.NewSnapshot(101, "source dropped v"); err != nil {
					t.Fatal(err)
				}
				for n := 0; n < 12 && j.progress.SyncState == DBFullSync; n++ {
					if err := j.sync(); err != nil {
						t.Fatal(err)
					}
				}
				j = f.restart(j)
				if fe.restoreCalls != 1 || fe.lastRestoreReq.CleanTables || j.progress.RetainedManagedDestTables[9001] != "v" || j.progress.TableMapping[1003] != 0 {
					t.Fatalf("missing retained v: %+v", j.progress)
				}
				// The partial backup misses t. Its drop sequence covers RENAME at 103 but not REPLACE at 104.
				f.factory.ThriftMetaFactory = &fakeReviewThriftMetaFactory{env: f.env, droppedTables: map[int64]struct{}{1001: {}}, droppedTableMap: map[int64]int64{1001: 104}}
				src.onCreatePart = func(string, string, []string) error { return base.ErrBackupTableNotFound }
				delete(f.srcMeta.tableNames, 1001)
				f.srcMeta.tableNames[1002] = "v"
				src.onGetAllTables = func() ([]string, error) { return []string{"v"}, nil }
				if err := j.NewPartialSnapshot(1001, "t", []string{"p1"}, false, false); err != nil {
					t.Fatal(err)
				}
				if err := j.sync(); err != nil {
					t.Fatal(err)
				}
				if err, _ := j.handleBinlog(makeRenameTableBinlog(t, 103, 1001, "t", "v")); err != nil || fe.dest.nameById(2001) != "t" || j.progress.PrevCommitSeq != 103 {
					t.Fatalf("skipped rename: %v, tables=%v", err, fe.dest.snapshotTables())
				}
				serveOwnershipBinlogs(fe, makeReplaceTableBinlog(t, 104, 1001, "v", 1002, "u", false), makeCreateTableBinlog(t, 105, 1004, "y"))
				id := int64(9001)
				switch scenario {
				case "legacy conflict", "unknown outcome":
					j.progress.StartHandle(104)
					if scenario == "legacy conflict" {
						j.recordReplaceTableConflict(104, 1001, "v", 2001, 9001)
					}
					j = f.restart(j)
					if err := j.sync(); err != nil || j.progress.UnknownCommitSeq != 104 {
						t.Fatalf("rollback: %v", err)
					}
				case "different ID":
					fe.dest.dropByName("v")
					id = fe.dest.createTable("v")
				case "different recorded name":
					j.progress.RetainedManagedDestTables[9001] = "other"
				}
				err := j.sync()
				if scenario == "different ID" || scenario == "different recorded name" {
					for attempt := 0; attempt <= 2; attempt++ {
						if attempt > 0 {
							j = f.restart(j)
							if err := j.sync(); err != nil {
								t.Fatal(err)
							}
							err = j.sync()
						}
						if err == nil || j.progress.ReplaceTableConflict == nil || j.progress.PrevCommitSeq != 103 || fe.restoreCalls != 1 || fe.dest.nameById(id) != "v" {
							t.Fatalf("unmanaged v accepted: %v, tables=%v", err, fe.dest.snapshotTables())
						}
					}
					return
				}
				if err != nil {
					t.Fatal(err)
				}
				j = f.restart(j)
				if j.progress.SyncState != DBFullSync || !j.progress.GuardReplaceRestore || j.progress.ReplaceTableConflict != nil {
					t.Fatalf("expected guarded full sync: %+v", j.progress)
				}
				switch scenario {
				case "rename back", "lost rename reply", "reused name", "retained renamed":
					checkRenameBackAfterReplace(t, f, j, fe, scenario)
					return
				}
				if scenario == "changed before restore" {
					fe.dest.dropByName("v")
					id = fe.dest.createTable("v")
				}
				fe.onGetSnapshot = func(string) (*festruct.TGetSnapshotResult_, error) {
					return makeSnapshotResp(t, 104, "v", 1002, map[string]int64{"p": 4002}), nil
				}
				fe.onRestore = func(*rpc.RestoreSnapshotRequest) (*festruct.TRestoreSnapshotResult_, error) {
					fe.dest.dropByName("v")
					fe.dest.createTable("v")
					resp := festruct.NewTRestoreSnapshotResult_()
					resp.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}
					return resp, nil
				}
				for n := 0; n < 12 && j.progress.SyncState == DBFullSync && err == nil; n++ {
					err = j.sync()
				}
				if scenario == "changed before restore" {
					if err == nil || !strings.Contains(err.Error(), "unmanaged target table v") || fe.restoreCalls != 1 || fe.dest.nameById(id) != "v" {
						t.Fatalf("restore not blocked: %v, tables=%v", err, fe.dest.snapshotTables())
					}
					return
				}
				if err != nil {
					t.Fatal(err)
				}
				j = f.restart(j)
				j.IDest = &lostReplySpec{fakeE2ESpecer: j.IDest.(*fakeE2ESpecer)}
				if err := j.sync(); err != nil {
					t.Fatal(err)
				}
				s, _ := f.stored()
				if s.PrevCommitSeq != 105 || s.TableMapping[1002] != 10001 || s.TableMapping[1001] != 0 || s.TableMapping[1004] == 0 ||
					len(s.PendingDropDestTables) != 0 || s.GuardReplaceRestore || fe.restoreCalls != 2 || len(fe.dest.snapshotTables()) != 2 || fe.dest.nameById(10001) != "v" {
					t.Fatalf("incomplete recovery: %+v, mapping=%v, tables=%v", s, s.TableMapping, fe.dest.snapshotTables())
				}
			})
		}
	}
}

// The DDL reached FE but its response never reached the syncer.
type lostRenameBinlogReply struct{ *fakeE2ESpecer }

func (s *lostRenameBinlogReply) RenameTable(name string, r *record.RenameTable) error {
	if err := s.fakeE2ESpecer.RenameTable(name, r); err != nil {
		return err
	}
	return io.ErrUnexpectedEOF
}

func checkRenameBackAfterReplace(t *testing.T, f *resyncFixture, j *Job, fe *fakeE2EFeRpc, scenario string) {
	t.Helper()
	dest := fe.dest
	// 105 precedes BACKUP. With CleanTables=false, RESTORE of w does not touch v.
	f.srcMeta.tableNames[1002] = "w"
	j.ISrc.(*fakeE2ESpecer).onGetAllTables = func() ([]string, error) { return []string{"w"}, nil }
	fe.onGetSnapshot = func(string) (*festruct.TGetSnapshotResult_, error) {
		return makeSnapshotResp(t, 105, "w", 1002, map[string]int64{"p": 4002}), nil
	}
	var restored, independent int64
	fe.onRestore = func(req *rpc.RestoreSnapshotRequest) (*festruct.TRestoreSnapshotResult_, error) {
		if req.CleanTables {
			t.Fatal("unexpected CleanTables")
		}
		restored = dest.createTable("w")
		// Change the old identity between the preflight and obsolete-table cleanup.
		switch scenario {
		case "reused name":
			dest.dropByName("v")
			independent = dest.createTable("v")
		case "retained renamed":
			if err := dest.rename("v", "moved"); err != nil {
				t.Fatal(err)
			}
		}
		resp := festruct.NewTRestoreSnapshotResult_()
		resp.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}
		return resp, nil
	}
	serveOwnershipBinlogs(fe, makeRenameTableBinlog(t, 105, 1002, "v", "w"))
	for step := 0; step < 15 && (j.progress.SyncState == DBFullSync || j.progress.PrevCommitSeq < 105); step++ {
		if err := j.sync(); err != nil {
			t.Fatal(err)
		}
	}
	j = f.restart(j)
	if restored <= 0 || j.progress.PrevCommitSeq != 105 || j.progress.TableMapping[1002] != restored || dest.nameById(restored) != "w" || fe.restoreCalls != 2 {
		t.Fatalf("after restore: %+v, tables=%v", j.progress, dest.snapshotTables())
	}
	if independent != 0 && dest.nameById(independent) != "v" {
		t.Fatal("deleted replacement table")
	}
	if scenario == "retained renamed" && dest.nameById(9001) != "moved" {
		t.Fatal("deleted renamed table")
	}
	f.srcMeta.tableNames[1002] = "v"
	serveOwnershipBinlogs(fe, makeRenameTableBinlog(t, 106, 1002, "w", "v"))
	if scenario == "lost rename reply" {
		j.IDest = &lostRenameBinlogReply{j.IDest.(*fakeE2ESpecer)}
	}
	before := dest.renameCnt
	first := j.sync()
	if scenario == "lost rename reply" && (first == nil || !strings.Contains(first.Error(), "unexpected EOF") || dest.nameById(restored) != "v") {
		t.Fatalf("expected lost RENAME reply: %v, tables=%v", first, dest.snapshotTables())
	}
	if independent != 0 && first == nil {
		t.Fatal("expected RENAME conflict")
	}
	if first != nil {
		j = f.restart(j)
		if err := j.sync(); err != nil || j.progress.UnknownCommitSeq != 106 {
			t.Fatalf("rollback: %v, progress=%+v", err, j.progress)
		}
		j = f.restart(j)
		err := j.sync()
		if independent != 0 {
			s, _ := f.stored()
			if err == nil || s.PrevCommitSeq != 105 || dest.nameById(independent) != "v" || dest.nameById(restored) != "w" || s.TableMapping[1002] != restored {
				t.Fatalf("conflict replay: %v, seq=%d, mapping=%v, tables=%v", err, s.PrevCommitSeq, s.TableMapping, dest.snapshotTables())
			}
			// Moving the independent table out of the way makes the original
			// RENAME safe to retry. The failed attempt must not consume 106.
			if err := dest.rename("v", "independent"); err != nil {
				t.Fatal(err)
			}
			before = dest.renameCnt
			j = f.restart(j)
			if err := j.sync(); err != nil {
				t.Fatal(err)
			}
			if err := j.sync(); err != nil || dest.nameById(independent) != "independent" {
				t.Fatalf("retry after resolving conflict: %v, tables=%v", err, dest.snapshotTables())
			}
		} else if err != nil {
			t.Fatal(err)
		}
	}
	s, _ := f.stored()
	id, _ := dest.idByName("v")
	if s.PrevCommitSeq != 106 || id != restored || id != s.TableMapping[1002] || s.TableNameMapping[1002] != "v" || dest.renameCnt != before+1 {
		t.Fatalf("first=%v, seq=%d, v=%d, mapping=%v, names=%v, tables=%v", first, s.PrevCommitSeq, id, s.TableMapping, s.TableNameMapping, dest.snapshotTables())
	}
}

func TestRenameReplayOwnership(t *testing.T) {
	for _, pipeline := range []bool{false, true} {
		for _, scenario := range []string{"missing mapping", "covered by snapshot"} {
			t.Run(fmt.Sprintf("pipeline=%t/%s", pipeline, scenario), func(t *testing.T) {
				withFlag(t, &featurePipelineCommit, pipeline)
				f, j, fe := ownershipFixture(t)
				// An unrelated v exists. Its name must never supply a missing
				// mapping or override the name captured by a newer snapshot.
				serveOwnershipBinlogs(fe, makeRenameTableBinlog(t, 102, 1001, "t", "v"))
				if scenario == "missing mapping" {
					delete(j.progress.TableMapping, 1001)
				} else {
					j.progress.SyncState = DBTablesIncrementalSync
					j.progress.TableCommitSeqMap = map[int64]int64{1001: 103}
				}
				j.progress.StartHandle(102)
				j = f.restart(j)
				if err := j.sync(); err != nil || j.progress.UnknownCommitSeq != 102 {
					t.Fatalf("rollback: %v, progress=%+v", err, j.progress)
				}
				err := j.sync()
				s, _ := f.stored()
				if scenario == "missing mapping" {
					if err == nil || s.PrevCommitSeq != 101 || s.TableMapping[1001] != 0 {
						t.Fatalf("unverified rename: %v, mapping=%v, seq=%d", err, s.TableMapping, s.PrevCommitSeq)
					}
				} else if err != nil || s.PrevCommitSeq != 102 || s.TableNameMapping[1001] != "t" || s.TableMapping[1001] != 2001 {
					t.Fatalf("covered rename: %v, progress=%+v", err, s)
				}
				if fe.dest.nameById(9001) != "v" || fe.dest.renameCnt != 0 {
					t.Fatal("modified unrelated table")
				}
			})
		}
	}
}

func TestOwnershipConflictAlert(t *testing.T) {
	for _, pipeline := range []bool{false, true} {
		t.Run(fmt.Sprintf("pipeline=%t", pipeline), func(t *testing.T) {
			withFlag(t, &featurePipelineCommit, pipeline)
			f, j, fe := ownershipFixture(t)
			j.progress.RetainedManagedDestTables = map[int64]string{9001: "v"}
			j.progress.Persist()
			serveOwnershipBinlogs(fe, makeRenameTableBinlog(t, 102, 1001, "t", "v"))
			tick := func() {
				t.Helper()
				if err := j.runSyncRound(); err != nil {
					t.Fatal(err)
				}
			}

			// The initial SQL failure is ambiguous. An ordinary rollback still
			// clears it. Only replay proves that the destination ID is wrong.
			tick()
			tick()
			if s := j.Status(); s.ConsecutiveFailures != 0 || s.LastError == "" || strings.Contains(s.LastError, "[CCR_MANUAL_INTERVENTION]") {
				t.Fatalf("unexpected initial failure status: %+v", s)
			}
			var first int64
			for i := int64(1); i <= 21; i++ {
				tick() // retry
				tick() // rollback without committing the DDL
				lag := BuildJobLagEntries([]*Job{j}, nil)[0]
				if i == 1 {
					first = lag.FirstFailureAt
				}
				if first == 0 || lag.FirstFailureAt != first || lag.ConsecutiveFailures != i || lag.Panicked || lag.LastErrorCategory != "normal" {
					t.Fatalf("attempt %d: %+v", i, lag)
				}
				if !strings.Contains(lag.LastError, fmt.Sprintf("[CCR_MANUAL_INTERVENTION] op=RENAME seq=102 src_id=1001 expected_id=2001 actual_id=9001 table=%q job=%q", "v", j.Name)) {
					t.Fatalf("missing conflict details in /job_lags: %s", lag.LastError)
				}
			}
			stored, _ := f.stored()
			if stored.PrevCommitSeq != 101 || stored.TableMapping[1001] != 2001 || fe.dest.nameById(9001) != "v" || fe.dest.nameById(2001) != "t" || j.getJobState() != JobRunning {
				t.Fatalf("conflict changed tables or progress: %+v", stored)
			}
			if err := fe.dest.rename("v", "independent"); err != nil {
				t.Fatal(err)
			}
			tick()
			stored, _ = f.stored()
			lag := BuildJobLagEntries([]*Job{j}, nil)[0]
			if lag.ConsecutiveFailures != 0 || lag.FirstFailureAt != 0 || stored.PrevCommitSeq != 102 || stored.TableMapping[1001] != 2001 || fe.dest.nameById(2001) != "v" || fe.dest.nameById(9001) != "independent" {
				t.Fatalf("replay did not recover: %+v, progress=%+v", lag, stored)
			}
		})
	}
}

func TestSnapshotConflictAlert(t *testing.T) {
	_, j, _ := ownershipFixture(t)
	for _, alias := range []bool{false, true} {
		names := map[int64]string{1001: "v"}
		var aliases map[string]string
		if alias {
			names[1001] = "t"
			aliases = map[string]string{"t": "v"}
		}
		err := j.checkReplaceSnapshotTargets(names, aliases)
		if !errors.Is(err, errManualIntervention) || !strings.Contains(err.Error(), "op=RESTORE seq=101 src_id=1001 expected_id=2001 actual_id=9001") {
			t.Fatalf("alias=%t: %v", alias, err)
		}
	}
}

func TestOwnershipConflictRetryStats(t *testing.T) {
	withFlag(t, &featureCleanTableAndPartitions, false)
	for _, pipeline := range []bool{false, true} {
		for _, full := range []bool{false, true} {
			t.Run(fmt.Sprintf("pipeline=%t/full=%t", pipeline, full), func(t *testing.T) {
				withFlag(t, &featurePipelineCommit, pipeline)
				f, j, fe := ownershipFixture(t)
				j.progress.RetainedManagedDestTables = map[int64]string{9001: "v"}
				j.progress.Persist()
				serveOwnershipBinlogs(fe, makeRenameTableBinlog(t, 102, 1001, "t", "v"))
				tick := func() {
					t.Helper()
					if err := j.runSyncRound(); err != nil {
						t.Fatal(err)
					}
				}
				tick() // SQL name conflict
				tick() // rollback
				tick() // confirm the ID mismatch on replay
				first := j.Status().FirstFailureAt
				if s := j.Status(); first == 0 || s.ConsecutiveFailures != 1 || !strings.Contains(s.LastError, "expected_id=2001 actual_id=9001") {
					t.Fatalf("missing ownership conflict: %+v", s)
				}
				tick()
				meta := j.destMeta
				j.destMeta = failTableLookup{meta}
				tick() // GetTables fails once while retrying the same RENAME
				j.destMeta = meta
				if s := j.Status(); s.ConsecutiveFailures != 2 || s.FirstFailureAt != first || !strings.Contains(s.LastError, io.ErrUnexpectedEOF.Error()) {
					t.Fatalf("lookup failure: %+v", s)
				}
				tick() // rollback must not clear the confirmed conflict
				checkBlocked := func() {
					t.Helper()
					lag := BuildJobLagEntries([]*Job{j}, nil)[0]
					if lag.FirstFailureAt != first || lag.ConsecutiveFailures != 2 || j.progress.PrevCommitSeq != 101 {
						t.Fatalf("premature reset at %d: %+v", j.progress.PrevCommitSeq, lag)
					}
				}
				checkBlocked()
				stored, _ := f.stored()
				if stored.UnknownCommitSeq != 102 || stored.PrevCommitSeq != 101 || stored.TableMapping[1001] != 2001 || fe.dest.nameById(2001) != "t" || fe.dest.nameById(9001) != "v" {
					t.Fatalf("unexpected progress or tables: %+v %v", stored, fe.dest.snapshotTables())
				}
				if err := fe.dest.rename("v", "independent"); err != nil {
					t.Fatal(err)
				}
				want := int64(102)
				if full {
					want = 103
					f.srcMeta.tableNames[1001] = "v"
					fe.onGetSnapshot = func(string) (*festruct.TGetSnapshotResult_, error) {
						return makeSnapshotResp(t, want, "v", 1001, nil), nil
					}
					fe.onRestore = func(*rpc.RestoreSnapshotRequest) (*festruct.TRestoreSnapshotResult_, error) {
						if err := fe.dest.rename("t", "v"); err != nil {
							return nil, err
						}
						resp := festruct.NewTRestoreSnapshotResult_()
						resp.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}
						return resp, nil
					}
					if err := j.NewSnapshot(101, "cover blocked RENAME"); err != nil {
						t.Fatal(err)
					}
					for step := 0; step < 12 && j.progress.SyncState == DBFullSync; step++ {
						checkBlocked()
						tick()
					}
				} else {
					tick()
				}
				stored, _ = f.stored()
				if s := j.Status(); s.FirstFailureAt != 0 || s.ConsecutiveFailures != 0 || stored.PrevCommitSeq != want || stored.TableMapping[1001] != 2001 || fe.dest.nameById(2001) != "v" || fe.dest.nameById(9001) != "independent" {
					t.Fatalf("recovery: %+v progress=%+v tables=%v", s, stored, fe.dest.snapshotTables())
				}

				// An ordinary failure on a different DDL must clear on rollback.
				serveOwnershipBinlogs(fe, makeRenameTableBinlog(t, want+1, 1001, "v", "independent"))
				tick()
				if s := j.Status(); s.ConsecutiveFailures != 1 || strings.Contains(s.LastError, "[CCR_MANUAL_INTERVENTION]") {
					t.Fatalf("new DDL inherited conflict: %+v", s)
				}
				tick()
				if s := j.Status(); s.FirstFailureAt != 0 || s.ConsecutiveFailures != 0 || j.progress.PrevCommitSeq != want || fe.dest.nameById(2001) != "v" || fe.dest.nameById(9001) != "independent" {
					t.Fatalf("ordinary rollback: %+v tables=%v", s, fe.dest.snapshotTables())
				}
			})
		}
	}
}

type overrideTableTypeMeta struct {
	Metaer
	tableID   int64
	tableType string
}

func (m overrideTableTypeMeta) GetTables() (map[int64]*TableMeta, error) {
	tables, err := m.Metaer.GetTables()
	if err != nil {
		return nil, err
	}
	if tbl := tables[m.tableID]; tbl != nil {
		cp := *tbl
		cp.Type = m.tableType
		tables[m.tableID] = &cp
	}
	return tables, nil
}

type lowercaseRenameSpec struct {
	*lostReplySpec
}

func (s *lowercaseRenameSpec) RenameTableWithName(from, to string) error {
	return s.lostReplySpec.RenameTableWithName(from, strings.ToLower(to))
}

func TestPublishedCreateCleanupAfterFullSyncTakeover(t *testing.T) {
	withFlag(t, &featureCleanTableAndPartitions, false)
	withFlag(t, resyncNotContinuousPartitions, false)
	for _, pipeline := range []bool{false, true} {
		for _, scenario := range []string{
			"renamed_and_recreated",
			"active_reused",
			"independent_same_name",
			"target_renamed_unverified",
			"unexpected_type",
			"retry_drop",
			"lost_drop_reply_and_reused_name",
			"case_insensitive",
		} {
			t.Run(fmt.Sprintf("pipeline=%t/%s", pipeline, scenario), func(t *testing.T) {
				withFlag(t, &featurePipelineCommit, pipeline)
				f, j, fe := ownershipFixture(t)
				destSpec := j.IDest.(*fakeE2ESpecer)
				createName := "x"
				liveName := "x"
				if scenario == "case_insensitive" {
					fe.dest.caseInsensitive = true
					createName = "X"
					liveName = "x"
				}
				spec := &lostReplySpec{fakeE2ESpecer: destSpec, lose: "rename"}
				if scenario == "case_insensitive" {
					j.IDest = &lowercaseRenameSpec{lostReplySpec: spec}
				} else {
					j.IDest = spec
				}
				f.srcMeta.tableNames[1003] = createName
				serveOwnershipBinlogs(fe, makeCreateTableBinlog(t, 102, 1003, createName))
				if err := j.sync(); err == nil || !strings.Contains(err.Error(), "unexpected EOF") {
					t.Fatalf("expected lost RENAME reply, got %v", err)
				}
				saved, _ := f.stored()
				if saved.PendingCreate == nil || len(spec.created) != 1 {
					t.Fatalf("missing published CREATE checkpoint: %+v", saved.PendingCreate)
				}
				p := *saved.PendingCreate
				publishedID := spec.created[0]
				if p.DestID != publishedID || p.Name != createName || fe.dest.exactExistsByName(p.Alias) || fe.dest.nameById(publishedID) != liveName {
					t.Fatalf("unexpected published state: pending=%+v tables=%v", p, fe.dest.snapshotTables())
				}

				// Restart after the lost RENAME reply and switch to a full sync that supersedes commit 102.
				j = f.restart(j)
				destSpec = j.IDest.(*fakeE2ESpecer)
				var independentID int64
				var restoredID int64
				snapshotTable := "w"
				if scenario == "active_reused" {
					snapshotTable = "x"
					restoredID = publishedID
				}
				f.srcMeta.tableNames[1003] = snapshotTable
				j.ISrc.(*fakeE2ESpecer).onGetAllTables = func() ([]string, error) { return []string{snapshotTable}, nil }
				fe.onGetSnapshot = func(string) (*festruct.TGetSnapshotResult_, error) {
					return makeSnapshotResp(t, 103, snapshotTable, 1003, map[string]int64{"p": 4001}), nil
				}
				fe.onRestore = func(req *rpc.RestoreSnapshotRequest) (*festruct.TRestoreSnapshotResult_, error) {
					if req.CleanTables {
						t.Fatal("unexpected CleanTables=true")
					}
					if scenario != "active_reused" {
						restoredID = fe.dest.createTable(snapshotTable)
					}
					resp := festruct.NewTRestoreSnapshotResult_()
					resp.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}
					return resp, nil
				}

				switch scenario {
				case "independent_same_name":
					fe.dest.dropByName(liveName)
					independentID = fe.dest.createTable(liveName)
				case "target_renamed_unverified":
					if err := fe.dest.rename(liveName, "moved"); err != nil {
						t.Fatal(err)
					}
					independentID = fe.dest.createTable(liveName)
				case "unexpected_type":
					j.destMeta = overrideTableTypeMeta{Metaer: j.destMeta, tableID: publishedID, tableType: record.TableTypeView}
				case "retry_drop", "lost_drop_reply_and_reused_name":
					destSpec.onDropTable = func(name string) error {
						s, _ := f.stored()
						if name != liveName || len(s.PendingCreateCleanup) != 1 || s.PendingCreateCleanup[0] != p || s.PendingCreate != nil || !s.IsDone() || s.TableMapping[1003] != restoredID {
							t.Fatalf("DROP before durable handoff: name=%s progress=%+v", name, s)
						}
						if scenario == "lost_drop_reply_and_reused_name" {
							fe.dest.dropByName(name)
						}
						return io.ErrUnexpectedEOF
					}
				}

				j.Extra.SkipBinlog = true
				j.Extra.SkipBy = SkipByFullSync
				for step := 0; step < 16 && (fe.restoreCalls == 0 || j.progress.SyncState == DBFullSync); step++ {
					if err := j.sync(); err != nil {
						t.Fatal(err)
					}
				}
				saved, _ = f.stored()
				if fe.restoreCalls != 1 || !saved.IsDone() || saved.PendingCreate != nil || saved.PrevCommitSeq != 103 || saved.TableMapping[1003] != restoredID {
					t.Fatalf("unexpected full sync result: %+v tables=%v", saved, fe.dest.snapshotTables())
				}

				switch scenario {
				case "renamed_and_recreated", "case_insensitive":
					if len(saved.PendingCreateCleanup) != 0 || fe.dest.nameById(publishedID) != "" || fe.dest.nameById(restoredID) != snapshotTable {
						t.Fatalf("published table not cleaned: cleanup=%+v tables=%v", saved.PendingCreateCleanup, fe.dest.snapshotTables())
					}
					// Restart and recreate table x on source; must succeed cleanly without conflict.
					j = f.restart(j)
					recreateSpec := &lostReplySpec{fakeE2ESpecer: j.IDest.(*fakeE2ESpecer)}
					j.IDest = recreateSpec
					serveOwnershipBinlogs(fe, makeCreateTableBinlog(t, 104, 1004, createName))
					if err := j.sync(); err != nil {
						t.Fatalf("recreate %s after cleanup failed: %v", createName, err)
					}
					saved, _ = f.stored()
					newID := saved.TableMapping[1004]
					if saved.PrevCommitSeq != 104 || len(saved.PendingCreateCleanup) != 0 || newID <= 0 || newID == publishedID ||
						fe.dest.nameById(newID) != createName || fe.dest.nameById(restoredID) != snapshotTable {
						t.Fatalf("unexpected recreate state: progress=%+v tables=%v", saved, fe.dest.snapshotTables())
					}

				case "active_reused":
					if len(saved.PendingCreateCleanup) != 0 || fe.dest.nameById(publishedID) != liveName || saved.TableMapping[1003] != publishedID {
						t.Fatalf("active reused table altered or cleanup leaked: cleanup=%+v mapping=%v tables=%v",
							saved.PendingCreateCleanup, saved.TableMapping, fe.dest.snapshotTables())
					}

				case "independent_same_name":
					if len(saved.PendingCreateCleanup) != 0 || fe.dest.nameById(independentID) != liveName || fe.dest.nameById(restoredID) != snapshotTable {
						t.Fatalf("independent table touched: cleanup=%+v tables=%v", saved.PendingCreateCleanup, fe.dest.snapshotTables())
					}

				case "target_renamed_unverified":
					if len(saved.PendingCreateCleanup) != 1 || saved.PendingCreateCleanup[0] != p ||
						fe.dest.nameById(publishedID) != "moved" || fe.dest.nameById(independentID) != liveName {
						t.Fatalf("unverified target not retained: cleanup=%+v tables=%v", saved.PendingCreateCleanup, fe.dest.snapshotTables())
					}
					// Once operator removes the moved table, retry clears the record without touching independent x.
					fe.dest.dropByName("moved")
					j = f.restart(j)
					serveOwnershipBinlogs(fe)
					if err := j.sync(); err != nil {
						t.Fatal(err)
					}
					saved, _ = f.stored()
					if len(saved.PendingCreateCleanup) != 0 || fe.dest.nameById(independentID) != liveName {
						t.Fatalf("cleanup not cleared after operator drop: cleanup=%+v tables=%v", saved.PendingCreateCleanup, fe.dest.snapshotTables())
					}

				case "unexpected_type":
					if len(saved.PendingCreateCleanup) != 1 || saved.PendingCreateCleanup[0] != p || fe.dest.nameById(publishedID) != liveName {
						t.Fatalf("unexpected-type object should be retained: cleanup=%+v tables=%v", saved.PendingCreateCleanup, fe.dest.snapshotTables())
					}

				case "retry_drop":
					if len(saved.PendingCreateCleanup) != 1 || saved.PendingCreateCleanup[0] != p || fe.dest.nameById(publishedID) != liveName {
						t.Fatalf("expected retained cleanup after DROP error: cleanup=%+v tables=%v", saved.PendingCreateCleanup, fe.dest.snapshotTables())
					}
					destSpec.onDropTable = nil
					j = f.restart(j)
					recreateSpec := &lostReplySpec{fakeE2ESpecer: j.IDest.(*fakeE2ESpecer)}
					j.IDest = recreateSpec
					serveOwnershipBinlogs(fe, makeCreateTableBinlog(t, 104, 1004, "x"))
					if err := j.sync(); err != nil {
						t.Fatalf("retry cleanup + recreate failed: %v", err)
					}
					saved, _ = f.stored()
					newID := saved.TableMapping[1004]
					if saved.PrevCommitSeq != 104 || len(saved.PendingCreateCleanup) != 0 || fe.dest.nameById(publishedID) != "" ||
						newID <= 0 || newID == publishedID || fe.dest.nameById(newID) != "x" {
						t.Fatalf("unexpected retry state: progress=%+v tables=%v", saved, fe.dest.snapshotTables())
					}

				case "lost_drop_reply_and_reused_name":
					if len(saved.PendingCreateCleanup) != 1 || saved.PendingCreateCleanup[0] != p || fe.dest.nameById(publishedID) != "" {
						t.Fatalf("expected retained cleanup after lost DROP reply: cleanup=%+v tables=%v", saved.PendingCreateCleanup, fe.dest.snapshotTables())
					}
					independentID = fe.dest.createTable(liveName)
					destSpec.onDropTable = nil
					j = f.restart(j)
					serveOwnershipBinlogs(fe)
					if err := j.sync(); err != nil {
						t.Fatal(err)
					}
					saved, _ = f.stored()
					if len(saved.PendingCreateCleanup) != 0 || fe.dest.nameById(independentID) != liveName {
						t.Fatalf("independent table dropped on lost-reply retry: cleanup=%+v tables=%v", saved.PendingCreateCleanup, fe.dest.snapshotTables())
					}
				}
			})
		}
	}
}

func TestPublishedCreateCleanupAfterPartialSyncTakeover(t *testing.T) {
	withFlag(t, resyncNotContinuousPartitions, false)
	for _, pipeline := range []bool{false, true} {
		for _, scenario := range []string{"renamed_and_recreated", "active_reused"} {
			t.Run(fmt.Sprintf("pipeline=%t/%s", pipeline, scenario), func(t *testing.T) {
				withFlag(t, &featurePipelineCommit, pipeline)
				f, j, fe := ownershipFixture(t)
				spec := &lostReplySpec{fakeE2ESpecer: j.IDest.(*fakeE2ESpecer), lose: "rename"}
				j.IDest = spec
				f.srcMeta.tableNames[1003] = "x"
				bCreate := makeCreateTableBinlog(t, 102, 1003, "x")
				bRename := makeRenameTableBinlog(t, 103, 1003, "x", "w")
				bRecreate := makeCreateTableBinlog(t, 104, 1004, "x")
				serveOwnershipBinlogs(fe, bCreate, bRename, bRecreate)
				if err := j.sync(); err == nil || !strings.Contains(err.Error(), "unexpected EOF") {
					t.Fatalf("expected lost RENAME reply, got %v", err)
				}
				j = f.restart(j)
				if j.progress.PendingCreate == nil || len(spec.created) != 1 {
					t.Fatalf("missing published CREATE checkpoint: %+v", j.progress.PendingCreate)
				}
				publishedID := spec.created[0]
				if j.progress.PendingCreate.DestID != publishedID || fe.dest.nameById(publishedID) != "x" {
					t.Fatalf("unexpected published state: %+v tables=%v", j.progress.PendingCreate, fe.dest.snapshotTables())
				}

				if scenario == "renamed_and_recreated" {
					// Source renamed x -> w; whole-table partial sync restores w at seq 103.
					f.srcMeta.tableNames[1003] = "w"
					j.srcMeta = skipSourceMeta{j.srcMeta}
					if err := j.SkipBinlog(SkipBinlogParams{SkipBy: SkipByPartialSync, SkipTable: "w", SkipTableId: 1003}); err != nil {
						t.Fatal(err)
					}
					j.consumeInterruptSignals()
					for i := 0; i < 2 && j.isIncrementalSync(); i++ {
						if err := j.sync(); err != nil {
							t.Fatal(err)
						}
					}
					j = restartBeforePartialSwap(t, f, j, fe, "w", 103)
					if err := j.sync(); err != nil {
						t.Fatal(err)
					}
					saved, _ := f.stored()
					restoredW := saved.TableMapping[1003]
					if saved.PendingCreate != nil || len(saved.PendingCreateCleanup) != 0 ||
						restoredW <= 0 || restoredW == publishedID ||
						fe.dest.nameById(restoredW) != "w" || fe.dest.nameById(publishedID) != "" {
						t.Fatalf("partial sync takeover did not clean published x: progress=%+v tables=%v", saved, fe.dest.snapshotTables())
					}
					// Restart and advance past covered 102/103 to recreate x (src 1004, seq 104).
					j = f.restart(j)
					j.IDest = &lostReplySpec{fakeE2ESpecer: j.IDest.(*fakeE2ESpecer)}
					for step := 0; step < 8 && j.progress.PrevCommitSeq < 104; step++ {
						if err := j.sync(); err != nil {
							t.Fatalf("step %d: %v", step, err)
						}
					}
					saved, _ = f.stored()
					newX := saved.TableMapping[1004]
					if saved.PrevCommitSeq != 104 || len(saved.PendingCreateCleanup) != 0 ||
						saved.TableMapping[1003] != restoredW || newX <= 0 || newX == publishedID ||
						fe.dest.nameById(restoredW) != "w" || fe.dest.nameById(newX) != "x" {
						t.Fatalf("after recreate: progress=%+v tables=%v", saved, fe.dest.snapshotTables())
					}
					return
				}

				// active_reused: whole-table partial sync without replace alias reuses published 20/x.
				fe.onGetSnapshot = func(string) (*festruct.TGetSnapshotResult_, error) {
					return makeSnapshotResp(t, 102, "x", 1003, map[string]int64{"p": 4003}), nil
				}
				fe.onRestore = func(req *rpc.RestoreSnapshotRequest) (*festruct.TRestoreSnapshotResult_, error) {
					if len(req.TableRefs) != 0 {
						t.Fatalf("expected non-aliased partial restore, got %v", req.TableRefs)
					}
					resp := festruct.NewTRestoreSnapshotResult_()
					resp.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}
					return resp, nil
				}
				if err := j.NewPartialSnapshot(1003, "x", nil, false, false); err != nil {
					t.Fatal(err)
				}
				for step := 0; step < 12 && j.progress.SyncState == DBPartialSync; step++ {
					if err := j.sync(); err != nil {
						t.Fatal(err)
					}
				}
				saved, _ := f.stored()
				if saved.PendingCreate != nil || len(saved.PendingCreateCleanup) != 0 ||
					saved.TableMapping[1003] != publishedID || fe.dest.nameById(publishedID) != "x" {
					t.Fatalf("active reused published table damaged: progress=%+v tables=%v", saved, fe.dest.snapshotTables())
				}
			})
		}
	}
}
