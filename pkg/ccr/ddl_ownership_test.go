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
	"strings"
	"testing"

	"github.com/selectdb/ccr_syncer/pkg/ccr/record"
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
							if err == nil || !strings.Contains(err.Error(), "unmanaged target") || fe.dest.nameById(independent) != "x" || j.progress.TableMapping[1003] != 0 || fe.restoreCalls != 0 {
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
