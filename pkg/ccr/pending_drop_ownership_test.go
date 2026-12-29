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
	"sync"
	"testing"

	"github.com/selectdb/ccr_syncer/pkg/ccr/base"
	"github.com/selectdb/ccr_syncer/pkg/ccr/record"
	"github.com/selectdb/ccr_syncer/pkg/rpc"
	festruct "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/frontendservice"
	tstatus "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/status"
	"github.com/stretchr/testify/require"
)

type typedDestMeta struct {
	Metaer
	mu              sync.Mutex
	typeOverrides   map[int64]string
	extraTables     map[int64]*TableMeta
	caseInsensitive bool
}

func (m *typedDestMeta) IsTableNameCaseInsensitive() (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.caseInsensitive {
		return true, nil
	}
	if checker, ok := m.Metaer.(tableNameCaseChecker); ok {
		return checker.IsTableNameCaseInsensitive()
	}
	return false, nil
}

func (m *typedDestMeta) setType(id int64, tableType string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.typeOverrides == nil {
		m.typeOverrides = make(map[int64]string)
	}
	m.typeOverrides[id] = tableType
}

func (m *typedDestMeta) setExtraTable(id int64, name, tableType string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.extraTables == nil {
		m.extraTables = make(map[int64]*TableMeta)
	}
	m.extraTables[id] = &TableMeta{Id: id, Name: name, Type: tableType}
}

func (m *typedDestMeta) GetTables() (map[int64]*TableMeta, error) {
	tables, err := m.Metaer.GetTables()
	if err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for id, tableType := range m.typeOverrides {
		if tbl := tables[id]; tbl != nil {
			tbl.Type = tableType
		}
	}
	for id, tbl := range m.extraTables {
		cp := *tbl
		tables[id] = &cp
	}
	return tables, nil
}

type recordingDropSpec struct {
	*fakeE2ESpecer
	mu             sync.Mutex
	droppedTables  []string
	droppedViews   []string
	loseReplyFor   string
	dropTableErrFn func(name string) error
	dropViewErrFn  func(name string) error
}

func (s *recordingDropSpec) DropTable(name string, force bool) error {
	s.mu.Lock()
	s.droppedTables = append(s.droppedTables, name)
	errFn := s.dropTableErrFn
	loseFor := s.loseReplyFor
	if loseFor == name {
		s.loseReplyFor = ""
	}
	s.mu.Unlock()

	if errFn != nil {
		if err := errFn(name); err != nil {
			return err
		}
	}
	if err := s.fakeE2ESpecer.DropTable(name, force); err != nil {
		return err
	}
	if loseFor == name {
		return io.ErrUnexpectedEOF
	}
	return nil
}

func (s *recordingDropSpec) DropView(name string) error {
	s.mu.Lock()
	s.droppedViews = append(s.droppedViews, name)
	errFn := s.dropViewErrFn
	loseFor := s.loseReplyFor
	if loseFor == name {
		s.loseReplyFor = ""
	}
	s.mu.Unlock()

	if errFn != nil {
		if err := errFn(name); err != nil {
			return err
		}
	}
	s.dest.dropByName(name)
	if loseFor == name {
		return io.ErrUnexpectedEOF
	}
	return nil
}

func (s *recordingDropSpec) snapshotDrops() ([]string, []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t := append([]string(nil), s.droppedTables...)
	v := append([]string(nil), s.droppedViews...)
	return t, v
}

func pendingDropIds(entries []PendingDropDestTable) []int64 {
	ids := make([]int64, 0, len(entries))
	for _, entry := range entries {
		ids = append(ids, entry.DestTableId)
	}
	return ids
}

// Issue #84 scenario 1: an externally renamed managed table (2001: "t" -> "keep")
// must NOT be queued into PendingDropDestTables when REPLACE falls back to full sync,
// while legitimately managed obsolete objects (both OLAP tables and VIEWs) are still
// cleaned up and unrelated independent objects remain untouched.
func TestPendingDropPreEnqueueExternalRenameProtected(t *testing.T) {
	withFlag(t, resyncNotContinuousPartitions, false)
	withFlag(t, &featureCleanTableAndPartitions, false)

	for _, pipeline := range []bool{false, true} {
		for _, retainedType := range []string{record.TableTypeOlap, record.TableTypeView} {
			for _, trigger := range []string{"retained_replace", "unknown_outcome"} {
				name := fmt.Sprintf("pipeline=%t/retained=%s/trigger=%s", pipeline, retainedType, trigger)
				t.Run(name, func(t *testing.T) {
					withFlag(t, &featurePipelineCommit, pipeline)
					f, j, fe := ownershipFixture(t)
					dest := fe.dest
					indepId := dest.createTable("indep")

					j.progress.RetainedManagedDestTables = map[int64]string{9001: "v"}
					j.progress.CommitSeq = 103
					j.progress.PrevCommitSeq = 103
					j.progress.Persist()

					// External DDL renames mapped table 2001 ("t" -> "keep") BEFORE fallback enqueue.
					require.NoError(t, dest.rename("t", "keep"))

					spec := &recordingDropSpec{fakeE2ESpecer: j.IDest.(*fakeE2ESpecer)}
					metaWrap := &typedDestMeta{Metaer: j.destMeta}
					metaWrap.setType(9001, retainedType)
					attach := func(job *Job) {
						metaWrap.Metaer = job.destMeta
						job.destMeta = metaWrap
						spec.fakeE2ESpecer = job.IDest.(*fakeE2ESpecer)
						job.IDest = spec
					}
					attach(j)

					serveOwnershipBinlogs(fe, makeReplaceTableBinlog(t, 104, 1001, "v", 1002, "u", false))
					if trigger == "unknown_outcome" {
						j.progress.StartHandle(104)
						j = f.restart(j)
						attach(j)
						require.NoError(t, j.runSyncRound())
						require.EqualValues(t, 104, j.progress.UnknownCommitSeq)
					}

					require.NoError(t, j.runSyncRound())
					require.Equal(t, DBFullSync, j.progress.SyncState)
					require.True(t, j.progress.GuardReplaceRestore)

					// 2001 ("keep") deviated from recorded managed name "t" and must NOT be queued.
					require.NotContains(t, pendingDropIds(j.progress.PendingDropDestTables), int64(2001))
					require.Contains(t, j.progress.PendingDropDestTables, PendingDropDestTable{DestTableId: 9001, DestTableName: "v"})
					require.Contains(t, j.progress.PendingDropDestTables, PendingDropDestTable{DestTableId: 2002, DestTableName: "u"})
					require.Equal(t, retainedType, j.progress.PendingDropDestTableTypes[9001])
					require.Equal(t, record.TableTypeOlap, j.progress.PendingDropDestTableTypes[2002])

					// Restart before full sync completes to verify durability of pending drops & types.
					j = f.restart(j)
					attach(j)
					require.NotContains(t, pendingDropIds(j.progress.PendingDropDestTables), int64(2001))
					require.Equal(t, retainedType, j.progress.PendingDropDestTableTypes[9001])

					f.srcMeta.tableNames[1002] = "w"
					fe.onGetSnapshot = func(string) (*festruct.TGetSnapshotResult_, error) {
						return makeSnapshotResp(t, 105, "w", 1002, nil), nil
					}
					var restored int64
					fe.onRestore = func(req *rpc.RestoreSnapshotRequest) (*festruct.TRestoreSnapshotResult_, error) {
						require.False(t, req.CleanTables)
						restored = dest.createTable("w")
						resp := festruct.NewTRestoreSnapshotResult_()
						resp.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}
						return resp, nil
					}

					for step := 0; step < 12 && j.progress.SyncState == DBFullSync; step++ {
						require.NoError(t, j.runSyncRound())
					}
					require.Equal(t, DBTablesIncrementalSync, j.progress.SyncState)
					require.Zero(t, j.Status().ConsecutiveFailures)

					// Externally renamed 2001:"keep" and unrelated independent table must survive.
					require.Equal(t, "keep", dest.nameById(2001))
					require.Equal(t, "indep", dest.nameById(indepId))
					require.Equal(t, "w", dest.nameById(restored))
					// Legitimate obsolete managed objects 2002:"u" and 9001:"v" must be cleaned.
					require.Empty(t, dest.nameById(2002))
					require.Empty(t, dest.nameById(9001))

					droppedTables, droppedViews := spec.snapshotDrops()
					require.NotContains(t, droppedTables, "keep")
					require.NotContains(t, droppedViews, "keep")
					require.Contains(t, droppedTables, "u")
					if retainedType == record.TableTypeView {
						require.Contains(t, droppedViews, "v")
						require.NotContains(t, droppedTables, "v")
					} else {
						require.Contains(t, droppedTables, "v")
						require.NotContains(t, droppedViews, "v")
					}

					stored, _ := f.stored()
					require.Empty(t, stored.PendingDropDestTables)
					require.Empty(t, stored.PendingDropDestTableTypes)
					require.Empty(t, stored.RetainedManagedDestTables)
					require.Equal(t, restored, stored.TableMapping[1002])
				})
			}
		}
	}
}

// Missing recorded expected name in TableNameMapping (e.g. legacy checkpoint) must
// never blindly queue a live table by ID alone.
func TestPendingDropMissingExpectedNameSkipped(t *testing.T) {
	_, j, fe := ownershipFixture(t)
	delete(j.progress.TableNameMapping, 1001)

	require.NoError(t, j.recordPendingDropDestTableBySrcId(1001))
	require.Empty(t, j.progress.PendingDropDestTables)
	require.Empty(t, j.progress.PendingDropDestTableTypes)
	require.Equal(t, "t", fe.dest.nameById(2001))
}

// If a third-party mapped table was externally renamed onto a conflict target name,
// partial sync must not treat it as an unrenamed managed collision or queue it for drop.
func TestPendingDropExternallyRenamedConflictTargetBlocked(t *testing.T) {
	withFlag(t, &featureCleanTableAndPartitions, false)
	f, j, fe := ownershipFixture(t)
	dest := fe.dest
	dest.dropByName("v")
	// External DDL renames managed table 2002 ("u" -> "v"), deviating from TableNameMapping[1002]="u".
	require.NoError(t, dest.rename("u", "v"))

	f.srcMeta.tableNames[1001] = "v"
	src := j.ISrc.(*fakeE2ESpecer)
	src.onCreatePart = func(string, string, []string) error { return base.ErrBackupTableNotFound }

	require.NoError(t, j.NewPartialSnapshot(1001, "t", []string{"p1"}, false, false))
	err := j.sync()
	require.Error(t, err)
	require.True(t, errors.Is(err, errManualIntervention))
	require.NotEqual(t, DBFullSync, j.progress.SyncState)
	require.Empty(t, j.progress.PendingDropDestTables)
	require.Equal(t, "v", dest.nameById(2002))
	require.Equal(t, "t", dest.nameById(2001))
}

// Issue #84 scenario 2 & acceptance matrix:
// Verify pre-drop (id, name, type) + name-uniqueness checks protect against:
//   - post-enqueue rename + same-name replacement with a new ID of the same type;
//   - lost DROP reply followed by same-name replacement with a new ID of the same type;
//   - object type drift (OLAP <-> VIEW) across restart;
//   - same-name collision with another object ID under case-insensitive rules;
//   - active mapping reuse;
//   - and still clean up legitimate obsolete OLAP tables and VIEWs under no interference.
func TestPendingDropPreDropProtectionMatrix(t *testing.T) {
	withFlag(t, resyncNotContinuousPartitions, false)
	withFlag(t, &featureCleanTableAndPartitions, false)

	scenarios := []string{
		"no_interference",
		"rename_and_replace_same_type",
		"lost_reply_and_replace_same_type",
		"type_drift",
		"case_insensitive_collision",
		"active_mapping_reuse",
	}

	for _, pipeline := range []bool{false, true} {
		for _, objType := range []string{record.TableTypeOlap, record.TableTypeView} {
			for _, scenario := range scenarios {
				name := fmt.Sprintf("pipeline=%t/type=%s/%s", pipeline, objType, scenario)
				t.Run(name, func(t *testing.T) {
					withFlag(t, &featurePipelineCommit, pipeline)
					f, j, fe := ownershipFixture(t)
					dest := fe.dest
					indepId := dest.createTable("indep")

					j.progress.RetainedManagedDestTables = map[int64]string{9001: "v"}
					j.progress.CommitSeq = 103
					j.progress.PrevCommitSeq = 103
					j.progress.Persist()

					spec := &recordingDropSpec{fakeE2ESpecer: j.IDest.(*fakeE2ESpecer)}
					metaWrap := &typedDestMeta{Metaer: j.destMeta}
					metaWrap.setType(9001, objType)
					attach := func(job *Job) {
						metaWrap.Metaer = job.destMeta
						job.destMeta = metaWrap
						spec.fakeE2ESpecer = job.IDest.(*fakeE2ESpecer)
						job.IDest = spec
					}
					attach(j)

					serveOwnershipBinlogs(fe, makeReplaceTableBinlog(t, 104, 1001, "v", 1002, "u", false))
					require.NoError(t, j.runSyncRound())
					require.Equal(t, DBFullSync, j.progress.SyncState)
					require.Contains(t, j.progress.PendingDropDestTables, PendingDropDestTable{DestTableId: 9001, DestTableName: "v"})
					require.Equal(t, objType, j.progress.PendingDropDestTableTypes[9001])

					j = f.restart(j)
					attach(j)

					f.srcMeta.tableNames[1002] = "w"
					fe.onGetSnapshot = func(string) (*festruct.TGetSnapshotResult_, error) {
						r := makeSnapshotResp(t, 105, "w", 1002, nil)
						if scenario == "active_mapping_reuse" {
							if objType == record.TableTypeView {
								r.JobInfo = []byte(`{"backup_objects":{"w":{"id":1002,"partitions":{}}},"new_backup_objects":{"views":[{"id":1004,"name":"v"}]},"table_commit_seq_map":{"1002":105}}`)
							} else {
								r.JobInfo = []byte(`{"backup_objects":{"w":{"id":1002,"partitions":{}},"v":{"id":1004,"partitions":{}}},"new_backup_objects":{"views":[]},"table_commit_seq_map":{"1002":105,"1004":105}}`)
							}
						}
						return r, nil
					}
					var restored int64
					fe.onRestore = func(req *rpc.RestoreSnapshotRequest) (*festruct.TRestoreSnapshotResult_, error) {
						require.False(t, req.CleanTables)
						restored = dest.createTable("w")
						resp := festruct.NewTRestoreSnapshotResult_()
						resp.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}
						return resp, nil
					}

					for step := 0; step < 12 && j.progress.SubSyncState != WaitRestoreDone; step++ {
						require.NoError(t, j.runSyncRound())
					}
					require.Equal(t, WaitRestoreDone, j.progress.SubSyncState)
					require.Positive(t, restored)

					var replacementId int64
					switch scenario {
					case "rename_and_replace_same_type":
						// External DDL renames 9001 ("v" -> "keep") and creates a new same-type object "v".
						require.NoError(t, dest.rename("v", "keep"))
						replacementId = dest.createTable("v")
						metaWrap.setType(replacementId, objType)
					case "lost_reply_and_replace_same_type":
						spec.mu.Lock()
						spec.loseReplyFor = "v"
						spec.mu.Unlock()

						require.NoError(t, j.runSyncRound())
						require.EqualValues(t, 1, j.Status().ConsecutiveFailures)
						require.Contains(t, j.Status().LastError, io.ErrUnexpectedEOF.Error())
						require.Empty(t, dest.nameById(9001))

						// External DDL creates a new same-type object with name "v" before retry.
						replacementId = dest.createTable("v")
						metaWrap.setType(replacementId, objType)

						j = f.restart(j)
						attach(j)
					case "type_drift":
						drifted := record.TableTypeOlap
						if objType == record.TableTypeOlap {
							drifted = record.TableTypeView
						}
						metaWrap.setType(9001, drifted)
					case "case_insensitive_collision":
						metaWrap.mu.Lock()
						metaWrap.caseInsensitive = true
						metaWrap.mu.Unlock()
						metaWrap.setExtraTable(30001, "V", objType)
					}

					require.NoError(t, j.runSyncRound())
					require.Zero(t, j.Status().ConsecutiveFailures)

					stored, _ := f.stored()
					require.Equal(t, DBTablesIncrementalSync, stored.SyncState)
					require.Empty(t, stored.PendingDropDestTables)
					require.Empty(t, stored.PendingDropDestTableTypes)
					require.Equal(t, restored, stored.TableMapping[1002])
					require.Equal(t, "w", dest.nameById(restored))
					require.Equal(t, "indep", dest.nameById(indepId))
					// Legitimate obsolete managed tables 2001:"t" and 2002:"u" are cleaned up.
					require.Empty(t, dest.nameById(2001))
					require.Empty(t, dest.nameById(2002))

					droppedTables, droppedViews := spec.snapshotDrops()
					switch scenario {
					case "no_interference":
						require.Empty(t, dest.nameById(9001))
						if objType == record.TableTypeView {
							require.Contains(t, droppedViews, "v")
							require.NotContains(t, droppedTables, "v")
						} else {
							require.Contains(t, droppedTables, "v")
							require.NotContains(t, droppedViews, "v")
						}
					case "rename_and_replace_same_type":
						require.Equal(t, "keep", dest.nameById(9001))
						require.Equal(t, "v", dest.nameById(replacementId))
						require.NotEqual(t, int64(9001), replacementId)
						require.NotContains(t, droppedTables, "v")
						require.NotContains(t, droppedViews, "v")
						require.NotContains(t, droppedTables, "keep")
						require.NotContains(t, droppedViews, "keep")
					case "lost_reply_and_replace_same_type":
						require.Empty(t, dest.nameById(9001))
						require.Equal(t, "v", dest.nameById(replacementId))
						require.NotEqual(t, int64(9001), replacementId)
						if objType == record.TableTypeView {
							require.Equal(t, 1, countString(droppedViews, "v"))
							require.NotContains(t, droppedTables, "v")
						} else {
							require.Equal(t, 1, countString(droppedTables, "v"))
							require.NotContains(t, droppedViews, "v")
						}
					case "type_drift", "case_insensitive_collision":
						require.Equal(t, "v", dest.nameById(9001))
						require.NotContains(t, droppedTables, "v")
						require.NotContains(t, droppedViews, "v")
					case "active_mapping_reuse":
						require.Equal(t, "v", dest.nameById(9001))
						require.EqualValues(t, 9001, stored.TableMapping[1004])
						require.NotContains(t, droppedTables, "v")
						require.NotContains(t, droppedViews, "v")
					}
				})
			}
		}
	}
}

func countString(items []string, target string) int {
	n := 0
	for _, item := range items {
		if item == target {
			n++
		}
	}
	return n
}
