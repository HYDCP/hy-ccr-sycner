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
	"sync"
	"testing"
	"time"

	"github.com/selectdb/ccr_syncer/pkg/ccr/record"
	festruct "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/frontendservice"
	tstatus "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/status"
	"github.com/selectdb/ccr_syncer/pkg/xerror"
	"github.com/stretchr/testify/require"
)

type schemaChangeCleanupMeta struct {
	Metaer
	mu    sync.Mutex
	types map[int64]string
}

func (m *schemaChangeCleanupMeta) setType(id int64, typ string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.types == nil {
		m.types = make(map[int64]string)
	}
	m.types[id] = typ
}

func (m *schemaChangeCleanupMeta) GetTables() (map[int64]*TableMeta, error) {
	tables, err := m.Metaer.GetTables()
	if err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for id, tbl := range tables {
		if typ, ok := m.types[id]; ok {
			tbl.Type = typ
		} else if tbl.Type == "" {
			tbl.Type = record.TableTypeOlap
		}
	}
	return tables, nil
}

type schemaChangeCleanupSpec struct {
	*fakeE2ESpecer
	mu             sync.Mutex
	getViewsCalls  int
	dropViewCalls  []string
	dropTableCalls []string

	onGetViews  func(tableName string) ([]string, error)
	onDropView  func(viewName string) error
	onDropTable func(tableName string, force bool) error
}

func (s *schemaChangeCleanupSpec) GetAllViewsFromTable(tableName string) ([]string, error) {
	s.mu.Lock()
	s.getViewsCalls++
	fn := s.onGetViews
	s.mu.Unlock()
	if fn != nil {
		return fn(tableName)
	}
	return nil, nil
}

func (s *schemaChangeCleanupSpec) DropView(viewName string) error {
	s.mu.Lock()
	s.dropViewCalls = append(s.dropViewCalls, viewName)
	fn := s.onDropView
	s.mu.Unlock()
	if fn != nil {
		return fn(viewName)
	}
	s.dest.dropByName(viewName)
	return nil
}

func (s *schemaChangeCleanupSpec) DropTable(tableName string, force bool) error {
	s.mu.Lock()
	s.dropTableCalls = append(s.dropTableCalls, tableName)
	fn := s.onDropTable
	s.mu.Unlock()
	if fn != nil {
		return fn(tableName, force)
	}
	s.dest.dropByName(tableName)
	return nil
}

func (s *schemaChangeCleanupSpec) stats() (getViews int, dropViews []string, dropTables []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.getViewsCalls, append([]string(nil), s.dropViewCalls...), append([]string(nil), s.dropTableCalls...)
}

func makeSchemaChangeAlterBinlog(t *testing.T, commitSeq, tableId int64, tableName, state string) *festruct.TBinlog {
	t.Helper()
	raw, err := json.Marshal(&record.AlterJobV2{
		Type:      record.ALTER_JOB_SCHEMA_CHANGE,
		DbId:      100,
		TableId:   tableId,
		TableName: tableName,
		JobId:     8001,
		JobState:  state,
		ShadowIndexes: map[int64]int64{
			5001: 4001,
		},
	})
	require.NoError(t, err)
	data := string(raw)
	typ := festruct.TBinlogType_ALTER_JOB
	return &festruct.TBinlog{
		CommitSeq: &commitSeq,
		Type:      &typ,
		Data:      &data,
	}
}

func newSchemaChangeCleanupFixture(t *testing.T, syncType SyncType) (*resyncFixture, *Job, *fakeE2EFeRpc, *schemaChangeCleanupSpec, *schemaChangeCleanupMeta) {
	t.Helper()
	f := newResyncFixture(t)
	dest := newFakeDestCluster(map[int64]string{
		2001: "t",
		9001: "v1",
		9002: "v2",
	})
	dest.nextTableId = 10001
	fe := &fakeE2EFeRpc{
		fakeReviewFeRpc: &fakeReviewFeRpc{fakeResyncFeRpc: f.fe, nextTxnId: 500},
		dest:            dest,
	}
	baseDestMeta := &fakeE2EMeta{fakeResyncMeta: f.destMeta, dest: dest}
	destMeta := &schemaChangeCleanupMeta{
		Metaer: baseDestMeta,
		types: map[int64]string{
			2001: record.TableTypeOlap,
			9001: record.TableTypeView,
			9002: record.TableTypeView,
		},
	}
	spec := &schemaChangeCleanupSpec{
		fakeE2ESpecer: &fakeE2ESpecer{dest: dest},
	}
	f.factory = NewFactory(
		&fakeE2ERpcFactory{fe: fe},
		&fakeE2EMetaFactory{src: &fakeE2EMeta{fakeResyncMeta: f.srcMeta}, dest: baseDestMeta},
		&fakeE2ESpecerFactory{src: &fakeE2ESpecer{isSrc: true}, dest: spec.fakeE2ESpecer},
		&fakeReviewThriftMetaFactory{env: f.env},
	)

	var j *Job
	if syncType == TableSync {
		j = f.newJob(TableSync, "t", "t", nil)
		j.Src.TableId = 1001
		j.Dest.TableId = 2001
	} else {
		j = f.newJob(DBSync, "", "", nil)
		j.progress.TableMapping = map[int64]int64{1001: 2001}
		j.progress.TableNameMapping = map[int64]string{1001: "t"}
	}
	j.IDest = spec
	j.destMeta = destMeta
	j.progress.CommitSeq = 101
	j.progress.PrevCommitSeq = 101
	j.progress.Persist()
	jobJSON, err := json.Marshal(j)
	require.NoError(t, err)
	require.NoError(t, f.db.AddJob(j.Name, string(jobJSON), "127.0.0.1:9190"))
	return f, j, fe, spec, destMeta
}

func serveSingleAlterJobBinlog(fe *fakeE2EFeRpc, binlog *festruct.TBinlog) {
	fe.onGetBinlog = func(prev int64) (*festruct.TGetBinlogResult_, error) {
		r := festruct.NewTGetBinlogResult_()
		r.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}
		if prev < binlog.GetCommitSeq() {
			r.Binlogs = []*festruct.TBinlog{binlog}
		} else {
			r.Status.StatusCode = tstatus.TStatusCode_BINLOG_TOO_NEW_COMMIT_SEQ
		}
		return r, nil
	}
}

func TestSchemaChangeCleanupReturnsErrorWithoutSpinning(t *testing.T) {
	withFlag(t, &FeatureSchemaChangePartialSync, false)
	withFlag(t, &featureSeperatedHandles, false)

	for _, pipeline := range []bool{false, true} {
		for _, failStage := range []string{"get_views", "drop_view", "drop_table"} {
			t.Run(fmt.Sprintf("pipeline=%t/stage=%s", pipeline, failStage), func(t *testing.T) {
				withFlag(t, &featurePipelineCommit, pipeline)
				f, j, fe, spec, _ := newSchemaChangeCleanupFixture(t, DBSync)

				boom := errors.New("injected FE failure: " + failStage)
				switch failStage {
				case "get_views":
					spec.onGetViews = func(string) ([]string, error) {
						return nil, boom
					}
				case "drop_view":
					spec.onGetViews = func(string) ([]string, error) {
						return []string{"`v1`", "`v2`"}, nil
					}
					spec.onDropView = func(viewName string) error {
						return boom
					}
				case "drop_table":
					spec.onGetViews = func(string) ([]string, error) {
						return []string{"`v1`"}, nil
					}
					spec.onDropTable = func(string, bool) error {
						return boom
					}
				}

				serveSingleAlterJobBinlog(fe, makeSchemaChangeAlterBinlog(t, 102, 1001, "t", record.ALTER_JOB_STATE_FINISHED))

				err := j.sync()
				require.Error(t, err)
				require.ErrorIs(t, err, boom)
				require.True(t, xerror.IsCategory(err, xerror.Normal), "cleanup error must be xerror.Normal so handleError does not auto-snapshot")

				getViews, dropViews, dropTables := spec.stats()
				switch failStage {
				case "get_views":
					require.Equal(t, 1, getViews)
					require.Empty(t, dropViews)
					require.Empty(t, dropTables)
				case "drop_view":
					require.Equal(t, 1, getViews)
					require.Equal(t, []string{"v1"}, dropViews)
					require.Empty(t, dropTables)
				case "drop_table":
					require.Equal(t, 1, getViews)
					require.Equal(t, []string{"v1"}, dropViews)
					require.Equal(t, []string{"t"}, dropTables)
				}

				// The lock was released and progress did not advance or switch to full sync.
				stored, _ := f.stored()
				require.EqualValues(t, 101, stored.PrevCommitSeq)
				require.Equal(t, DBIncrementalSync, stored.SyncState)
				require.NotNil(t, stored.PendingSchemaChangeCleanup)

				// Pause and Delete must acquire lock / finish promptly without hanging.
				pauseDone := make(chan error, 1)
				go func() {
					pauseDone <- j.Pause()
				}()
				select {
				case pauseErr := <-pauseDone:
					require.NoError(t, pauseErr)
				case <-time.After(2 * time.Second):
					t.Fatal("Pause timed out waiting for job lock")
				}
				require.Equal(t, JobPaused, j.getJobState())

				j.Delete()
				require.True(t, j.IsDeleted())
			})
		}
	}
}

func TestSchemaChangeCleanupCancelAndStop(t *testing.T) {
	withFlag(t, &FeatureSchemaChangePartialSync, false)
	withFlag(t, &featureSeperatedHandles, false)

	for _, mode := range []string{"ctx_cancel", "stop_chan", "deleted", "pause_interrupt"} {
		t.Run(mode, func(t *testing.T) {
			_, j, _, spec, _ := newSchemaChangeCleanupFixture(t, DBSync)
			j.progress.CommitSeq = 102

			spec.onGetViews = func(string) ([]string, error) {
				return []string{"`v1`", "`v2`"}, nil
			}
			spec.onDropView = func(viewName string) error {
				spec.dest.dropByName(viewName)
				if viewName == "v1" {
					switch mode {
					case "ctx_cancel":
						j.cancel()
					case "stop_chan":
						j.Stop()
					case "deleted":
						j.isDeleted.Store(true)
					case "pause_interrupt":
						j.raiseInterruptSignal()
					}
				}
				return nil
			}

			alterJob := &record.AlterJobV2{
				Type:      record.ALTER_JOB_SCHEMA_CHANGE,
				DbId:      100,
				TableId:   1001,
				TableName: "t",
				JobId:     8001,
				JobState:  record.ALTER_JOB_STATE_FINISHED,
			}

			err := j.HandleSchemaChange(alterJob)
			require.ErrorIs(t, err, context.Canceled)

			getViews, dropViews, dropTables := spec.stats()
			require.Equal(t, 1, getViews)
			require.Equal(t, []string{"v1"}, dropViews, "must stop before dropping v2 after cancellation")
			require.Empty(t, dropTables, "must not drop table after cancellation")
			require.Equal(t, DBIncrementalSync, j.progress.SyncState)
			require.EqualValues(t, 101, j.progress.PrevCommitSeq)
			require.NotNil(t, j.progress.PendingSchemaChangeCleanup)
			require.True(t, j.progress.PendingSchemaChangeCleanup.ViewsResolved)
			require.Len(t, j.progress.PendingSchemaChangeCleanup.PendingViews, 1)
			require.Equal(t, "v2", j.progress.PendingSchemaChangeCleanup.PendingViews[0].ViewName)
		})
	}
}

func TestSchemaChangeCleanupPartialProgressAndLostReply(t *testing.T) {
	withFlag(t, &FeatureSchemaChangePartialSync, false)
	withFlag(t, &featureSeperatedHandles, false)

	scenarios := []struct {
		name     string
		syncType SyncType
		pipeline bool
	}{
		{name: "partial_views_restart", syncType: DBSync, pipeline: false},
		{name: "partial_views_restart", syncType: DBSync, pipeline: true},
		{name: "lost_view_reply_reused_name", syncType: DBSync, pipeline: false},
		{name: "lost_view_reply_reused_name", syncType: DBSync, pipeline: true},
		{name: "lost_table_reply_reused_name", syncType: DBSync, pipeline: false},
		{name: "lost_table_reply_reused_name", syncType: DBSync, pipeline: true},
		{name: "lost_table_reply_reused_name", syncType: TableSync, pipeline: false},
	}

	for _, sc := range scenarios {
		t.Run(fmt.Sprintf("%s/%s/pipeline=%t", sc.name, sc.syncType, sc.pipeline), func(t *testing.T) {
			withFlag(t, &featurePipelineCommit, sc.pipeline)
			f, j, fe, spec, destMeta := newSchemaChangeCleanupFixture(t, sc.syncType)

			spec.onGetViews = func(string) ([]string, error) {
				return []string{"`v1`", "`v2`"}, nil
			}

			failOnce := true
			switch sc.name {
			case "partial_views_restart":
				spec.onDropView = func(viewName string) error {
					if viewName == "v2" && failOnce {
						failOnce = false
						return io.ErrUnexpectedEOF
					}
					spec.dest.dropByName(viewName)
					return nil
				}
			case "lost_view_reply_reused_name":
				spec.onDropView = func(viewName string) error {
					spec.dest.dropByName(viewName)
					if viewName == "v1" && failOnce {
						failOnce = false
						return io.ErrUnexpectedEOF
					}
					return nil
				}
			case "lost_table_reply_reused_name":
				spec.onDropTable = func(tableName string, _ bool) error {
					spec.dest.dropByName(tableName)
					if failOnce {
						failOnce = false
						return io.ErrUnexpectedEOF
					}
					return nil
				}
			}

			serveSingleAlterJobBinlog(fe, makeSchemaChangeAlterBinlog(t, 102, 1001, "t", record.ALTER_JOB_STATE_FINISHED))

			// First round fails mid-cleanup and releases lock without advancing PrevCommitSeq.
			require.NoError(t, j.runSyncRound())
			require.EqualValues(t, 1, j.Status().ConsecutiveFailures)
			stored, _ := f.stored()
			require.EqualValues(t, 101, stored.PrevCommitSeq)
			require.NotNil(t, stored.PendingSchemaChangeCleanup)

			// Simulate a same-named replacement object created while the syncer is restarting.
			var replacementId int64
			switch sc.name {
			case "partial_views_restart":
				replacementId = fe.dest.createTable("v1")
				destMeta.setType(replacementId, record.TableTypeView)
			case "lost_view_reply_reused_name":
				replacementId = fe.dest.createTable("v1")
				destMeta.setType(replacementId, record.TableTypeView)
			case "lost_table_reply_reused_name":
				replacementId = fe.dest.createTable("t")
				destMeta.setType(replacementId, record.TableTypeOlap)
			}

			// Restart the job from persisted progress and recover.
			j = f.restart(j)
			if sc.syncType == TableSync {
				j.Src.TableId = 1001
				j.Dest.TableId = 2001
			}
			j.IDest = spec
			j.destMeta = destMeta

			// Tick 1 after restart rolls back uncommitted CommitSeq=102 -> 101 while keeping PendingSchemaChangeCleanup.
			require.NoError(t, j.runSyncRound())
			stored, _ = f.stored()
			require.EqualValues(t, 101, stored.PrevCommitSeq)
			require.NotNil(t, stored.PendingSchemaChangeCleanup)

			// Tick 2 resumes cleanup from persisted checkpoint and enters full sync once.
			require.NoError(t, j.runSyncRound())
			require.Zero(t, j.Status().ConsecutiveFailures)

			stored, _ = f.stored()
			wantSyncState := DBFullSync
			if sc.syncType == TableSync {
				wantSyncState = TableFullSync
			}
			require.Equal(t, wantSyncState, stored.SyncState)
			require.Equal(t, BeginCreateSnapshot, stored.SubSyncState)
			require.EqualValues(t, 101, stored.PrevCommitSeq, "PrevCommitSeq must not advance before snapshot completes")
			require.EqualValues(t, 102, stored.CommitSeq)
			require.Nil(t, stored.PendingSchemaChangeCleanup, "cleanup checkpoint must be cleared once NewSnapshot starts")

			getViews, dropViews, dropTables := spec.stats()
			require.Equal(t, 1, getViews, "dependent views must not be re-enumerated after ViewsResolved checkpoint")

			switch sc.name {
			case "partial_views_restart":
				require.Equal(t, []string{"v1", "v2", "v2"}, dropViews)
				require.Equal(t, []string{"t"}, dropTables)
				require.Equal(t, "v1", fe.dest.nameById(replacementId), "same-named replacement view v1 must not be dropped")
				require.Empty(t, fe.dest.nameById(9002))
				require.Empty(t, fe.dest.nameById(2001))
			case "lost_view_reply_reused_name":
				require.Equal(t, []string{"v1", "v2"}, dropViews, "already-dropped v1 with lost reply must not be dropped again")
				require.Equal(t, []string{"t"}, dropTables)
				require.Equal(t, "v1", fe.dest.nameById(replacementId), "same-named replacement view v1 must not be dropped")
				require.Empty(t, fe.dest.nameById(9001))
				require.Empty(t, fe.dest.nameById(9002))
				require.Empty(t, fe.dest.nameById(2001))
			case "lost_table_reply_reused_name":
				require.Equal(t, []string{"v1", "v2"}, dropViews)
				require.Equal(t, []string{"t"}, dropTables, "already-dropped table t with lost reply must not be dropped again")
				require.Equal(t, "t", fe.dest.nameById(replacementId), "same-named replacement table t must not be dropped")
				require.Empty(t, fe.dest.nameById(2001))
			}
		})
	}
}

func TestSchemaChangeDefaultPartialSyncUnchanged(t *testing.T) {
	withFlag(t, &FeatureSchemaChangePartialSync, true)
	withFlag(t, &featureSeperatedHandles, false)

	for _, syncType := range []SyncType{DBSync, TableSync} {
		t.Run(syncType.String(), func(t *testing.T) {
			f, j, fe, spec, _ := newSchemaChangeCleanupFixture(t, syncType)
			spec.onGetViews = func(string) ([]string, error) {
				t.Fatal("GetAllViewsFromTable should not be called when FeatureSchemaChangePartialSync is true")
				return nil, nil
			}
			spec.onDropView = func(string) error {
				t.Fatal("DropView should not be called when FeatureSchemaChangePartialSync is true")
				return nil
			}
			spec.onDropTable = func(string, bool) error {
				t.Fatal("DropTable should not be called when FeatureSchemaChangePartialSync is true")
				return nil
			}

			serveSingleAlterJobBinlog(fe, makeSchemaChangeAlterBinlog(t, 102, 1001, "t", record.ALTER_JOB_STATE_FINISHED))
			require.NoError(t, j.runSyncRound())

			stored, _ := f.stored()
			wantState := DBPartialSync
			if syncType == TableSync {
				wantState = TablePartialSync
			}
			require.Equal(t, wantState, stored.SyncState)
			require.Equal(t, BeginCreateSnapshot, stored.SubSyncState)
			require.EqualValues(t, 101, stored.PrevCommitSeq)

			getViews, dropViews, dropTables := spec.stats()
			require.Zero(t, getViews)
			require.Empty(t, dropViews)
			require.Empty(t, dropTables)
		})
	}
}
