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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	festruct "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/frontendservice"
	tstatus "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/status"
	"github.com/selectdb/ccr_syncer/pkg/storage"
	"github.com/selectdb/ccr_syncer/pkg/xerror"
	"github.com/stretchr/testify/require"
)

type hookedJobDB struct {
	storage.DB
	mu                sync.Mutex
	onUpdateJob       func(jobName, jobInfo string) error
	onIsProgressExist func(jobName string) (bool, error)
	onGetProgress     func(jobName string) (string, error)
}

func (d *hookedJobDB) UpdateJob(jobName, jobInfo string) error {
	d.mu.Lock()
	fn := d.onUpdateJob
	d.mu.Unlock()
	if fn != nil {
		if err := fn(jobName, jobInfo); err != nil {
			return err
		}
	}
	return d.DB.UpdateJob(jobName, jobInfo)
}

func (d *hookedJobDB) IsProgressExist(jobName string) (bool, error) {
	d.mu.Lock()
	fn := d.onIsProgressExist
	d.mu.Unlock()
	if fn != nil {
		return fn(jobName)
	}
	return d.DB.IsProgressExist(jobName)
}

func (d *hookedJobDB) GetProgress(jobName string) (string, error) {
	d.mu.Lock()
	fn := d.onGetProgress
	d.mu.Unlock()
	if fn != nil {
		return fn(jobName)
	}
	return d.DB.GetProgress(jobName)
}

func persistNewJobInDB(t *testing.T, db storage.DB, j *Job) {
	t.Helper()
	data, err := json.Marshal(j)
	require.NoError(t, err)
	require.NoError(t, db.AddJob(j.Name, string(data), "127.0.0.1:9190"))
}

func loadPersistedJob(t *testing.T, db storage.DB, name string) *Job {
	t.Helper()
	raw, err := db.GetJobInfo(name)
	require.NoError(t, err)
	var persisted Job
	require.NoError(t, json.Unmarshal([]byte(raw), &persisted))
	return &persisted
}

func restartJobFromDB(t *testing.T, db storage.DB, factory *Factory, name string) *Job {
	t.Helper()
	raw, err := db.GetJobInfo(name)
	require.NoError(t, err)
	restarted, err := NewJobFromJson(raw, db, factory)
	require.NoError(t, err)
	require.NoError(t, restarted.recoverJobProgress())
	restarted.ctx, restarted.cancel = context.WithCancel(context.Background())
	t.Cleanup(restarted.cancel)
	return restarted
}

func newPauseSkipFullSyncFixture(t *testing.T, syncType SyncType) (*resyncFixture, *hookedJobDB, *Job, *fakeE2EFeRpc, *atomic.Int32) {
	t.Helper()
	f := newResyncFixture(t)
	hdb := &hookedJobDB{DB: f.db}

	dest := newFakeDestCluster(map[int64]string{2001: "t"})
	dest.nextTableId = 10001
	fe := &fakeE2EFeRpc{
		fakeReviewFeRpc: &fakeReviewFeRpc{fakeResyncFeRpc: f.fe, nextTxnId: 500},
		dest:            dest,
	}

	var backupCalls atomic.Int32
	srcSpec := &fakeE2ESpecer{
		isSrc: true,
		onCreateFull: func(snapshotName string, tables []string) error {
			backupCalls.Add(1)
			return nil
		},
		onGetAllTables: func() ([]string, error) {
			return []string{"t"}, nil
		},
	}
	destSpec := &fakeE2ESpecer{dest: dest}
	f.srcMeta.tableNames[1001] = "t"
	f.factory = NewFactory(
		&fakeE2ERpcFactory{fe: fe},
		&fakeE2EMetaFactory{
			src:  &fakeE2EMeta{fakeResyncMeta: f.srcMeta},
			dest: &fakeE2EMeta{fakeResyncMeta: f.destMeta, dest: dest},
		},
		&fakeE2ESpecerFactory{src: srcSpec, dest: destSpec},
		&fakeReviewThriftMetaFactory{env: f.env},
	)

	fe.onGetSnapshot = func(string) (*festruct.TGetSnapshotResult_, error) {
		return makeSnapshotResp(t, 103, "t", 1001, map[string]int64{"p1": 4001}), nil
	}
	fe.onGetBinlog = func(int64) (*festruct.TGetBinlogResult_, error) {
		r := festruct.NewTGetBinlogResult_()
		r.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_BINLOG_TOO_NEW_COMMIT_SEQ}
		return r, nil
	}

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
	j.db = hdb
	j.progress.db = hdb
	j.progress.CommitSeq = 101
	j.progress.PrevCommitSeq = 101
	j.progress.Persist()
	persistNewJobInDB(t, hdb, j)
	return f, hdb, j, fe, &backupCalls
}

func TestPausePreventsBackupAfterStateRead(t *testing.T) {
	t.Run("pause_before_sync_acquires_lock", func(t *testing.T) {
		_, hdb, j, _, backupCalls := newPauseSkipFullSyncFixture(t, DBSync)
		j.progress.NextWithPersist(101, DBFullSync, BeginCreateSnapshot, "")

		// Record a prior error to verify a skipped sync round does not falsely clear error streak.
		j.errStats.recordFailure(xerror.Errorf(xerror.RPC, "transient rpc err"), false, time.Now())
		require.Equal(t, int64(1), j.Status().ConsecutiveFailures)

		// Acquire a permit to verify the skipped round releases it.
		prevLimit := flagMaxBackupRestoreConcurrencyPerTarget
		flagMaxBackupRestoreConcurrencyPerTarget = 1
		t.Cleanup(func() { flagMaxBackupRestoreConcurrencyPerTarget = prevLimit })
		permitKey := buildBackupRestoreLimitKey(backupLimitResource, j.Src)
		require.True(t, j.tryAcquirePermit(permitKey))

		// Simulate the exact race window: run() already observed JobRunning and released j.lock,
		// then Pause() acquires j.lock, persists JobPaused, and returns before syncOnce() acquires j.lock.
		require.Equal(t, JobRunning, j.getJobState())

		inUpdateJob := make(chan struct{})
		allowUpdateJob := make(chan struct{})
		var once sync.Once
		hdb.mu.Lock()
		hdb.onUpdateJob = func(jobName, jobInfo string) error {
			once.Do(func() { close(inUpdateJob) })
			<-allowUpdateJob
			return nil
		}
		hdb.mu.Unlock()

		pauseErrCh := make(chan error, 1)
		go func() {
			pauseErrCh <- j.Pause()
		}()

		<-inUpdateJob

		syncDone := make(chan error, 1)
		go func() {
			syncDone <- j.runSyncRound()
		}()

		// Give runSyncRound() a moment to queue on j.lock before letting Pause() complete.
		time.Sleep(20 * time.Millisecond)
		close(allowUpdateJob)

		require.NoError(t, <-pauseErrCh)
		require.NoError(t, <-syncDone)

		require.Equal(t, int32(0), backupCalls.Load(), "paused job must not start a new backup")
		require.Equal(t, DBFullSync, j.progress.SyncState)
		require.Equal(t, BeginCreateSnapshot, j.progress.SubSyncState)
		require.Empty(t, j.syncPermitKey, "skipped round must release held backup/restore permit")
		require.Equal(t, "paused", j.Status().State)
		require.Equal(t, JobPaused, loadPersistedJob(t, hdb, j.Name).State)
		require.Equal(t, int64(1), j.Status().ConsecutiveFailures, "skipped round must not record a fake success")

		// After Resume(), the backup should proceed normally.
		hdb.mu.Lock()
		hdb.onUpdateJob = nil
		hdb.mu.Unlock()
		j.consumeInterruptSignals()
		require.NoError(t, j.Resume())
		j.consumeInterruptSignals()
		require.NoError(t, j.runSyncRound())

		require.Equal(t, int32(1), backupCalls.Load(), "resumed job should start backup")
		require.Equal(t, WaitBackupDone, j.progress.SubSyncState)
	})

	t.Run("stop_before_sync_acquires_lock", func(t *testing.T) {
		_, _, j, _, backupCalls := newPauseSkipFullSyncFixture(t, DBSync)
		j.progress.NextWithPersist(101, DBFullSync, BeginCreateSnapshot, "")

		require.Equal(t, JobRunning, j.getJobState())
		j.Stop()

		require.NoError(t, j.runSyncRound())
		require.Equal(t, int32(0), backupCalls.Load(), "stopped job must not start a new backup")
		require.Equal(t, BeginCreateSnapshot, j.progress.SubSyncState)
	})

	t.Run("delete_before_sync_acquires_lock", func(t *testing.T) {
		_, _, j, _, backupCalls := newPauseSkipFullSyncFixture(t, DBSync)
		j.progress.NextWithPersist(101, DBFullSync, BeginCreateSnapshot, "")

		require.Equal(t, JobRunning, j.getJobState())
		j.isDeleted.Store(true)

		require.NoError(t, j.runSyncRound())
		require.Equal(t, int32(0), backupCalls.Load(), "deleted job must not start a new backup")
		require.Equal(t, BeginCreateSnapshot, j.progress.SubSyncState)
	})
}

func TestForceFullSyncDuringPausePersistsClearedSkipOnRestart(t *testing.T) {
	runFullSyncToIncremental := func(t *testing.T, j *Job, wantIncremental SyncState) {
		t.Helper()
		for step := 0; step < 20; step++ {
			require.NoError(t, j.sync())
			if j.progress.SyncState == wantIncremental && j.progress.IsDone() {
				// Run one more round to verify incremental catch-up.
				require.NoError(t, j.sync())
				return
			}
		}
		t.Fatalf("job did not finish full sync to %s: state=%s sub=%s", wantIncremental, j.progress.SyncState, j.progress.SubSyncState)
	}

	assertSkipCleared := func(t *testing.T, db storage.DB, j *Job) {
		t.Helper()
		require.False(t, j.Extra.SkipBinlog)
		require.Empty(t, j.Extra.SkipBy)
		require.Zero(t, j.Extra.SkipCommitSeq)
		require.Empty(t, j.Extra.SkipTable)
		require.Zero(t, j.Extra.SkipTableId)

		persisted := loadPersistedJob(t, db, j.Name)
		require.False(t, persisted.Extra.SkipBinlog)
		require.Empty(t, persisted.Extra.SkipBy)
		require.Zero(t, persisted.Extra.SkipCommitSeq)
		require.Empty(t, persisted.Extra.SkipTable)
		require.Zero(t, persisted.Extra.SkipTableId)
	}

	for _, pipeline := range []bool{false, true} {
		t.Run(fmt.Sprintf("db_sync/pipeline=%t", pipeline), func(t *testing.T) {
			withPipelineCommit(t, pipeline)
			f, hdb, j, fe, backupCalls := newPauseSkipFullSyncFixture(t, DBSync)

			require.NoError(t, j.Pause())
			j.consumeInterruptSignals()
			require.NoError(t, j.SkipBinlog(SkipBinlogParams{SkipBy: SkipByFullSync}))
			j.consumeInterruptSignals()
			require.NoError(t, j.Resume())
			j.consumeInterruptSignals()

			// Resume() persists the pending skip command alongside JobRunning.
			persistedAfterResume := loadPersistedJob(t, hdb, j.Name)
			require.Equal(t, JobRunning, persistedAfterResume.State)
			require.True(t, persistedAfterResume.Extra.SkipBinlog)
			require.Equal(t, SkipByFullSync, persistedAfterResume.Extra.SkipBy)

			runFullSyncToIncremental(t, j, DBTablesIncrementalSync)
			require.Equal(t, int32(1), backupCalls.Load())
			require.Equal(t, 1, fe.restoreCalls)
			assertSkipCleared(t, hdb, j)

			// Simulate process restart from meta DB: full sync must NOT run again.
			restarted := restartJobFromDB(t, hdb, f.factory, j.Name)
			require.False(t, restarted.Extra.SkipBinlog)
			require.Empty(t, restarted.Extra.SkipBy)
			for i := 0; i < 3; i++ {
				require.NoError(t, restarted.sync())
			}
			require.Equal(t, int32(1), backupCalls.Load(), "restart must not replay already-executed force full sync")
			require.Equal(t, 1, fe.restoreCalls)
			require.Equal(t, DBTablesIncrementalSync, restarted.progress.SyncState)
		})
	}

	t.Run("table_sync_control", func(t *testing.T) {
		withPipelineCommit(t, false)
		f, hdb, j, fe, backupCalls := newPauseSkipFullSyncFixture(t, TableSync)

		require.NoError(t, j.Pause())
		j.consumeInterruptSignals()
		require.NoError(t, j.SkipBinlog(SkipBinlogParams{SkipBy: SkipByFullSync}))
		j.consumeInterruptSignals()
		require.NoError(t, j.Resume())
		j.consumeInterruptSignals()

		runFullSyncToIncremental(t, j, TableIncrementalSync)
		require.Equal(t, int32(1), backupCalls.Load())
		require.Equal(t, 1, fe.restoreCalls)
		assertSkipCleared(t, hdb, j)

		restarted := restartJobFromDB(t, hdb, f.factory, j.Name)
		for i := 0; i < 3; i++ {
			require.NoError(t, restarted.sync())
		}
		require.Equal(t, int32(1), backupCalls.Load())
		require.Equal(t, 1, fe.restoreCalls)
		require.Equal(t, TableIncrementalSync, restarted.progress.SyncState)
	})

	t.Run("db_sync_restart_before_command_consumed", func(t *testing.T) {
		withPipelineCommit(t, false)
		f, hdb, j, fe, backupCalls := newPauseSkipFullSyncFixture(t, DBSync)

		require.NoError(t, j.Pause())
		j.consumeInterruptSignals()
		require.NoError(t, j.SkipBinlog(SkipBinlogParams{SkipBy: SkipByFullSync}))
		j.consumeInterruptSignals()
		require.NoError(t, j.Resume())
		j.consumeInterruptSignals()

		// Restart BEFORE any sync round consumes the skip command.
		restarted := restartJobFromDB(t, hdb, f.factory, j.Name)
		require.True(t, restarted.Extra.SkipBinlog)
		require.Equal(t, SkipByFullSync, restarted.Extra.SkipBy)

		runFullSyncToIncremental(t, restarted, DBTablesIncrementalSync)
		require.Equal(t, int32(1), backupCalls.Load())
		require.Equal(t, 1, fe.restoreCalls)
		assertSkipCleared(t, hdb, restarted)

		// Restart a second time AFTER consumption: must not trigger full sync again.
		restartedAgain := restartJobFromDB(t, hdb, f.factory, j.Name)
		for i := 0; i < 3; i++ {
			require.NoError(t, restartedAgain.sync())
		}
		require.Equal(t, int32(1), backupCalls.Load())
		require.Equal(t, 1, fe.restoreCalls)
		require.Equal(t, DBTablesIncrementalSync, restartedAgain.progress.SyncState)
	})

	t.Run("skip_by_silence_persists_clear", func(t *testing.T) {
		withPipelineCommit(t, false)
		f, hdb, j, fe, _ := newPauseSkipFullSyncFixture(t, DBSync)
		served := false
		fe.onGetBinlog = func(prev int64) (*festruct.TGetBinlogResult_, error) {
			r := festruct.NewTGetBinlogResult_()
			if !served && prev == 101 {
				served = true
				r.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}
				r.Binlogs = []*festruct.TBinlog{makeCreateTableBinlog(t, 102, 1002, "skip_me")}
				return r, nil
			}
			r.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_BINLOG_TOO_NEW_COMMIT_SEQ}
			return r, nil
		}

		require.NoError(t, j.Pause())
		j.consumeInterruptSignals()
		require.NoError(t, j.SkipBinlog(SkipBinlogParams{SkipBy: SkipBySilence, SkipCommitSeq: 102}))
		j.consumeInterruptSignals()
		require.NoError(t, j.Resume())
		j.consumeInterruptSignals()

		require.NoError(t, j.sync())
		require.Equal(t, int64(102), j.progress.PrevCommitSeq)
		assertSkipCleared(t, hdb, j)

		restarted := restartJobFromDB(t, hdb, f.factory, j.Name)
		require.False(t, restarted.Extra.SkipBinlog)
		require.Zero(t, restarted.Extra.SkipCommitSeq)
		require.Empty(t, restarted.Extra.SkipBy)
	})

	t.Run("skip_by_partial_sync_existing_table_persists_clear", func(t *testing.T) {
		withPipelineCommit(t, false)
		f, hdb, j, _, _ := newPauseSkipFullSyncFixture(t, DBSync)
		j.srcMeta = skipSourceMeta{j.srcMeta}

		require.NoError(t, j.Pause())
		j.consumeInterruptSignals()
		require.NoError(t, j.SkipBinlog(SkipBinlogParams{
			SkipBy:      SkipByPartialSync,
			SkipTable:   "t",
			SkipTableId: 1001,
		}))
		j.consumeInterruptSignals()
		require.NoError(t, j.Resume())
		j.consumeInterruptSignals()

		require.NoError(t, j.sync())
		require.Equal(t, DBPartialSync, j.progress.SyncState)
		assertSkipCleared(t, hdb, j)

		restarted := restartJobFromDB(t, hdb, f.factory, j.Name)
		require.False(t, restarted.Extra.SkipBinlog)
		require.Empty(t, restarted.Extra.SkipBy)
		require.Empty(t, restarted.Extra.SkipTable)
		require.Zero(t, restarted.Extra.SkipTableId)
	})

	t.Run("skip_by_partial_sync_missing_table_persists_clear", func(t *testing.T) {
		withPipelineCommit(t, false)
		f, hdb, j, _, _ := newPauseSkipFullSyncFixture(t, DBSync)
		j.srcMeta = skipSourceMeta{j.srcMeta}

		require.NoError(t, j.Pause())
		j.consumeInterruptSignals()
		require.NoError(t, j.SkipBinlog(SkipBinlogParams{
			SkipBy:      SkipByPartialSync,
			SkipTable:   "nonexistent",
			SkipTableId: 9999,
		}))
		j.consumeInterruptSignals()
		require.NoError(t, j.Resume())
		j.consumeInterruptSignals()

		require.NoError(t, j.sync())
		assertSkipCleared(t, hdb, j)

		restarted := restartJobFromDB(t, hdb, f.factory, j.Name)
		require.False(t, restarted.Extra.SkipBinlog)
		require.Empty(t, restarted.Extra.SkipTable)
		require.Zero(t, restarted.Extra.SkipTableId)
	})

	t.Run("transient_persist_error_rolls_back_and_retries", func(t *testing.T) {
		withPipelineCommit(t, false)
		f, hdb, j, fe, backupCalls := newPauseSkipFullSyncFixture(t, DBSync)

		require.NoError(t, j.Pause())
		j.consumeInterruptSignals()
		require.NoError(t, j.SkipBinlog(SkipBinlogParams{SkipBy: SkipByFullSync}))
		j.consumeInterruptSignals()
		require.NoError(t, j.Resume())
		j.consumeInterruptSignals()

		// Inject a single UpdateJob failure when clearSkipBinlog persists the cleared command.
		injectedErr := errors.New("transient db write error")
		var failOnce atomic.Bool
		failOnce.Store(true)
		hdb.mu.Lock()
		hdb.onUpdateJob = func(jobName, jobInfo string) error {
			if failOnce.CompareAndSwap(true, false) {
				return injectedErr
			}
			return nil
		}
		hdb.mu.Unlock()

		// Tick 1 transitions progress to DBFullSync, then clearSkipBinlog fails and rolls back memory.
		err := j.sync()
		require.ErrorIs(t, err, injectedErr)
		require.Equal(t, DBFullSync, j.progress.SyncState)
		require.True(t, j.Extra.SkipBinlog, "failed persistJob must preserve SkipBinlog in memory for retry")
		require.Equal(t, SkipByFullSync, j.Extra.SkipBy)

		// Next ticks retry clearSkipBinlog at the start of syncOnce, persist cleanly, and complete full sync once.
		runFullSyncToIncremental(t, j, DBTablesIncrementalSync)
		require.Equal(t, int32(1), backupCalls.Load())
		require.Equal(t, 1, fe.restoreCalls)
		assertSkipCleared(t, hdb, j)

		restarted := restartJobFromDB(t, hdb, f.factory, j.Name)
		for i := 0; i < 3; i++ {
			require.NoError(t, restarted.sync())
		}
		require.Equal(t, int32(1), backupCalls.Load())
	})
}

func TestPauseBeforeProgressInitializedNoPanicAndConsistent(t *testing.T) {
	t.Run("update_job_status_nil_progress", func(t *testing.T) {
		j := &Job{Name: "nil_progress_job", State: JobPaused}
		require.NotPanics(t, func() {
			j.updateJobStatus()
		})
		require.Equal(t, "paused", j.Status().State)
	})

	for _, existingProgress := range []bool{false, true} {
		name := "new_job_delayed_is_progress_exist"
		if existingProgress {
			name = "recovered_job_delayed_get_progress"
		}
		t.Run(name, func(t *testing.T) {
			f, hdb, seedJob, _, backupCalls := newPauseSkipFullSyncFixture(t, DBSync)
			if !existingProgress {
				// Use a fresh job name with no progress row in SQLite yet.
				seedJob.Name = "startup_pause_new_job"
				seedJob.progress = nil
				persistNewJobInDB(t, hdb, seedJob)
			}

			raw, err := hdb.GetJobInfo(seedJob.Name)
			require.NoError(t, err)
			job, err := NewJobFromJson(raw, hdb, f.factory)
			require.NoError(t, err)
			require.Nil(t, job.progress)

			inLoad := make(chan struct{})
			allowLoad := make(chan struct{})
			var loadOnce sync.Once

			hdb.mu.Lock()
			if existingProgress {
				hdb.onGetProgress = func(jobName string) (string, error) {
					loadOnce.Do(func() { close(inLoad) })
					<-allowLoad
					return hdb.DB.GetProgress(jobName)
				}
			} else {
				hdb.onIsProgressExist = func(jobName string) (bool, error) {
					loadOnce.Do(func() { close(inLoad) })
					<-allowLoad
					return hdb.DB.IsProgressExist(jobName)
				}
			}
			hdb.mu.Unlock()

			jm := NewJobManager(hdb, f.factory, "127.0.0.1:9190")
			jm.lock.Lock()
			jm.jobs[job.Name] = job
			jm.refreshJobsViewLocked()
			jm.lock.Unlock()

			runErrCh := make(chan error, 1)
			go func() {
				runErrCh <- job.runJobLoop()
			}()

			// Wait until runJobLoop() is blocked loading progress (j.progress is still nil).
			<-inLoad

			// Pause immediately before progress is initialized: must not panic and must succeed.
			require.NotPanics(t, func() {
				require.NoError(t, jm.Pause(job.Name))
			})
			require.Equal(t, "paused", job.Status().State)
			require.Equal(t, JobPaused, loadPersistedJob(t, hdb, job.Name).State)

			// Release progress loading and verify runJobLoop() initializes progress without starting any backup.
			close(allowLoad)

			require.Eventually(t, func() bool {
				job.lock.Lock()
				ready := job.progress != nil
				job.lock.Unlock()
				return ready
			}, 3*time.Second, 10*time.Millisecond)

			require.Equal(t, JobPaused, job.getJobState())
			require.Equal(t, int32(0), backupCalls.Load(), "paused job must not start backup after progress init")
			status := job.Status()
			require.Equal(t, "paused", status.State)
			if existingProgress {
				require.Equal(t, DBIncrementalSync.String(), status.ProgressState)
				require.Equal(t, int64(101), status.CommitSeq)
			} else {
				require.Equal(t, DBFullSync.String(), status.ProgressState)
				require.Zero(t, status.CommitSeq)
			}
			require.Equal(t, JobPaused, loadPersistedJob(t, hdb, job.Name).State)

			require.NoError(t, jm.Stop())
			require.NoError(t, <-runErrCh)
		})
	}
}
