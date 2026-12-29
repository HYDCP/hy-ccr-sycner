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
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/selectdb/ccr_syncer/pkg/storage"
	"github.com/stretchr/testify/require"
)

// controlTestDB is a thread-safe in-memory DB stub for JobManager control concurrency tests.
type controlTestDB struct {
	storage.DB

	mu                   sync.Mutex
	jobs                 map[string]string
	progress             map[string]string
	removedJobs          map[string]bool
	failProgressFor      map[string]bool
	progressAttempts     map[string]int
	progressAttemptChMap map[string]chan int
}

func newControlTestDB() *controlTestDB {
	return &controlTestDB{
		jobs:                 make(map[string]string),
		progress:             make(map[string]string),
		removedJobs:          make(map[string]bool),
		failProgressFor:      make(map[string]bool),
		progressAttempts:     make(map[string]int),
		progressAttemptChMap: make(map[string]chan int),
	}
}

func (d *controlTestDB) setFailProgress(jobName string, fail bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.failProgressFor[jobName] = fail
}

func (d *controlTestDB) watchProgressAttempts(jobName string) <-chan int {
	d.mu.Lock()
	defer d.mu.Unlock()
	ch := make(chan int, 32)
	d.progressAttemptChMap[jobName] = ch
	return ch
}

func (d *controlTestDB) UpdateJob(jobName, jobInfo string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.jobs[jobName] = jobInfo
	return nil
}

func (d *controlTestDB) RemoveJob(jobName string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	delete(d.jobs, jobName)
	delete(d.progress, jobName)
	d.removedJobs[jobName] = true
	return nil
}

func (d *controlTestDB) UpdateProgress(jobName, progress string) error {
	d.mu.Lock()
	d.progressAttempts[jobName]++
	attempt := d.progressAttempts[jobName]
	ch := d.progressAttemptChMap[jobName]
	fail := d.failProgressFor[jobName]
	if !fail {
		d.progress[jobName] = progress
	}
	d.mu.Unlock()

	if ch != nil {
		select {
		case ch <- attempt:
		default:
		}
	}

	if fail {
		return errors.New("injected progress write failure")
	}
	return nil
}

func (d *controlTestDB) GetProgress(jobName string) (string, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	p, ok := d.progress[jobName]
	if !ok {
		return "", errors.New("progress not found")
	}
	return p, nil
}

func (d *controlTestDB) persistedProgress(jobName string) (string, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	p, ok := d.progress[jobName]
	return p, ok
}

func (d *controlTestDB) isRemoved(jobName string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.removedJobs[jobName]
}

func newControlTestJob(name string, db storage.DB, withProgress bool) *Job {
	job := &Job{
		Name:     name,
		SyncType: DBSync,
		State:    JobRunning,
		Extra:    JobExtra{InterruptCh: make(chan any, 1)},
		db:       db,
		stop:     make(chan struct{}),
	}
	if withProgress {
		p := NewJobProgress(name, DBSync, db)
		p.isDeleted = &job.isDeleted
		p.stop = job.stop
		p.SyncState = DBIncrementalSync
		p.SubSyncState = Done
		p.PrevCommitSeq = 100
		p.CommitSeq = 100
		job.progress = p
		job.updateJobStatus()
	}
	return job
}

func registerTestJobs(jm *JobManager, jobs ...*Job) {
	jm.lock.Lock()
	for _, job := range jobs {
		jm.jobs[job.Name] = job
	}
	jm.refreshJobsViewLocked()
	jm.lock.Unlock()
}

func requireDoneWithin(t *testing.T, d time.Duration, fn func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()
	select {
	case <-done:
	case <-time.After(d):
		t.Fatalf("operation timed out after %s (deadlock or unexpected blocking)", d)
	}
}

func TestRaiseInterruptSignalDoesNotBlockWithoutConsumer(t *testing.T) {
	db := newControlTestDB()
	job := newControlTestJob("no_consumer_job", db, true)

	// Repeated control calls without a running consumer goroutine must never block
	// even though InterruptCh has capacity 1.
	requireDoneWithin(t, 2*time.Second, func() {
		for i := 0; i < 8; i++ {
			require.NoError(t, job.SkipBinlog(SkipBinlogParams{SkipBy: SkipByFullSync}))
			require.NoError(t, job.Pause())
			require.NoError(t, job.Resume())
			require.NoError(t, job.UpdateHostMapping(map[string]string{"10.0.0.1": "1.1.1.1"}, nil))
		}
	})
	require.False(t, job.hasInterruptSignal())

	// Concurrent callers must also coalesce cleanly without blocking or racing.
	requireDoneWithin(t, 2*time.Second, func() {
		var wg sync.WaitGroup
		for g := 0; g < 4; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < 10; i++ {
					_ = job.SkipBinlog(SkipBinlogParams{SkipBy: SkipByFullSync})
					_ = job.Pause()
					_ = job.Resume()
				}
			}()
		}
		wg.Wait()
	})
	require.False(t, job.hasInterruptSignal())
}

func TestConsumeInterruptSignalsWaitsForActiveSignalAndExitsOnStop(t *testing.T) {
	db := newControlTestDB()
	job := newControlTestJob("consumer_job", db, true)

	// 1. Active interrupt signal holds consumeInterruptSignals until released.
	release := job.raiseInterruptSignal()
	consumed := make(chan struct{})
	go func() {
		job.consumeInterruptSignals()
		close(consumed)
	}()

	select {
	case <-consumed:
		t.Fatal("consumeInterruptSignals returned while interrupt signal is still active")
	case <-time.After(30 * time.Millisecond):
	}

	release()
	select {
	case <-consumed:
	case <-time.After(2 * time.Second):
		t.Fatal("consumeInterruptSignals did not wake up after interrupt signal released")
	}

	// 2. If Stop() is called while an interrupt signal is still active, consumeInterruptSignals exits promptly.
	release2 := job.raiseInterruptSignal()
	defer release2()

	consumed2 := make(chan struct{})
	go func() {
		job.consumeInterruptSignals()
		close(consumed2)
	}()
	time.Sleep(20 * time.Millisecond)
	job.Stop()

	select {
	case <-consumed2:
	case <-time.After(2 * time.Second):
		t.Fatal("consumeInterruptSignals did not exit on Stop()")
	}
}

func TestExitedJobControlRequestsDoNotBlockAndKeepOtherJobsManageable(t *testing.T) {
	db := newControlTestDB()
	jm := NewJobManager(db, nil, "test-syncer")

	// Simulate an early-exited job (e.g. Run() failed IsProgressExist 3 times,
	// leaving progress == nil and the job still registered in jm.jobs).
	exitedJob := newControlTestJob("exited_job", db, false)
	exitedJob.markExited()

	healthyJob := newControlTestJob("healthy_job", db, true)
	registerTestJobs(jm, exitedJob, healthyJob)

	requireDoneWithin(t, 2*time.Second, func() {
		// Repeated force_fullsync / job_skip_binlog / pause / resume / update_host_mapping
		// on the exited job must all return clear errors immediately without blocking or panicking.
		for i := 0; i < 4; i++ {
			err := jm.SkipBinlog("exited_job", SkipBinlogParams{SkipBy: SkipByFullSync})
			require.Error(t, err)
			require.Contains(t, err.Error(), "exited")

			err = jm.Pause("exited_job")
			require.Error(t, err)
			require.Contains(t, err.Error(), "exited")

			err = jm.Resume("exited_job")
			require.Error(t, err)
			require.Contains(t, err.Error(), "exited")

			err = jm.UpdateHostMapping("exited_job", map[string]string{"10.0.0.1": "2.2.2.2"}, nil)
			require.Error(t, err)
			require.Contains(t, err.Error(), "exited")
		}

		// Status query on the exited job still works.
		st, err := jm.GetJobStatus("exited_job")
		require.NoError(t, err)
		require.Equal(t, "exited_job", st.Name)

		// Unrelated healthy job stays completely manageable.
		require.NoError(t, jm.Pause("healthy_job"))
		require.NoError(t, jm.Resume("healthy_job"))
		require.NoError(t, jm.SkipBinlog("healthy_job", SkipBinlogParams{SkipBy: SkipByFullSync}))
		statuses := jm.ListJobs()
		require.Len(t, statuses, 2)

		// RemoveJob on an already-exited job removes it from jm.jobs immediately (no zombie entry).
		require.NoError(t, jm.RemoveJob("exited_job"))
		require.True(t, db.isRemoved("exited_job"))
		_, err = jm.GetJobStatus("exited_job")
		require.Error(t, err)
		require.Contains(t, err.Error(), "job not exist")
		require.Len(t, jm.JobsView(), 1)
		require.Equal(t, "healthy_job", jm.JobsView()[0].Name)
	})
}

func TestPersistFailureRetryDoesNotBlockManagerOrRemoveJob(t *testing.T) {
	db := newControlTestDB()
	db.setFailProgress("stuck_job", true)
	attemptCh := db.watchProgressAttempts("stuck_job")

	jm := NewJobManager(db, nil, "test-syncer")
	stuckJob := newControlTestJob("stuck_job", db, true)
	// Keep the production-like long retry interval (3s) to prove Delete() interrupts
	// Persist() immediately instead of waiting out the sleep duration.
	stuckJob.progress.retryInterval = UPDATE_JOB_PROGRESS_DURATION
	otherJob := newControlTestJob("other_job", db, true)
	registerTestJobs(jm, stuckJob, otherJob)

	// Start a sync goroutine that holds stuckJob.lock inside Persist() retry loop,
	// mirroring jm.runJob lifecycle cleanup.
	stuckJob.markRunning()
	jm.wg.Add(1)
	syncExited := make(chan struct{})
	go func() {
		defer func() {
			jm.lock.Lock()
			stuckJob.markExited()
			if stuckJob.IsDeleted() {
				if cur, ok := jm.jobs[stuckJob.Name]; ok && cur == stuckJob {
					delete(jm.jobs, stuckJob.Name)
					jm.refreshJobsViewLocked()
				}
			}
			jm.lock.Unlock()
			jm.wg.Done()
			close(syncExited)
		}()

		stuckJob.lock.Lock()
		stuckJob.progress.NextWithPersist(101, DBIncrementalSync, Done, "")
		stuckJob.lock.Unlock()
	}()

	// Wait until stuck_job has entered Persist() and failed at least once while holding stuckJob.lock.
	select {
	case <-attemptCh:
	case <-time.After(2 * time.Second):
		t.Fatal("stuck_job did not attempt UpdateProgress")
	}

	// Launch concurrent control requests targeting stuck_job (SkipBinlog + Pause + UpdateHostMapping).
	// They will wait for stuckJob.lock, but MUST NOT hold jm.lock.
	skipErrCh := make(chan error, 1)
	go func() {
		skipErrCh <- jm.SkipBinlog("stuck_job", SkipBinlogParams{SkipBy: SkipByFullSync})
	}()
	pauseErrCh := make(chan error, 1)
	go func() {
		pauseErrCh <- jm.Pause("stuck_job")
	}()
	hostMapErrCh := make(chan error, 1)
	go func() {
		hostMapErrCh <- jm.UpdateHostMapping("stuck_job", map[string]string{"10.0.0.1": "3.3.3.3"}, nil)
	}()

	require.Eventually(t, func() bool {
		return atomic.LoadInt32(&stuckJob.Extra.InterruptSignal) >= 3
	}, 2*time.Second, 5*time.Millisecond)

	// While stuck_job holds its job.lock in Persist() and 3 control requests wait on stuckJob.lock:
	// 1. All queries and controls on unrelated other_job must succeed immediately.
	requireDoneWithin(t, 1*time.Second, func() {
		st, err := jm.GetJobStatus("other_job")
		require.NoError(t, err)
		require.Equal(t, "other_job", st.Name)

		require.Len(t, jm.ListJobs(), 2)
		require.NoError(t, jm.Pause("other_job"))
		require.NoError(t, jm.Resume("other_job"))
		require.NoError(t, jm.SkipBinlog("other_job", SkipBinlogParams{SkipBy: SkipByFullSync}))
		require.NoError(t, jm.UpdateHostMapping("other_job", map[string]string{"10.0.0.2": "4.4.4.4"}, nil))
	})

	// 2. RemoveJob("stuck_job") must not be blocked by SkipBinlog/Pause/UpdateHostMapping,
	//    and must interrupt Persist() retry immediately (well under the 3s retry interval).
	startRemove := time.Now()
	requireDoneWithin(t, 1*time.Second, func() {
		require.NoError(t, jm.RemoveJob("stuck_job"))
	})

	select {
	case <-syncExited:
	case <-time.After(1 * time.Second):
		t.Fatal("stuck_job goroutine did not exit promptly after RemoveJob interrupted Persist()")
	}
	require.Less(t, time.Since(startRemove), 1*time.Second, "Delete must interrupt Persist retry sleep immediately")

	// 3. All waiting control requests must unblock promptly with a deleted error.
	for name, ch := range map[string]chan error{
		"SkipBinlog":        skipErrCh,
		"Pause":             pauseErrCh,
		"UpdateHostMapping": hostMapErrCh,
	} {
		select {
		case err := <-ch:
			require.Error(t, err, name)
			require.Contains(t, err.Error(), "deleted", name)
		case <-time.After(1 * time.Second):
			t.Fatalf("%s did not unblock after RemoveJob", name)
		}
	}

	// 4. stuck_job is removed from DB and JobManager, while other_job remains intact.
	require.True(t, db.isRemoved("stuck_job"))
	_, ok := db.persistedProgress("stuck_job")
	require.False(t, ok, "deleted job must not persist progress after deletion")
	_, err := jm.GetJobStatus("stuck_job")
	require.Error(t, err)
	require.Len(t, jm.JobsView(), 1)
	require.Equal(t, "other_job", jm.JobsView()[0].Name)

	// Stopping JobManager after deletion must not double-close or panic.
	requireDoneWithin(t, 1*time.Second, func() {
		require.NoError(t, jm.Stop())
	})
}

func TestPersistFailureRecoveryPreservesCheckpointAndUnblocksSkipBinlog(t *testing.T) {
	db := newControlTestDB()
	db.setFailProgress("recover_job", true)
	attemptCh := db.watchProgressAttempts("recover_job")

	jm := NewJobManager(db, nil, "test-syncer")
	recoverJob := newControlTestJob("recover_job", db, true)
	recoverJob.progress.retryInterval = 15 * time.Millisecond
	otherJob := newControlTestJob("other_job", db, true)
	registerTestJobs(jm, recoverJob, otherJob)

	// Sync goroutine advances commit seq to 105 and enters Persist() while DB fails.
	syncDone := make(chan struct{})
	go func() {
		defer close(syncDone)
		recoverJob.lock.Lock()
		recoverJob.progress.StartHandle(105)
		recoverJob.progress.Done()
		recoverJob.lock.Unlock()
	}()

	// Wait for at least 2 failed attempts to prove Persist() retries instead of dropping the checkpoint.
	for i := 0; i < 2; i++ {
		select {
		case <-attemptCh:
		case <-time.After(2 * time.Second):
			t.Fatalf("expected UpdateProgress retry attempt %d", i+1)
		}
	}

	// Concurrent SkipBinlog on recover_job blocks on recoverJob.lock, NOT jm.lock.
	skipErrCh := make(chan error, 1)
	go func() {
		skipErrCh <- jm.SkipBinlog("recover_job", SkipBinlogParams{SkipBy: SkipByFullSync})
	}()

	require.Eventually(t, func() bool {
		return recoverJob.hasInterruptSignal()
	}, 2*time.Second, 5*time.Millisecond)

	// Unrelated job stays queryable and manageable during recover_job's DB outage.
	requireDoneWithin(t, 1*time.Second, func() {
		st, err := jm.GetJobStatus("other_job")
		require.NoError(t, err)
		require.Equal(t, "other_job", st.Name)
		require.NoError(t, jm.Pause("other_job"))
		require.NoError(t, jm.Resume("other_job"))
	})

	// Recover DB: Persist() must finish and store the exact checkpoint (PrevCommitSeq == 105).
	db.setFailProgress("recover_job", false)

	select {
	case <-syncDone:
	case <-time.After(2 * time.Second):
		t.Fatal("recover_job Persist() did not finish after DB recovered")
	}

	select {
	case err := <-skipErrCh:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("SkipBinlog did not finish after DB recovered")
	}

	rawProgress, ok := db.persistedProgress("recover_job")
	require.True(t, ok, "progress must be persisted after DB recovery")
	var persisted JobProgress
	require.NoError(t, json.Unmarshal([]byte(rawProgress), &persisted))
	require.Equal(t, int64(105), persisted.PrevCommitSeq)
	require.Equal(t, int64(105), persisted.CommitSeq)
	require.Equal(t, Done, persisted.SubSyncState)

	recoverJob.lock.Lock()
	require.True(t, recoverJob.Extra.SkipBinlog)
	require.Equal(t, SkipByFullSync, recoverJob.Extra.SkipBy)
	recoverJob.lock.Unlock()
}
