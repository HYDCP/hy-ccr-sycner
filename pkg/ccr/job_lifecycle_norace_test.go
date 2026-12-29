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

//go:build !race

// Job.Run calls gls.GoID, whose pointer arithmetic aborts under the race
// detector's checkptr instrumentation, so tests invoking Job.Run run without -race.

package ccr

import (
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/selectdb/ccr_syncer/pkg/ccr/base"
	"github.com/selectdb/ccr_syncer/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestBatchRecoverIsolatesCorruptJSONAndRecoversHealthyJobs(t *testing.T) {
	db := newLifecycleTestSQLite(t)
	require.NoError(t, db.AddSyncer("A"))
	require.NoError(t, db.AddJob("bad_job", "{corrupt-json", "A"))
	require.NoError(t, db.AddJob("good_job", lifecycleMinimalJobJSON("good_job", TableSync, JobPaused), "A"))
	// Pre-create progress so paused good_job enters j.run() without touching FE.
	p := NewJobProgress("good_job", TableSync, db)
	p.NextWithPersist(100, TableIncrementalSync, Done, "")

	factory := NewFactory(nil, NewMetaFactory(), base.NewSpecerFactory(), DefaultThriftMetaFactory)
	jm := NewJobManager(db, factory, "A")
	checker := NewChecker("A", db, jm)

	// Checker must isolate bad_job, start good_job, and advance lastStamp so the node stays healthy.
	require.NoError(t, checker.check())
	require.NotEqual(t, int64(storage.InvalidCheckTimestamp), checker.lastStamp)

	jm.lock.RLock()
	_, goodLoaded := jm.jobs["good_job"]
	_, badLoaded := jm.jobs["bad_job"]
	jm.lock.RUnlock()
	require.True(t, goodLoaded, "healthy job must be recovered despite corrupt sibling JSON")
	require.False(t, badLoaded)
	require.Equal(t, []string{"good_job"}, viewNames(jm))

	// Direct Recover() must still report the corrupt job error while starting healthy jobs in the batch.
	require.NoError(t, db.AddJob("good_job_2", lifecycleMinimalJobJSON("good_job_2", TableSync, JobPaused), "A"))
	p2 := NewJobProgress("good_job_2", TableSync, db)
	p2.NextWithPersist(200, TableIncrementalSync, Done, "")

	err := jm.Recover([]string{"bad_job", "good_job_2"})
	require.Error(t, err)
	require.Contains(t, err.Error(), `job_name="bad_job"`)

	jm.lock.RLock()
	_, good2Loaded := jm.jobs["good_job_2"]
	jm.lock.RUnlock()
	require.True(t, good2Loaded)
	require.Equal(t, []string{"good_job", "good_job_2"}, viewNames(jm))

	require.NoError(t, jm.Stop())
}

func TestRemoveJobDBFailureFullRunLifecycle(t *testing.T) {
	baseDB := newLifecycleTestSQLite(t)
	require.NoError(t, baseDB.AddSyncer("A"))
	require.NoError(t, baseDB.AddJob("job1", lifecycleMinimalJobJSON("job1", TableSync, JobPaused), "A"))
	p := NewJobProgress("job1", TableSync, baseDB)
	p.NextWithPersist(100, TableIncrementalSync, Done, "")

	fdb := &failRemoveLifecycleDB{DB: baseDB}
	fdb.failRemove.Store(true)
	factory := NewFactory(nil, NewMetaFactory(), base.NewSpecerFactory(), DefaultThriftMetaFactory)
	jm := NewJobManager(fdb, factory, "A")

	require.NoError(t, jm.Recover([]string{"job1"}))
	time.Sleep(50 * time.Millisecond)

	// DB delete fails after job.Delete(); goroutine exits, but job stays in jm.jobs for retry.
	require.Error(t, jm.RemoveJob("job1"))
	jm.wg.Wait()

	jm.lock.RLock()
	job, stillPresent := jm.jobs["job1"]
	jm.lock.RUnlock()
	require.True(t, stillPresent, "job must stay in jm.jobs when DB delete failed")
	require.True(t, job.IsDeleted())
	require.False(t, job.running.Load())

	// Recover must NOT resurrect the deleted job.
	require.NoError(t, jm.Recover([]string{"job1"}))
	jm.wg.Wait()

	// Retry RemoveJob after DB recovers: succeeds and cleans both DB and memory immediately.
	fdb.failRemove.Store(false)
	require.NoError(t, jm.RemoveJob("job1"))

	jm.lock.RLock()
	_, existsInMem := jm.jobs["job1"]
	jm.lock.RUnlock()
	require.False(t, existsInMem)
	require.Empty(t, jm.JobsView())

	existsInDB, err := baseDB.IsJobExist("job1")
	require.NoError(t, err)
	require.False(t, existsInDB)
}

func TestDeadZombieJobPauseSafeAndRecoveredAfterFix(t *testing.T) {
	db := newLifecycleTestSQLite(t)
	require.NoError(t, db.AddSyncer("A"))
	require.NoError(t, db.AddJob("job_bad_prog", lifecycleMinimalJobJSON("job_bad_prog", TableSync, JobPaused), "A"))
	// Corrupt progress JSON makes Job.Run() exit before j.progress is initialized.
	require.NoError(t, db.UpdateProgress("job_bad_prog", "{not-valid-json"))

	factory := NewFactory(nil, NewMetaFactory(), base.NewSpecerFactory(), DefaultThriftMetaFactory)
	jm := NewJobManager(db, factory, "A")

	require.NoError(t, jm.Recover([]string{"job_bad_prog"}))
	jm.wg.Wait()

	// Dead job remains observable as panicked, and Pause() does not nil-deref j.progress.
	st, err := jm.GetJobStatus("job_bad_prog")
	require.NoError(t, err)
	require.True(t, st.Panicked)
	require.NotPanics(t, func() {
		require.NoError(t, jm.Pause("job_bad_prog"))
	})

	// Once progress is repaired in DB, Recover() must reload and restart the previously exited job.
	p := NewJobProgress("job_bad_prog", TableSync, db)
	p.NextWithPersist(100, TableIncrementalSync, Done, "")

	require.NoError(t, jm.Recover([]string{"job_bad_prog"}))

	require.Eventually(t, func() bool {
		jm.lock.RLock()
		j := jm.jobs["job_bad_prog"]
		jm.lock.RUnlock()
		return j != nil && j.running.Load() && !j.Status().Panicked
	}, 2*time.Second, 10*time.Millisecond)

	require.NoError(t, jm.Stop())
}

type countingRunEntryDB struct {
	storage.DB
	entries   atomic.Int32
	enteredCh chan struct{}
	blockCh   chan struct{}
}

func (c *countingRunEntryDB) IsProgressExist(string) (bool, error) {
	c.entries.Add(1)
	c.enteredCh <- struct{}{}
	<-c.blockCh
	return false, errors.New("stop after recording entry")
}

func TestRecoverBeforeStartDoesNotLaunchDuplicateRun(t *testing.T) {
	baseDB := newLifecycleTestSQLite(t)
	require.NoError(t, baseDB.AddSyncer("A"))
	require.NoError(t, baseDB.AddJob("job1", lifecycleMinimalJobJSON("job1", TableSync, JobPaused), "A"))

	cdb := &countingRunEntryDB{
		DB:        baseDB,
		enteredCh: make(chan struct{}, 4),
		blockCh:   make(chan struct{}),
	}
	factory := NewFactory(nil, NewMetaFactory(), base.NewSpecerFactory(), DefaultThriftMetaFactory)
	jm := NewJobManager(cdb, factory, "A")

	require.NoError(t, jm.Recover([]string{"job1"}))
	<-cdb.enteredCh

	startDone := make(chan error, 1)
	go func() {
		startDone <- jm.Start()
	}()

	// Give Start() time to iterate jm.jobs; it must NOT start a second Run() goroutine.
	time.Sleep(100 * time.Millisecond)
	require.Equal(t, int32(1), cdb.entries.Load())

	close(cdb.blockCh)
	require.NoError(t, jm.Stop())
	require.NoError(t, <-startDone)
}
