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
// detector's checkptr instrumentation, so these end-to-end Job.Run tests only
// run without -race. See job_manager_startup_test.go for the -race suite.

package ccr

import (
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/selectdb/ccr_syncer/pkg/storage"
	"github.com/stretchr/testify/require"
)

type countingProgressDB struct {
	storage.DB
	isExistCalls atomic.Int32
	blockCh      chan struct{}
	enteredCh    chan struct{}
}

func (c *countingProgressDB) IsProgressExist(jobName string) (bool, error) {
	c.isExistCalls.Add(1)
	c.enteredCh <- struct{}{}
	<-c.blockCh
	return false, errors.New("stop after recording Run entry")
}

// Regression test converted from audit proof TestG1_X04_RecoverBeforeStartLaunchesDuplicateRunGoroutines:
// whether Recover() or JobManager.Start() executes first, the same *Job instance enters Job.Run() only once.
func TestRecoverBeforeStartEntersJobRunOnce(t *testing.T) {
	baseDB := startupTestSQLite(t)
	require.NoError(t, baseDB.AddSyncer("A"))
	require.NoError(t, baseDB.AddJob("job1", startupTestJobJSON("job1"), "A"))

	cdb := &countingProgressDB{
		DB:        baseDB,
		blockCh:   make(chan struct{}),
		enteredCh: make(chan struct{}, 4),
	}

	jm := NewJobManager(cdb, startupTestFactory(), "A")

	// Step 1: Recover runs BEFORE JobManager.Start()
	require.NoError(t, jm.Recover([]string{"job1"}))
	select {
	case <-cdb.enteredCh:
	case <-time.After(2 * time.Second):
		t.Fatal("expected first Run() goroutine to enter IsProgressExist")
	}

	// Step 2: JobManager.Start() must NOT launch a second concurrent Job.Run() on the same *Job
	startDone := make(chan error, 1)
	go func() {
		startDone <- jm.Start()
	}()

	select {
	case <-cdb.enteredCh:
		t.Fatal("same *Job instance entered Job.Run() a second time")
	case <-time.After(150 * time.Millisecond):
	}

	// Step 3: Even a direct duplicate Job.Run() call while running must be skipped
	jm.lock.RLock()
	job := jm.jobs["job1"]
	jm.lock.RUnlock()
	require.NoError(t, job.Run())

	require.Equal(t, int32(1), cdb.isExistCalls.Load())

	close(cdb.blockCh)
	require.NoError(t, jm.Stop())
	require.NoError(t, <-startDone)
}
