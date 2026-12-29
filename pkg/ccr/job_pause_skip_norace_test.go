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
// detector's checkptr instrumentation, so this end-to-end JobManager.Recover
// startup-pause test runs without -race (while the race-enabled counterpart in
// job_pause_skip_test.go exercises job.runJobLoop directly under -race).

package ccr

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestJobManagerRecoverPauseBeforeProgressInitialized(t *testing.T) {
	f, hdb, seedJob, _, backupCalls := newPauseSkipFullSyncFixture(t, DBSync)

	inLoad := make(chan struct{})
	allowLoad := make(chan struct{})
	var loadOnce sync.Once

	hdb.mu.Lock()
	hdb.onGetProgress = func(jobName string) (string, error) {
		loadOnce.Do(func() { close(inLoad) })
		<-allowLoad
		return hdb.DB.GetProgress(jobName)
	}
	hdb.mu.Unlock()

	jm := NewJobManager(hdb, f.factory, "127.0.0.1:9190")
	require.NoError(t, jm.Recover([]string{seedJob.Name}))

	<-inLoad
	require.NotPanics(t, func() {
		require.NoError(t, jm.Pause(seedJob.Name))
	})

	status, err := jm.GetJobStatus(seedJob.Name)
	require.NoError(t, err)
	require.Equal(t, "paused", status.State)
	require.Equal(t, JobPaused, loadPersistedJob(t, hdb, seedJob.Name).State)

	close(allowLoad)
	require.Eventually(t, func() bool {
		st, err := jm.GetJobStatus(seedJob.Name)
		return err == nil && st.CommitSeq == 101 && st.ProgressState == DBIncrementalSync.String()
	}, 3*time.Second, 10*time.Millisecond)

	status, err = jm.GetJobStatus(seedJob.Name)
	require.NoError(t, err)
	require.Equal(t, "paused", status.State)
	require.Equal(t, int32(0), backupCalls.Load())
	require.NoError(t, jm.Stop())
}
