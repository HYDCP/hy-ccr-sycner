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
// detector's checkptr instrumentation, so this test only runs without -race.

package ccr

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/selectdb/ccr_syncer/pkg/ccr/base"
	"github.com/selectdb/ccr_syncer/pkg/storage"
	"github.com/stretchr/testify/require"
)

// runTestDB fails IsProgressExist, so Job.Run returns an error before syncing.
type runTestDB struct{ storage.DB }

func (runTestDB) IsProgressExist(string) (bool, error) { return false, errors.New("meta db down") }
func (runTestDB) GetJobInfo(name string) (string, error) {
	data, err := json.Marshal(&Job{Name: name, State: JobRunning})
	return string(data), err
}
func (runTestDB) UpdateJob(string, string) error { return nil }
func (runTestDB) RemoveJob(string) error         { return nil }

func TestRunJobRecordsPanicAndRunError(t *testing.T) {
	jm := NewJobManager(nil, nil, "test-syncer")

	// A nil meta db makes Job.Run panic; runJob recovers it.
	panicJob := &Job{Name: "panic_job"}
	jm.runJob(panicJob)
	jm.wg.Wait()
	status := panicJob.Status()
	require.True(t, status.Panicked)
	require.Equal(t, int64(1), status.ConsecutiveFailures)
	require.Equal(t, "unknown", status.LastErrorCategory)
	require.True(t, strings.HasPrefix(status.LastError, "panic: "), status.LastError)

	// A Run error ends the job goroutine for good too, so it counts as panicked.
	failedJob := &Job{Name: "failed_job", db: runTestDB{}}
	jm.runJob(failedJob)
	jm.wg.Wait()
	status = failedJob.Status()
	require.True(t, status.Panicked)
	require.Equal(t, int64(1), status.ConsecutiveFailures)
	require.Contains(t, status.LastError, "meta db down")
}

func TestEarlyExitAfterIsProgressExistFailureAllowsRepeatedForceFullsync(t *testing.T) {
	factory := NewFactory(nil, NewMetaFactory(), base.NewSpecerFactory(), DefaultThriftMetaFactory)
	jm := NewJobManager(runTestDB{}, factory, "test-syncer")

	require.NoError(t, jm.Recover([]string{"early_exit_job"}))
	jm.wg.Wait()

	// Add an unrelated healthy job to verify manager-wide operations remain unblocked.
	healthyJob := newControlTestJob("healthy_job", runTestDB{}, true)
	registerTestJobs(jm, healthyJob)

	requireDoneWithin(t, 2*time.Second, func() {
		// Two consecutive force_fullsync requests on the early-exited job must both return
		// promptly with clear errors instead of blocking on a full InterruptCh.
		for i := 0; i < 2; i++ {
			err := jm.SkipBinlog("early_exit_job", SkipBinlogParams{SkipBy: SkipByFullSync})
			require.Error(t, err)
			require.Contains(t, err.Error(), "exited")
		}

		// Other jobs remain manageable.
		require.NoError(t, jm.Pause("healthy_job"))
		require.NoError(t, jm.Resume("healthy_job"))
		require.NoError(t, jm.SkipBinlog("healthy_job", SkipBinlogParams{SkipBy: SkipByFullSync}))

		// Deleting the early-exited job removes it immediately from the manager.
		require.NoError(t, jm.RemoveJob("early_exit_job"))
		_, err := jm.GetJobStatus("early_exit_job")
		require.Error(t, err)
	})
}
