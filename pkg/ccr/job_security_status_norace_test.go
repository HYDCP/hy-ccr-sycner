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
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/prometheus/common/expfmt"
	"github.com/selectdb/ccr_syncer/pkg/ccr/base"
	"github.com/selectdb/ccr_syncer/pkg/storage"
	"github.com/selectdb/ccr_syncer/pkg/xerror"
	"github.com/selectdb/ccr_syncer/pkg/xmetrics"
	"github.com/stretchr/testify/require"
)

func TestRecoveredPausedJobRunReportsPausedStatus(t *testing.T) {
	db, err := storage.NewSQLiteDB(filepath.Join(t.TempDir(), "paused_run.db"))
	require.NoError(t, err)
	require.NoError(t, db.AddSyncer("127.0.0.1:19190"))

	raw, err := json.Marshal(map[string]any{
		"name":      "paused_run_job",
		"sync_type": TableSync,
		"state":     JobPaused,
		"src":       base.Spec{Frontend: base.Frontend{Host: "src", Port: "9030", ThriftPort: "9020"}, Database: "db1", Table: "t1"},
		"dest":      base.Spec{Frontend: base.Frontend{Host: "dest", Port: "9030", ThriftPort: "9020"}, Database: "db1", Table: "t1"},
	})
	require.NoError(t, err)
	require.NoError(t, db.AddJob("paused_run_job", string(raw), "127.0.0.1:19190"))

	p := NewJobProgress("paused_run_job", TableSync, db)
	p.PrevCommitSeq = 42
	p.NextWithPersist(42, TableIncrementalSync, Done, "")

	factory := NewFactory(nil, NewMetaFactory(), base.NewSpecerFactory(), DefaultThriftMetaFactory)
	job, err := NewJobFromJson(string(raw), db, factory)
	require.NoError(t, err)

	runDone := make(chan error, 1)
	go func() {
		runDone <- job.Run()
	}()

	require.Eventually(t, func() bool {
		st := job.Status()
		return st.State == "paused" && st.ProgressState == TableIncrementalSync.String() && st.CommitSeq == 42
	}, 2*time.Second, 10*time.Millisecond)

	job.Stop()
	require.NoError(t, <-runDone)
}

func TestRemoveJobCleansUpPrometheusMetrics(t *testing.T) {
	db, err := storage.NewSQLiteDB(filepath.Join(t.TempDir(), "remove_metrics.db"))
	require.NoError(t, err)
	require.NoError(t, db.AddSyncer("127.0.0.1:19190"))

	const jobName = "ccr_remove_job_metrics_cleanup_test"
	raw, err := json.Marshal(map[string]any{
		"name":      jobName,
		"sync_type": TableSync,
		"state":     JobPaused,
		"src":       base.Spec{Frontend: base.Frontend{Host: "src", Port: "9030", ThriftPort: "9020"}, Database: "db1", Table: "t1"},
		"dest":      base.Spec{Frontend: base.Frontend{Host: "dest", Port: "9030", ThriftPort: "9020"}, Database: "db1", Table: "t1"},
	})
	require.NoError(t, err)
	require.NoError(t, db.AddJob(jobName, string(raw), "127.0.0.1:19190"))

	p := NewJobProgress(jobName, TableSync, db)
	p.NextWithPersist(10, TableIncrementalSync, Done, "")

	factory := NewFactory(nil, NewMetaFactory(), base.NewSpecerFactory(), DefaultThriftMetaFactory)
	jm := NewJobManager(db, factory, "127.0.0.1:19190")
	require.NoError(t, jm.Recover([]string{jobName}))

	xmetrics.RecordError(jobName, xerror.NewWithoutStack(xerror.Normal, "sample"))
	xmetrics.RecordHandlingBinlog(jobName, 10)()
	xmetrics.UpdateJobSyncState(jobName, int(TableIncrementalSync), Done.State)
	xmetrics.UpdateJobLag(jobName, 5, 2.0)

	hasMetricsForJob := func(name string) bool {
		rec := httptest.NewRecorder()
		xmetrics.GetHttpHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		require.Equal(t, http.StatusOK, rec.Code)
		var parser expfmt.TextParser
		families, err := parser.TextToMetricFamilies(rec.Body)
		require.NoError(t, err)
		for _, fam := range families {
			for _, m := range fam.GetMetric() {
				for _, l := range m.GetLabel() {
					if l.GetName() == "name" && l.GetValue() == name {
						return true
					}
				}
			}
		}
		return false
	}

	require.True(t, hasMetricsForJob(jobName))
	require.NoError(t, jm.RemoveJob(jobName))

	require.Eventually(t, func() bool {
		return !hasMetricsForJob(jobName)
	}, 2*time.Second, 20*time.Millisecond, "deleting a job must clean up its Prometheus metrics")

	require.NoError(t, jm.Stop())
}
