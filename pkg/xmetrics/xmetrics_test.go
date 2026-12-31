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
package xmetrics

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/prometheus/common/expfmt"
	"github.com/selectdb/ccr_syncer/pkg/xerror"
	"github.com/stretchr/testify/require"
)

func scrapeJobMetricNames(t *testing.T, jobName string) map[string]bool {
	t.Helper()
	rec := httptest.NewRecorder()
	GetHttpHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	require.Equal(t, http.StatusOK, rec.Code)

	var parser expfmt.TextParser
	families, err := parser.TextToMetricFamilies(rec.Body)
	require.NoError(t, err)

	found := make(map[string]bool)
	for famName, fam := range families {
		for _, m := range fam.GetMetric() {
			for _, l := range m.GetLabel() {
				if l.GetName() == "name" && l.GetValue() == jobName {
					found[famName] = true
				}
			}
		}
	}
	return found
}

func TestDeleteJobMetricsRemovesAllPerJobSeries(t *testing.T) {
	const doomedJob = "xmetrics_test_doomed_job"
	const activeJob = "xmetrics_test_active_job"

	for _, jobName := range []string{doomedJob, activeJob} {
		RecordError(jobName, xerror.NewWithoutStack(xerror.FE, "fe timeout"))
		RecordHandlingBinlog(jobName, 123)()
		RecordJobProgressPersist(jobName)()
		UpdateJobSyncState(jobName, 501, 2)
		UpdateJobLag(jobName, 9, 4.5)
	}
	t.Cleanup(func() {
		DeleteJobMetrics(doomedJob)
		DeleteJobMetrics(activeJob)
	})

	expectedMetrics := []string{
		"ccr_error_total",
		"ccr_binlog_commit_seq",
		"ccr_handle_binlog_total",
		"ccr_handle_binlog_duration_seconds",
		"ccr_job_running_sync_state",
		"ccr_job_running_sub_sync_state",
		"ccr_job_running_lag_total",
		"ccr_job_running_lag_seconds",
		"ccr_job_progress_persist_total",
		"ccr_job_progress_persist_duration_seconds",
	}

	before := scrapeJobMetricNames(t, doomedJob)
	for _, metricName := range expectedMetrics {
		require.True(t, before[metricName], "expected metric %s before delete", metricName)
	}

	DeleteJobMetrics(doomedJob)

	afterDoomed := scrapeJobMetricNames(t, doomedJob)
	require.Empty(t, afterDoomed, "all per-job metrics for deleted job should be removed")

	afterActive := scrapeJobMetricNames(t, activeJob)
	for _, metricName := range expectedMetrics {
		require.True(t, afterActive[metricName], "active job metric %s must remain intact", metricName)
	}
}
