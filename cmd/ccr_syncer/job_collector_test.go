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
package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/common/expfmt"
	"github.com/selectdb/ccr_syncer/pkg/ccr"
	"github.com/selectdb/ccr_syncer/pkg/ccr/base"
	"github.com/selectdb/ccr_syncer/pkg/rpc"
	"github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/frontendservice"
	tstatus "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/status"
	"github.com/selectdb/ccr_syncer/pkg/storage"
	"github.com/selectdb/ccr_syncer/pkg/xmetrics"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
)

// The collector only needs these three reads. Leave unrelated DB methods unused.
type jobCollectorTestDB struct {
	storage.DB
	jobName  string
	jobInfo  string
	progress string
}

func (db *jobCollectorTestDB) GetStampAndJobs(string) (int64, []string, error) {
	return 0, []string{db.jobName}, nil
}

func (db *jobCollectorTestDB) GetJobInfo(string) (string, error) {
	return db.jobInfo, nil
}

func (db *jobCollectorTestDB) GetProgress(string) (string, error) {
	return db.progress, nil
}

// Adapt only the lag method: the generated FE mock predates other RPC signatures.
type jobCollectorTestFeRPC struct {
	rpc.IFeRpc
	mock *ccr.MockIFeRpc
}

func (fe *jobCollectorTestFeRPC) GetBinlogLag(spec *base.Spec, commitSeq int64) (*frontendservice.TGetBinlogLagResult_, error) {
	return fe.mock.GetBinlogLag(spec, commitSeq)
}

// Metric vectors are global, so use distinct labels even with go test -count.
var jobCollectorTestSequence uint64

func TestJobCollectorUpdateMetrics(t *testing.T) {
	for _, tc := range []struct {
		name       string
		status     tstatus.TStatusCode
		rpcErr     error
		factoryErr error
	}{
		{name: "ok", status: tstatus.TStatusCode_OK},
		{name: "table_not_found", status: tstatus.TStatusCode_BINLOG_NOT_FOUND_TABLE},
		{name: "binlog_too_old", status: tstatus.TStatusCode_BINLOG_TOO_OLD_COMMIT_SEQ},
		{name: "rpc_error", rpcErr: errors.New("lag RPC failed")},
		{name: "factory_error", factoryErr: errors.New("FE RPC creation failed")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, existingMetrics := range []bool{false, true} {
				t.Run(fmt.Sprintf("existing_metrics=%t", existingMetrics), func(t *testing.T) {
					ctrl := gomock.NewController(t)
					rpcFactory := ccr.NewMockIRpcFactory(ctrl)
					feRPC := ccr.NewMockIFeRpc(ctrl)
					lagRPC := &jobCollectorTestFeRPC{mock: feRPC}
					jobName := fmt.Sprintf("%s/%d", t.Name(), atomic.AddUint64(&jobCollectorTestSequence, 1))
					src := base.Spec{Frontend: base.Frontend{Host: "source-fe"}, Table: "source_table"}
					jobJSON, err := json.Marshal(&ccr.Job{Name: jobName, State: ccr.JobRunning, Src: src})
					require.NoError(t, err)
					db := &jobCollectorTestDB{jobName: jobName, jobInfo: string(jobJSON)}
					collector := NewJobCollector(db, "syncer", &ccr.Factory{IRpcFactory: rpcFactory}, nil)
					progress := &ccr.JobProgress{PrevCommitSeq: 100, CommitSeq: 100}
					setProgress := func(state ccr.SyncState, subState ccr.SubSyncState) {
						progress.SyncState = state
						progress.SubSyncState = subState
						data, err := json.Marshal(progress)
						require.NoError(t, err)
						db.progress = string(data)
					}

					if existingMetrics {
						setProgress(ccr.TableIncrementalSync, ccr.Done)
						rpcFactory.EXPECT().NewFeRpc(gomock.Eq(&src)).Return(lagRPC, nil)
						feRPC.EXPECT().GetBinlogLag(gomock.Eq(&src), progress.PrevCommitSeq).
							Return(jobCollectorLagResponse(23, 7000), nil)
						require.NoError(t, collector.updateMetrics())
						require.Equal(t, map[string]float64{
							"ccr_job_running_sync_state":     float64(ccr.TableIncrementalSync),
							"ccr_job_running_sub_sync_state": float64(ccr.Done.State),
							"ccr_job_running_lag_total":      23,
							"ccr_job_running_lag_seconds":    7,
						}, jobCollectorMetrics(t, jobName))
					}

					setProgress(ccr.TableFullSync, ccr.BeginCreateSnapshot)
					if tc.factoryErr != nil {
						rpcFactory.EXPECT().NewFeRpc(gomock.Eq(&src)).Return(nil, tc.factoryErr)
					} else {
						rpcFactory.EXPECT().NewFeRpc(gomock.Eq(&src)).Return(lagRPC, nil)
						var response *frontendservice.TGetBinlogLagResult_
						if tc.rpcErr == nil {
							if tc.status == tstatus.TStatusCode_OK {
								response = jobCollectorLagResponse(11, 3000)
							} else {
								// FE error responses have no usable lag fields.
								response = &frontendservice.TGetBinlogLagResult_{
									Status: &tstatus.TStatus{StatusCode: tc.status},
								}
							}
						}
						feRPC.EXPECT().GetBinlogLag(gomock.Eq(&src), progress.PrevCommitSeq).
							Return(response, tc.rpcErr)
					}
					require.NoError(t, collector.updateMetrics())

					want := map[string]float64{
						"ccr_job_running_sync_state":     float64(ccr.TableFullSync),
						"ccr_job_running_sub_sync_state": float64(ccr.BeginCreateSnapshot.State),
					}
					if tc.status == tstatus.TStatusCode_OK && tc.rpcErr == nil && tc.factoryErr == nil {
						want["ccr_job_running_lag_total"] = 11
						want["ccr_job_running_lag_seconds"] = 3
					} else if existingMetrics {
						want["ccr_job_running_lag_total"] = 23
						want["ccr_job_running_lag_seconds"] = 7
					}
					// On an initial failure, state metrics exist but lag metrics must not be fabricated.
					require.Equal(t, want, jobCollectorMetrics(t, jobName))
				})
			}
		})
	}
}

func jobCollectorLagResponse(lag, intervalMs int64) *frontendservice.TGetBinlogLagResult_ {
	nextTimestamp := int64(1000)
	lastTimestamp := nextTimestamp + intervalMs
	var nextCommitSeq int64
	if lag > 0 {
		nextCommitSeq = 100 + lag
	}
	return &frontendservice.TGetBinlogLagResult_{
		Status:              &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
		Lag:                 &lag,
		NextCommitSeq:       &nextCommitSeq,
		NextBinlogTimestamp: &nextTimestamp,
		LastBinlogTimestamp: &lastTimestamp,
	}
}

func jobCollectorMetrics(t *testing.T, jobName string) map[string]float64 {
	t.Helper()
	response := httptest.NewRecorder()
	xmetrics.GetHttpHandler().ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	require.Equal(t, http.StatusOK, response.Code)
	var parser expfmt.TextParser
	families, err := parser.TextToMetricFamilies(response.Body)
	require.NoError(t, err)
	values := make(map[string]float64)
	for _, name := range []string{
		"ccr_job_running_sync_state", "ccr_job_running_sub_sync_state",
		"ccr_job_running_lag_total", "ccr_job_running_lag_seconds",
	} {
		for _, metric := range families[name].GetMetric() {
			for _, label := range metric.GetLabel() {
				if label.GetName() == "name" && label.GetValue() == jobName {
					values[name] = metric.GetGauge().GetValue()
				}
			}
		}
	}
	return values
}

// lagTestDB serves several jobs; a job without info fails to load.
type lagTestDB struct {
	storage.DB
	jobs     []string
	listErr  error
	infos    map[string]string
	progress string
}

func (db *lagTestDB) GetStampAndJobs(string) (int64, []string, error) {
	return 0, db.jobs, db.listErr
}

func (db *lagTestDB) GetJobInfo(name string) (string, error) {
	if info, ok := db.infos[name]; ok {
		return info, nil
	}
	return "", errors.New("job info not found")
}

func (db *lagTestDB) GetProgress(string) (string, error) {
	return db.progress, nil
}

// lagTestFeRPC answers GetBinlogLag per source table.
type lagTestFeRPC struct {
	rpc.IFeRpc
	lags map[string]*frontendservice.TGetBinlogLagResult_
}

func (fe *lagTestFeRPC) GetBinlogLag(spec *base.Spec, _ int64) (*frontendservice.TGetBinlogLagResult_, error) {
	if resp, ok := fe.lags[spec.Table]; ok {
		return resp, nil
	}
	return nil, errors.New("lag RPC failed")
}

type lagTestRPCFactory struct{ fe rpc.IFeRpc }

func (f *lagTestRPCFactory) NewFeRpc(*base.Spec) (rpc.IFeRpc, error) { return f.fe, nil }
func (f *lagTestRPCFactory) NewBeRpc(*base.Backend) (rpc.IBeRpc, error) {
	return nil, errors.New("unused")
}

func TestJobCollectorPublishesWholeLagSnapshots(t *testing.T) {
	prefix := fmt.Sprintf("lag_snapshot_%d_", atomic.AddUint64(&jobCollectorTestSequence, 1))
	jobInfo := func(name string) string {
		data, err := json.Marshal(&ccr.Job{Name: prefix + name, State: ccr.JobRunning, Src: base.Spec{Table: name}})
		require.NoError(t, err)
		return string(data)
	}
	progress, err := json.Marshal(&ccr.JobProgress{SyncState: ccr.TableIncrementalSync, SubSyncState: ccr.Done, PrevCommitSeq: 100, CommitSeq: 100})
	require.NoError(t, err)
	db := &lagTestDB{
		jobs:     []string{prefix + "ok", prefix + "flaky", prefix + "gone"},
		infos:    map[string]string{prefix + "ok": jobInfo("ok"), prefix + "flaky": jobInfo("flaky"), prefix + "gone": jobInfo("gone")},
		progress: string(progress),
	}
	fe := &lagTestFeRPC{lags: map[string]*frontendservice.TGetBinlogLagResult_{
		"ok":    jobCollectorLagResponse(5, 2000),
		"flaky": jobCollectorLagResponse(6, 3000),
		"gone":  jobCollectorLagResponse(7, 4000),
	}}
	var published []*ccr.JobLagSnapshot
	collector := NewJobCollector(db, "syncer", &ccr.Factory{IRpcFactory: &lagTestRPCFactory{fe: fe}},
		func(snapshot *ccr.JobLagSnapshot) { published = append(published, snapshot) })

	before := time.Now().UnixMilli()
	require.NoError(t, collector.updateMetrics())
	require.Len(t, published, 1)
	first := published[0]
	require.GreaterOrEqual(t, first.GeneratedAt, before)
	require.Len(t, first.Jobs, 3)
	okLag := first.Jobs[prefix+"ok"]
	require.Equal(t, int64(5), okLag.Lag)
	require.Equal(t, int64(105), okLag.NextCommitSeq)
	require.Equal(t, int64(1000), okLag.NextBinlogTimestampMs)
	require.Equal(t, int64(3000), okLag.LastBinlogTimestampMs)
	require.Equal(t, int64(100), okLag.CommitSeq)
	require.GreaterOrEqual(t, okLag.ComputedAt, before)
	require.Empty(t, okLag.Error)
	firstFlaky := first.Jobs[prefix+"flaky"]
	require.Equal(t, int64(106), firstFlaky.NextCommitSeq)
	require.Equal(t, int64(4000), firstFlaky.LastBinlogTimestampMs)

	// Round 2: ok is caught up (next_commit_seq=0, last_binlog_timestamp=-1),
	// the flaky lag RPC fails (keeping previous position values with lag_error),
	// gone is no longer on this syncer, and the info of a new job cannot be loaded.
	fe.lags["ok"] = jobCollectorLagResponse(0, 0)
	fe.lags["ok"].NextBinlogTimestamp = func() *int64 { v := int64(-1); return &v }()
	fe.lags["ok"].LastBinlogTimestamp = func() *int64 { v := int64(-1); return &v }()
	delete(fe.lags, "flaky")
	db.jobs = []string{prefix + "ok", prefix + "flaky", prefix + "new"}
	require.NoError(t, collector.updateMetrics())
	require.Len(t, published, 2)
	second := published[1]
	require.Len(t, second.Jobs, 3)
	require.Equal(t, int64(0), second.Jobs[prefix+"ok"].Lag)
	require.Equal(t, int64(0), second.Jobs[prefix+"ok"].NextCommitSeq)
	require.Equal(t, int64(-1), second.Jobs[prefix+"ok"].NextBinlogTimestampMs)
	require.Equal(t, int64(-1), second.Jobs[prefix+"ok"].LastBinlogTimestampMs)
	flaky := second.Jobs[prefix+"flaky"]
	require.Equal(t, firstFlaky.Lag, flaky.Lag)
	require.Equal(t, firstFlaky.NextCommitSeq, flaky.NextCommitSeq)
	require.Equal(t, firstFlaky.NextBinlogTimestampMs, flaky.NextBinlogTimestampMs)
	require.Equal(t, firstFlaky.LastBinlogTimestampMs, flaky.LastBinlogTimestampMs)
	require.Equal(t, firstFlaky.ComputedAt, flaky.ComputedAt)
	require.Contains(t, flaky.Error, "lag RPC failed")
	newJob := second.Jobs[prefix+"new"]
	require.Zero(t, newJob.ComputedAt)
	require.Zero(t, newJob.NextCommitSeq)
	require.Zero(t, newJob.LastBinlogTimestampMs)
	require.Contains(t, newJob.Error, "job info not found")
	require.NotContains(t, second.Jobs, prefix+"gone")

	// The published snapshot is replaced, never modified.
	require.Len(t, first.Jobs, 3)
	require.Equal(t, okLag, first.Jobs[prefix+"ok"])
	require.Empty(t, first.Jobs[prefix+"flaky"].Error)

	// Round 3: caught up (lag=0, next_binlog_timestamp=-1) while source still has
	// a latest binlog (last_binlog_timestamp > 0): preserve last_binlog_timestamp_ms
	// and clamp Prometheus lag_seconds to 0.
	fe.lags["ok"] = jobCollectorLagResponse(0, 0)
	fe.lags["ok"].NextBinlogTimestamp = func() *int64 { v := int64(-1); return &v }()
	fe.lags["ok"].LastBinlogTimestamp = func() *int64 { v := int64(8500); return &v }()
	require.NoError(t, collector.updateMetrics())
	require.Len(t, published, 3)
	thirdOk := published[2].Jobs[prefix+"ok"]
	require.Equal(t, int64(0), thirdOk.Lag)
	require.Equal(t, int64(0), thirdOk.NextCommitSeq)
	require.Equal(t, int64(-1), thirdOk.NextBinlogTimestampMs)
	require.Equal(t, int64(8500), thirdOk.LastBinlogTimestampMs)
	require.Equal(t, float64(0), jobCollectorMetrics(t, prefix+"ok")["ccr_job_running_lag_seconds"])

	// A round that cannot list the jobs keeps the previous snapshot.
	db.listErr = errors.New("meta db down")
	require.Error(t, collector.updateMetrics())
	require.Len(t, published, 3)
}

func TestJobCollectorCleansStalePrometheusMetricsAndHandlesNilStatus(t *testing.T) {
	prefix := fmt.Sprintf("stale_metrics_%d_", atomic.AddUint64(&jobCollectorTestSequence, 1))
	jobInfo := func(name string) string {
		data, err := json.Marshal(&ccr.Job{Name: prefix + name, State: ccr.JobRunning, Src: base.Spec{Table: name}})
		require.NoError(t, err)
		return string(data)
	}
	progress, err := json.Marshal(&ccr.JobProgress{SyncState: ccr.TableIncrementalSync, SubSyncState: ccr.Done, CommitSeq: 100})
	require.NoError(t, err)

	db := &lagTestDB{
		jobs: []string{prefix + "keep", prefix + "evicted", prefix + "nil_status", prefix + "nil_resp"},
		infos: map[string]string{
			prefix + "keep":       jobInfo("keep"),
			prefix + "evicted":    jobInfo("evicted"),
			prefix + "nil_status": jobInfo("nil_status"),
			prefix + "nil_resp":   jobInfo("nil_resp"),
		},
		progress: string(progress),
	}
	fe := &lagTestFeRPC{lags: map[string]*frontendservice.TGetBinlogLagResult_{
		"keep":       jobCollectorLagResponse(3, 1000),
		"evicted":    jobCollectorLagResponse(8, 4000),
		"nil_status": {},  // nil Status must not panic or fabricate lag=0
		"nil_resp":   nil, // nil response must not panic or fabricate lag=0
	}}
	var published []*ccr.JobLagSnapshot
	collector := NewJobCollector(db, "syncer", &ccr.Factory{IRpcFactory: &lagTestRPCFactory{fe: fe}},
		func(snapshot *ccr.JobLagSnapshot) { published = append(published, snapshot) })

	t.Cleanup(func() {
		xmetrics.DeleteJobMetrics(prefix + "keep")
		xmetrics.DeleteJobMetrics(prefix + "evicted")
		xmetrics.DeleteJobMetrics(prefix + "nil_status")
		xmetrics.DeleteJobMetrics(prefix + "nil_resp")
	})

	require.NotPanics(t, func() {
		require.NoError(t, collector.updateMetrics())
	})
	require.Len(t, published, 1)
	require.Contains(t, published[0].Jobs[prefix+"nil_status"].Error, "empty status")
	require.NotContains(t, jobCollectorMetrics(t, prefix+"nil_status"), "ccr_job_running_lag_total")
	require.Contains(t, published[0].Jobs[prefix+"nil_resp"].Error, "empty response")
	require.NotContains(t, jobCollectorMetrics(t, prefix+"nil_resp"), "ccr_job_running_lag_total")
	require.Equal(t, float64(8), jobCollectorMetrics(t, prefix+"evicted")["ccr_job_running_lag_total"])
	require.Equal(t, float64(3), jobCollectorMetrics(t, prefix+"keep")["ccr_job_running_lag_total"])

	// Round 2: evicted job is removed/migrated away. Its Prometheus series must be deleted.
	db.jobs = []string{prefix + "keep"}
	require.NoError(t, collector.updateMetrics())

	require.Empty(t, jobCollectorMetrics(t, prefix+"evicted"), "evicted job metrics must be cleaned up")
	require.Empty(t, jobCollectorMetrics(t, prefix+"nil_status"), "removed job metrics must be cleaned up")
	require.Empty(t, jobCollectorMetrics(t, prefix+"nil_resp"), "removed nil_resp job metrics must be cleaned up")
	require.Equal(t, float64(3), jobCollectorMetrics(t, prefix+"keep")["ccr_job_running_lag_total"])
}

type multiJobProgressDB struct {
	storage.DB
	jobs       []string
	infos      map[string]string
	progresses map[string]string
}

func (db *multiJobProgressDB) GetStampAndJobs(string) (int64, []string, error) {
	return 0, db.jobs, nil
}

func (db *multiJobProgressDB) GetJobInfo(name string) (string, error) {
	if info, ok := db.infos[name]; ok {
		return info, nil
	}
	return "", errors.New("job info not found")
}

func (db *multiJobProgressDB) GetProgress(name string) (string, error) {
	if progress, ok := db.progresses[name]; ok {
		return progress, nil
	}
	return "", errors.New("job progress not found")
}

type callbackFeRPC struct {
	rpc.IFeRpc
	fn func(spec *base.Spec, commitSeq int64) (*frontendservice.TGetBinlogLagResult_, error)
}

func (fe *callbackFeRPC) GetBinlogLag(spec *base.Spec, commitSeq int64) (*frontendservice.TGetBinlogLagResult_, error) {
	return fe.fn(spec, commitSeq)
}

func TestJobCollectorUsesPrevCommitSeqForLagQuery(t *testing.T) {
	jobName := fmt.Sprintf("prev_seq_job_%d", atomic.AddUint64(&jobCollectorTestSequence, 1))
	src := base.Spec{Frontend: base.Frontend{Host: "fe-1", Port: "9030", ThriftPort: "9020"}, Database: "db1", Table: "t1", TableId: 10}
	jobJSON, err := json.Marshal(&ccr.Job{Name: jobName, Id: "job-id-1", State: ccr.JobRunning, Src: src})
	require.NoError(t, err)

	db := &multiJobProgressDB{
		jobs:       []string{jobName},
		infos:      map[string]string{jobName: string(jobJSON)},
		progresses: map[string]string{},
	}

	var queriedSeqs []int64
	const latestSeq = int64(102)
	var nextTsOverride, lastTsOverride int64
	fe := &callbackFeRPC{fn: func(spec *base.Spec, prevSeq int64) (*frontendservice.TGetBinlogLagResult_, error) {
		queriedSeqs = append(queriedSeqs, prevSeq)
		lag := latestSeq - prevSeq
		if lag < 0 {
			lag = 0
		}
		var nextSeq int64
		if lag > 0 {
			nextSeq = prevSeq + 1
		}
		nextTs := nextTsOverride
		lastTs := lastTsOverride
		return &frontendservice.TGetBinlogLagResult_{
			Status:              &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
			Lag:                 &lag,
			NextCommitSeq:       &nextSeq,
			NextBinlogTimestamp: &nextTs,
			LastBinlogTimestamp: &lastTs,
		}, nil
	}}

	var published []*ccr.JobLagSnapshot
	collector := NewJobCollector(db, "syncer", &ccr.Factory{IRpcFactory: &lagTestRPCFactory{fe: fe}},
		func(snapshot *ccr.JobLagSnapshot) { published = append(published, snapshot) })

	// 1. In-flight last binlog: PrevCommitSeq=101, CommitSeq=102 -> FE must be queried with 101 (lag=1).
	inFlight, err := json.Marshal(&ccr.JobProgress{
		SyncState:     ccr.TableIncrementalSync,
		SubSyncState:  ccr.IngestBinlog,
		PrevCommitSeq: 101,
		CommitSeq:     102,
		SyncId:        1001,
	})
	require.NoError(t, err)
	db.progresses[jobName] = string(inFlight)
	nextTsOverride, lastTsOverride = 1735000000000, 1735000005000
	require.NoError(t, collector.updateMetrics())
	require.Equal(t, []int64{101}, queriedSeqs)
	got := published[0].Jobs[jobName]
	require.Equal(t, int64(1), got.Lag)
	require.Equal(t, int64(101), got.CommitSeq)
	require.Equal(t, int64(102), got.NextCommitSeq)
	require.Equal(t, float64(1), jobCollectorMetrics(t, jobName)["ccr_job_running_lag_total"])
	require.Equal(t, float64(5), jobCollectorMetrics(t, jobName)["ccr_job_running_lag_seconds"])

	// 2. After commit Done(): PrevCommitSeq=102, CommitSeq=102 -> FE queried with 102 (lag=0).
	// Also verify next_binlog_timestamp=0 placeholder yields lag_seconds=0 even when last_binlog_timestamp > 0.
	doneProg, err := json.Marshal(&ccr.JobProgress{
		SyncState:     ccr.TableIncrementalSync,
		SubSyncState:  ccr.Done,
		PrevCommitSeq: 102,
		CommitSeq:     102,
		SyncId:        1001,
	})
	require.NoError(t, err)
	db.progresses[jobName] = string(doneProg)
	nextTsOverride, lastTsOverride = 0, 1735000005000
	require.NoError(t, collector.updateMetrics())
	require.Equal(t, []int64{101, 102}, queriedSeqs)
	got = published[1].Jobs[jobName]
	require.Equal(t, int64(0), got.Lag)
	require.Equal(t, int64(102), got.CommitSeq)
	require.Equal(t, int64(0), got.NextCommitSeq)
	require.Equal(t, float64(0), jobCollectorMetrics(t, jobName)["ccr_job_running_lag_total"])
	require.Equal(t, float64(0), jobCollectorMetrics(t, jobName)["ccr_job_running_lag_seconds"])

	// 3. Newly created job in initial full sync (PrevCommitSeq=0, CommitSeq=50) -> queried with 0.
	// Also verify lag > 0 with placeholder next_binlog_timestamp=0 clamps lag_seconds to 0.
	initProg, err := json.Marshal(&ccr.JobProgress{
		SyncState:     ccr.TableFullSync,
		SubSyncState:  ccr.PersistRestoreInfo,
		PrevCommitSeq: 0,
		CommitSeq:     50,
		SyncId:        1001,
	})
	require.NoError(t, err)
	db.progresses[jobName] = string(initProg)
	nextTsOverride, lastTsOverride = 0, 1735000005000
	require.NoError(t, collector.updateMetrics())
	require.Equal(t, []int64{101, 102, 0}, queriedSeqs)
	require.Equal(t, float64(0), jobCollectorMetrics(t, jobName)["ccr_job_running_lag_seconds"])
}

func TestJobCollectorBoundedConcurrencyAndSlowJobIsolation(t *testing.T) {
	prefix := fmt.Sprintf("concurrent_collect_%d_", atomic.AddUint64(&jobCollectorTestSequence, 1))
	const totalJobs = 6
	const maxWorkers = 3

	progressBytes, err := json.Marshal(&ccr.JobProgress{
		SyncState:     ccr.TableIncrementalSync,
		SubSyncState:  ccr.Done,
		PrevCommitSeq: 50,
		CommitSeq:     50,
		SyncId:        100,
	})
	require.NoError(t, err)

	db := &multiJobProgressDB{
		jobs:       make([]string, 0, totalJobs),
		infos:      make(map[string]string, totalJobs),
		progresses: make(map[string]string, totalJobs),
	}
	for i := 0; i < totalJobs; i++ {
		table := fmt.Sprintf("t%d", i)
		if i == 0 {
			table = "slow"
		}
		name := prefix + table
		info, err := json.Marshal(&ccr.Job{
			Name:  name,
			State: ccr.JobRunning,
			Src:   base.Spec{Frontend: base.Frontend{Host: "fe"}, Database: "db", Table: table},
		})
		require.NoError(t, err)
		db.jobs = append(db.jobs, name)
		db.infos[name] = string(info)
		db.progresses[name] = string(progressBytes)
	}

	slowStarted := make(chan struct{})
	releaseSlow := make(chan struct{})
	fastDone := make(chan string, totalJobs)
	var inFlight int32
	var peakInFlight int32

	fe := &callbackFeRPC{fn: func(spec *base.Spec, _ int64) (*frontendservice.TGetBinlogLagResult_, error) {
		cur := atomic.AddInt32(&inFlight, 1)
		for {
			prev := atomic.LoadInt32(&peakInFlight)
			if cur <= prev || atomic.CompareAndSwapInt32(&peakInFlight, prev, cur) {
				break
			}
		}
		defer atomic.AddInt32(&inFlight, -1)

		if spec.Table == "slow" {
			close(slowStarted)
			<-releaseSlow
			return jobCollectorLagResponse(9, 2000), nil
		}
		// Small delay so multiple fast jobs overlap and exercise worker concurrency.
		time.Sleep(15 * time.Millisecond)
		fastDone <- spec.Table
		return jobCollectorLagResponse(1, 1000), nil
	}}

	var published *ccr.JobLagSnapshot
	collector := NewJobCollector(db, "syncer", &ccr.Factory{IRpcFactory: &lagTestRPCFactory{fe: fe}},
		func(snapshot *ccr.JobLagSnapshot) { published = snapshot })
	collector.maxConcurrency = maxWorkers

	roundDone := make(chan error, 1)
	go func() {
		roundDone <- collector.updateMetrics()
	}()

	// Wait until the slow job starts, then verify all 5 fast jobs finish while
	// the slow job is still blocked (impossible under serial collection).
	select {
	case <-slowStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("slow job did not start")
	}

	for i := 0; i < totalJobs-1; i++ {
		select {
		case <-fastDone:
		case <-time.After(5 * time.Second):
			t.Fatalf("fast jobs blocked behind slow job: only %d/%d finished", i, totalJobs-1)
		}
	}

	close(releaseSlow)
	select {
	case err := <-roundDone:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("updateMetrics did not complete after releasing slow job")
	}

	require.Greater(t, atomic.LoadInt32(&peakInFlight), int32(1))
	require.LessOrEqual(t, atomic.LoadInt32(&peakInFlight), int32(maxWorkers))
	require.NotNil(t, published)
	require.Len(t, published.Jobs, totalJobs)
	require.Equal(t, int64(9), published.Jobs[prefix+"slow"].Lag)
}

func TestJobCollectorSameNameRecreatedJobDoesNotInheritStaleLag(t *testing.T) {
	jobName := fmt.Sprintf("recreated_job_%d", atomic.AddUint64(&jobCollectorTestSequence, 1))
	oldSrc := base.Spec{Frontend: base.Frontend{Host: "fe-old", Port: "9030", ThriftPort: "9020"}, Database: "db_old", DbId: 1, Table: "t_old", TableId: 11}
	newSrc := base.Spec{Frontend: base.Frontend{Host: "fe-new", Port: "9030", ThriftPort: "9020"}, Database: "db_new", DbId: 2, Table: "t_new", TableId: 22}

	oldJobJSON, err := json.Marshal(&ccr.Job{Name: jobName, Id: "old-id", State: ccr.JobRunning, Src: oldSrc})
	require.NoError(t, err)
	newJobJSON, err := json.Marshal(&ccr.Job{Name: jobName, Id: "new-id", State: ccr.JobRunning, Src: newSrc})
	require.NoError(t, err)

	oldProgressJSON, err := json.Marshal(&ccr.JobProgress{SyncState: ccr.TableIncrementalSync, SubSyncState: ccr.Done, PrevCommitSeq: 101, CommitSeq: 101, SyncId: 1000})
	require.NoError(t, err)
	newProgressJSON, err := json.Marshal(&ccr.JobProgress{SyncState: ccr.TableFullSync, SubSyncState: ccr.BeginCreateSnapshot, PrevCommitSeq: 0, CommitSeq: 0, SyncId: 2000})
	require.NoError(t, err)

	db := &multiJobProgressDB{
		jobs:       []string{jobName},
		infos:      map[string]string{jobName: string(oldJobJSON)},
		progresses: map[string]string{jobName: string(oldProgressJSON)},
	}
	fe := &callbackFeRPC{fn: func(spec *base.Spec, _ int64) (*frontendservice.TGetBinlogLagResult_, error) {
		if spec.Host == "fe-old" {
			return jobCollectorLagResponse(42, 6000), nil
		}
		return nil, errors.New("new source unreachable")
	}}

	var published []*ccr.JobLagSnapshot
	collector := NewJobCollector(db, "syncer", &ccr.Factory{IRpcFactory: &lagTestRPCFactory{fe: fe}},
		func(snapshot *ccr.JobLagSnapshot) { published = append(published, snapshot) })

	// Round 1: old job succeeds.
	require.NoError(t, collector.updateMetrics())
	require.Len(t, published, 1)
	oldSnap := published[0].Jobs[jobName]
	require.Equal(t, int64(42), oldSnap.Lag)
	require.Equal(t, int64(101), oldSnap.CommitSeq)
	require.NotZero(t, oldSnap.ComputedAt)

	// Round 2: job is deleted and recreated under the same name with a different source,
	// and its first lag query fails. Must NOT inherit old lag/commit_seq/computed_at.
	db.infos[jobName] = string(newJobJSON)
	db.progresses[jobName] = string(newProgressJSON)
	require.NoError(t, collector.updateMetrics())
	require.Len(t, published, 2)
	recreatedFail := published[1].Jobs[jobName]
	require.Zero(t, recreatedFail.ComputedAt)
	require.Zero(t, recreatedFail.Lag)
	require.Zero(t, recreatedFail.CommitSeq)
	require.Zero(t, recreatedFail.NextCommitSeq)
	require.Zero(t, recreatedFail.NextBinlogTimestampMs)
	require.Zero(t, recreatedFail.LastBinlogTimestampMs)
	require.Contains(t, recreatedFail.Error, "new source unreachable")

	// Round 3: same-source recreation (only SyncId changes) after a successful round,
	// with failing lag query, must also NOT inherit previous instance's lag.
	db.infos[jobName] = string(oldJobJSON)
	db.progresses[jobName] = string(oldProgressJSON)
	require.NoError(t, collector.updateMetrics())
	require.Equal(t, int64(42), published[2].Jobs[jobName].Lag)
	require.NotZero(t, published[2].Jobs[jobName].ComputedAt)

	sameSrcNewSyncID, err := json.Marshal(&ccr.JobProgress{SyncState: ccr.TableFullSync, SubSyncState: ccr.BeginCreateSnapshot, PrevCommitSeq: 0, CommitSeq: 0, SyncId: 3000})
	require.NoError(t, err)
	db.progresses[jobName] = string(sameSrcNewSyncID)
	fe.fn = func(*base.Spec, int64) (*frontendservice.TGetBinlogLagResult_, error) {
		return nil, errors.New("recreated same-source lag failed")
	}
	require.NoError(t, collector.updateMetrics())
	sameSrcFail := published[3].Jobs[jobName]
	require.Zero(t, sameSrcFail.ComputedAt)
	require.Zero(t, sameSrcFail.Lag)
	require.Zero(t, sameSrcFail.CommitSeq)
	require.Contains(t, sameSrcFail.Error, "recreated same-source lag failed")

	// Round 4: recreated with different source while progress is not yet written
	// (GetProgress fails) must not inherit any previous lag either.
	db.infos[jobName] = string(oldJobJSON)
	db.progresses[jobName] = string(oldProgressJSON)
	fe.fn = func(*base.Spec, int64) (*frontendservice.TGetBinlogLagResult_, error) {
		return jobCollectorLagResponse(15, 2000), nil
	}
	require.NoError(t, collector.updateMetrics())
	require.Equal(t, int64(15), published[4].Jobs[jobName].Lag)

	db.infos[jobName] = string(newJobJSON)
	delete(db.progresses, jobName)
	require.NoError(t, collector.updateMetrics())
	noProgressFail := published[5].Jobs[jobName]
	require.Zero(t, noProgressFail.ComputedAt)
	require.Zero(t, noProgressFail.Lag)
	require.Contains(t, noProgressFail.Error, "job progress not found")

	// Round 5: same-source recreation while progress is not yet written
	// (same fingerprint, res.syncId == 0) must NOT inherit previous instance's lag.
	db.infos[jobName] = string(oldJobJSON)
	db.progresses[jobName] = string(oldProgressJSON)
	fe.fn = func(*base.Spec, int64) (*frontendservice.TGetBinlogLagResult_, error) {
		return jobCollectorLagResponse(18, 2000), nil
	}
	require.NoError(t, collector.updateMetrics())
	require.Equal(t, int64(18), published[6].Jobs[jobName].Lag)
	require.Equal(t, int64(1000), published[6].Jobs[jobName].SyncId)

	delete(db.progresses, jobName)
	require.NoError(t, collector.updateMetrics())
	sameSrcNoProgressFail := published[7].Jobs[jobName]
	require.Zero(t, sameSrcNoProgressFail.ComputedAt)
	require.Zero(t, sameSrcNoProgressFail.Lag)
	require.Zero(t, sameSrcNoProgressFail.CommitSeq)
	require.Zero(t, sameSrcNoProgressFail.NextCommitSeq)
	require.Contains(t, sameSrcNoProgressFail.Error, "job progress not found")

	// Round 6: same-source recreation within the same second (colliding SyncId=1000)
	// with a new InstanceId must NOT inherit previous instance's lag.
	oldInstJSON, err := json.Marshal(&ccr.Job{Name: jobName, Id: "old-id", InstanceId: "inst-1", State: ccr.JobRunning, Src: oldSrc})
	require.NoError(t, err)
	newInstJSON, err := json.Marshal(&ccr.Job{Name: jobName, Id: "old-id", InstanceId: "inst-2", State: ccr.JobRunning, Src: oldSrc})
	require.NoError(t, err)
	db.infos[jobName] = string(oldInstJSON)
	db.progresses[jobName] = string(oldProgressJSON)
	require.NoError(t, collector.updateMetrics())
	require.Equal(t, int64(18), published[8].Jobs[jobName].Lag)

	db.infos[jobName] = string(newInstJSON)
	fe.fn = func(*base.Spec, int64) (*frontendservice.TGetBinlogLagResult_, error) {
		return nil, errors.New("same-second recreated lag failed")
	}
	require.NoError(t, collector.updateMetrics())
	sameSecFail := published[9].Jobs[jobName]
	require.Zero(t, sameSecFail.ComputedAt)
	require.Zero(t, sameSecFail.Lag)
	require.Zero(t, sameSecFail.CommitSeq)
	require.Contains(t, sameSecFail.Error, "same-second recreated lag failed")
}

func TestJobCollectorStopInterruptsQueuedWorkers(t *testing.T) {
	prefix := fmt.Sprintf("stop_interrupt_%d_", atomic.AddUint64(&jobCollectorTestSequence, 1))
	progressBytes, err := json.Marshal(&ccr.JobProgress{
		SyncState:     ccr.TableIncrementalSync,
		SubSyncState:  ccr.Done,
		PrevCommitSeq: 10,
		CommitSeq:     10,
		SyncId:        100,
	})
	require.NoError(t, err)

	db := &multiJobProgressDB{
		jobs:       make([]string, 0, 5),
		infos:      make(map[string]string, 5),
		progresses: make(map[string]string, 5),
	}
	for i := 0; i < 5; i++ {
		name := fmt.Sprintf("%sjob_%d", prefix, i)
		info, err := json.Marshal(&ccr.Job{
			Name:  name,
			State: ccr.JobRunning,
			Src:   base.Spec{Frontend: base.Frontend{Host: "fe"}, Database: "db", Table: fmt.Sprintf("t%d", i)},
		})
		require.NoError(t, err)
		db.jobs = append(db.jobs, name)
		db.infos[name] = string(info)
		db.progresses[name] = string(progressBytes)
	}

	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	var rpcCalls int32
	fe := &callbackFeRPC{fn: func(*base.Spec, int64) (*frontendservice.TGetBinlogLagResult_, error) {
		if atomic.AddInt32(&rpcCalls, 1) == 1 {
			close(firstStarted)
			<-releaseFirst
		}
		return jobCollectorLagResponse(1, 1000), nil
	}}

	published := false
	collector := NewJobCollector(db, "syncer", &ccr.Factory{IRpcFactory: &lagTestRPCFactory{fe: fe}},
		func(*ccr.JobLagSnapshot) { published = true })
	collector.maxConcurrency = 1

	done := make(chan error, 1)
	go func() {
		done <- collector.updateMetrics()
	}()

	select {
	case <-firstStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("first job did not start")
	}

	collector.Stop()
	// Repeated Stop must be idempotent.
	collector.Stop()
	close(releaseFirst)

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("updateMetrics did not return after Stop")
	}

	require.Equal(t, int32(1), atomic.LoadInt32(&rpcCalls), "queued jobs must not start after Stop")
	require.False(t, published, "partial snapshot must not be published after Stop")
}

func TestJobCollectorInFlightRoundDoesNotResurrectEvictedJobLag(t *testing.T) {
	prefix := fmt.Sprintf("inflight_evict_%d_", atomic.AddUint64(&jobCollectorTestSequence, 1))
	evictedName := prefix + "evicted"
	stableName := prefix + "stable"

	evictedInfo, err := json.Marshal(&ccr.Job{
		Name:       evictedName,
		Id:         "evicted-id",
		InstanceId: "inst-evicted-old",
		State:      ccr.JobRunning,
		Src:        base.Spec{Frontend: base.Frontend{Host: "fe"}, Database: "db", Table: "evicted"},
	})
	require.NoError(t, err)
	stableInfo, err := json.Marshal(&ccr.Job{
		Name:       stableName,
		Id:         "stable-id",
		InstanceId: "inst-stable",
		State:      ccr.JobRunning,
		Src:        base.Spec{Frontend: base.Frontend{Host: "fe"}, Database: "db", Table: "stable"},
	})
	require.NoError(t, err)
	progBytes, err := json.Marshal(&ccr.JobProgress{
		SyncState:     ccr.TableIncrementalSync,
		SubSyncState:  ccr.Done,
		PrevCommitSeq: 80,
		CommitSeq:     80,
		SyncId:        1000,
	})
	require.NoError(t, err)

	db := &multiJobProgressDB{
		jobs: []string{evictedName, stableName},
		infos: map[string]string{
			evictedName: string(evictedInfo),
			stableName:  string(stableInfo),
		},
		progresses: map[string]string{
			evictedName: string(progBytes),
			stableName:  string(progBytes),
		},
	}

	evictedStarted := make(chan struct{})
	releaseEvicted := make(chan struct{})
	fe := &callbackFeRPC{fn: func(spec *base.Spec, _ int64) (*frontendservice.TGetBinlogLagResult_, error) {
		if spec.Table == "evicted" {
			close(evictedStarted)
			<-releaseEvicted
			return jobCollectorLagResponse(77, 5000), nil
		}
		return jobCollectorLagResponse(5, 1000), nil
	}}

	var currentGen uint64 = 10
	var published []*ccr.JobLagSnapshot
	collector := NewJobCollector(db, "syncer", &ccr.Factory{IRpcFactory: &lagTestRPCFactory{fe: fe}},
		func(snapshot *ccr.JobLagSnapshot) { published = append(published, snapshot) })
	collector.SetMutationGen(func() uint64 { return atomic.LoadUint64(&currentGen) })
	collector.maxConcurrency = 2

	roundDone := make(chan error, 1)
	go func() {
		roundDone <- collector.updateMetrics()
	}()

	select {
	case <-evictedStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("evicted job lag query did not start")
	}

	// Simulate RemoveJob/AddJob advancing the mutation generation while this round is in flight.
	atomic.StoreUint64(&currentGen, 11)
	close(releaseEvicted)

	select {
	case err := <-roundDone:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("collector round did not finish")
	}

	require.Len(t, published, 1)
	require.Equal(t, uint64(10), published[0].BaseGen, "in-flight snapshot must carry pre-round generation")

	// Next round starts after mutation and carries the newer generation.
	fe.fn = func(*base.Spec, int64) (*frontendservice.TGetBinlogLagResult_, error) {
		return jobCollectorLagResponse(5, 1000), nil
	}
	require.NoError(t, collector.updateMetrics())
	require.Len(t, published, 2)
	require.Equal(t, uint64(11), published[1].BaseGen)
}
