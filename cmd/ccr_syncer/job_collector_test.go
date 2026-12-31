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
					collector := NewJobCollector(db, "syncer", &ccr.Factory{IRpcFactory: rpcFactory})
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
	return &frontendservice.TGetBinlogLagResult_{
		Status:              &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
		Lag:                 &lag,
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

type lagTestRPCFactory struct{ fe rpc.IFeRpc }

func (f *lagTestRPCFactory) NewFeRpc(*base.Spec) (rpc.IFeRpc, error) { return f.fe, nil }
func (f *lagTestRPCFactory) NewBeRpc(*base.Backend) (rpc.IBeRpc, error) {
	return nil, errors.New("unused")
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
	collector := NewJobCollector(db, "syncer", &ccr.Factory{IRpcFactory: &lagTestRPCFactory{fe: fe}})

	t.Cleanup(func() {
		xmetrics.DeleteJobMetrics(prefix + "keep")
		xmetrics.DeleteJobMetrics(prefix + "evicted")
		xmetrics.DeleteJobMetrics(prefix + "nil_status")
		xmetrics.DeleteJobMetrics(prefix + "nil_resp")
	})

	require.NotPanics(t, func() {
		require.NoError(t, collector.updateMetrics())
	})
	require.NotContains(t, jobCollectorMetrics(t, prefix+"nil_status"), "ccr_job_running_lag_total")
	require.NotContains(t, jobCollectorMetrics(t, prefix+"nil_resp"), "ccr_job_running_lag_total")
	require.Equal(t, float64(ccr.TableIncrementalSync), jobCollectorMetrics(t, prefix+"nil_resp")["ccr_job_running_sync_state"])
	require.Equal(t, float64(8), jobCollectorMetrics(t, prefix+"evicted")["ccr_job_running_lag_total"])
	require.Equal(t, float64(3), jobCollectorMetrics(t, prefix+"keep")["ccr_job_running_lag_total"])

	// Round 2: evicted job is removed/migrated away. Its Prometheus series must be deleted.
	db.jobs = []string{prefix + "keep"}
	require.NoError(t, collector.updateMetrics())

	require.Empty(t, jobCollectorMetrics(t, prefix+"evicted"), "evicted job metrics must be cleaned up")
	require.Empty(t, jobCollectorMetrics(t, prefix+"nil_status"), "removed job metrics must be cleaned up")
	require.Empty(t, jobCollectorMetrics(t, prefix+"nil_resp"), "removed nil_resp job metrics must be cleaned up")
	require.Equal(t, float64(3), jobCollectorMetrics(t, prefix+"keep")["ccr_job_running_lag_total"])

	// Round 3: DB list failure must not falsely delete active job metrics.
	db.listErr = errors.New("meta db down")
	require.Error(t, collector.updateMetrics())
	require.Equal(t, float64(3), jobCollectorMetrics(t, prefix+"keep")["ccr_job_running_lag_total"])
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
	fe := &callbackFeRPC{fn: func(_ *base.Spec, prevSeq int64) (*frontendservice.TGetBinlogLagResult_, error) {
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

	collector := NewJobCollector(db, "syncer", &ccr.Factory{IRpcFactory: &lagTestRPCFactory{fe: fe}})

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
		time.Sleep(15 * time.Millisecond)
		fastDone <- spec.Table
		return jobCollectorLagResponse(1, 1000), nil
	}}

	collector := NewJobCollector(db, "syncer", &ccr.Factory{IRpcFactory: &lagTestRPCFactory{fe: fe}})
	collector.maxConcurrency = maxWorkers

	roundDone := make(chan error, 1)
	go func() {
		roundDone <- collector.updateMetrics()
	}()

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
	require.Equal(t, float64(9), jobCollectorMetrics(t, prefix+"slow")["ccr_job_running_lag_total"])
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

	collector := NewJobCollector(db, "syncer", &ccr.Factory{IRpcFactory: &lagTestRPCFactory{fe: fe}})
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
}
