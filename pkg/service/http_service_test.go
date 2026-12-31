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
// under the License.
package service

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/selectdb/ccr_syncer/pkg/ccr"
	"github.com/selectdb/ccr_syncer/pkg/ccr/base"
	"github.com/selectdb/ccr_syncer/pkg/rpc"
	"github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/frontendservice"
	tstatus "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/status"
	"github.com/selectdb/ccr_syncer/pkg/storage"
	"github.com/selectdb/ccr_syncer/pkg/version"
	"github.com/stretchr/testify/require"
)

func TestReleaseNodeInfoWithoutMigration(t *testing.T) {
	service := NewHttpServer("127.0.0.1", 9190, nil, ccr.NewJobManager(nil, nil, "test-syncer"))
	service.RegisterHandlers()
	response := httptest.NewRecorder()
	service.mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/node_info", nil))
	require.Equal(t, http.StatusOK, response.Code)
	var node struct {
		Success       bool   `json:"success"`
		Version       string `json:"version"`
		Host          string `json:"host"`
		Port          int    `json:"port"`
		UptimeSeconds int64  `json:"uptime_seconds"`
		Config        struct {
			DbType string `json:"db_type"`
		} `json:"config"`
		Resources struct {
			GoroutineCount int `json:"goroutine_count"`
		} `json:"resources"`
		Tasks struct {
			Total   int `json:"total"`
			Running int `json:"running"`
			Paused  int `json:"paused"`
		} `json:"tasks"`
	}
	require.NoError(t, json.NewDecoder(response.Body).Decode(&node))
	require.True(t, node.Success)
	require.Equal(t, version.GetVersion(), node.Version)
	require.Equal(t, "127.0.0.1", node.Host)
	require.Equal(t, 9190, node.Port)
	require.GreaterOrEqual(t, node.UptimeSeconds, int64(0))
	require.NotEmpty(t, node.Config.DbType)
	require.Positive(t, node.Resources.GoroutineCount)
	require.Zero(t, node.Tasks.Total)
	require.Zero(t, node.Tasks.Running)
	require.Zero(t, node.Tasks.Paused)

	response = httptest.NewRecorder()
	service.mux.ServeHTTP(response, httptest.NewRequest(http.MethodPost, "/invalidate_backends_cache", nil))
	require.Equal(t, http.StatusOK, response.Code)
	var invalidation struct {
		Success          bool `json:"success"`
		InvalidatedCount int  `json:"invalidated_count"`
	}
	require.NoError(t, json.NewDecoder(response.Body).Decode(&invalidation))
	require.True(t, invalidation.Success)
	require.Zero(t, invalidation.InvalidatedCount)

	for _, path := range []string{"/migrate", "/notify_update"} {
		response = httptest.NewRecorder()
		service.mux.ServeHTTP(response, httptest.NewRequest(http.MethodPost, path, strings.NewReader(`{}`)))
		require.Equal(t, http.StatusNotFound, response.Code, path)
	}
}

func TestInvalidateBackendsCacheHandlerRequestBody(t *testing.T) {
	tests := []struct {
		name        string
		method      string
		body        string
		wantSuccess bool
		wantCount   int
		wantStatus  int
		wantAllow   string
	}{
		{
			name:        "empty body invalidates all jobs",
			method:      http.MethodPost,
			body:        "",
			wantSuccess: true,
			wantCount:   0,
			wantStatus:  http.StatusOK,
		},
		{
			name:        "empty object invalidates all jobs",
			method:      http.MethodPost,
			body:        `{}`,
			wantSuccess: true,
			wantCount:   0,
			wantStatus:  http.StatusOK,
		},
		{
			name:        "valid named request reaches job manager",
			method:      http.MethodPost,
			body:        `{"name":"missing"}`,
			wantSuccess: false,
			wantCount:   0,
			wantStatus:  http.StatusOK,
		},
		{
			name:        "truncated json is rejected",
			method:      http.MethodPost,
			body:        `{"name":"missing"`,
			wantSuccess: false,
			wantCount:   0,
			wantStatus:  http.StatusBadRequest,
		},
		{
			name:        "json null is rejected",
			method:      http.MethodPost,
			body:        `null`,
			wantSuccess: false,
			wantCount:   0,
			wantStatus:  http.StatusBadRequest,
		},
		{
			name:        "trailing invalid data is rejected",
			method:      http.MethodPost,
			body:        `{} trailing`,
			wantSuccess: false,
			wantCount:   0,
			wantStatus:  http.StatusBadRequest,
		},
		{
			name:        "second json value is rejected",
			method:      http.MethodPost,
			body:        `{} {}`,
			wantSuccess: false,
			wantCount:   0,
			wantStatus:  http.StatusBadRequest,
		},
		{
			name:        "unknown field is rejected",
			method:      http.MethodPost,
			body:        `{"nmae":"missing"}`,
			wantSuccess: false,
			wantCount:   0,
			wantStatus:  http.StatusBadRequest,
		},
		{
			name:        "get is rejected before parsing",
			method:      http.MethodGet,
			body:        "",
			wantSuccess: false,
			wantCount:   0,
			wantStatus:  http.StatusMethodNotAllowed,
			wantAllow:   http.MethodPost,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			service := &HttpService{
				jobManager: ccr.NewJobManager(nil, nil, "test-syncer"),
			}
			request := httptest.NewRequest(tt.method, "/invalidate_backends_cache", strings.NewReader(tt.body))
			response := httptest.NewRecorder()

			service.invalidateBackendsCacheHandler(response, request)

			var got struct {
				Success          bool   `json:"success"`
				ErrorMsg         string `json:"error_msg"`
				InvalidatedCount int    `json:"invalidated_count"`
			}
			if err := json.NewDecoder(response.Body).Decode(&got); err != nil {
				t.Fatalf("decode response: %v", err)
			}
			if got.Success != tt.wantSuccess {
				t.Fatalf("success = %v, want %v; error = %q", got.Success, tt.wantSuccess, got.ErrorMsg)
			}
			if got.InvalidatedCount != tt.wantCount {
				t.Fatalf("invalidated_count = %d, want %d", got.InvalidatedCount, tt.wantCount)
			}
			if response.Code != tt.wantStatus {
				t.Fatalf("status = %d, want %d", response.Code, tt.wantStatus)
			}
			if allow := response.Header().Get("Allow"); allow != tt.wantAllow {
				t.Fatalf("Allow header = %q, want %q", allow, tt.wantAllow)
			}
			if !tt.wantSuccess && got.ErrorMsg == "" {
				t.Fatal("expected a non-empty error message")
			}
		})
	}
}

func TestJobLagsHandler(t *testing.T) {
	jobManager := ccr.NewJobManager(nil, nil, "test-syncer")
	service := NewHttpServer("127.0.0.1", 9190, nil, jobManager)
	service.RegisterHandlers()
	get := func(method string) (int, map[string]any) {
		response := httptest.NewRecorder()
		service.mux.ServeHTTP(response, httptest.NewRequest(method, "/job_lags", nil))
		var body map[string]any
		require.NoError(t, json.NewDecoder(response.Body).Decode(&body))
		return response.Code, body
	}

	// Before the first collector round: no snapshot time, no lag yet.
	code, body := get(http.MethodGet)
	require.Equal(t, http.StatusOK, code)
	require.Equal(t, map[string]any{
		"success": true, "snapshot_at": nil, "collect_interval_ms": float64(10000), "jobs": []any{},
	}, body)

	jobsList := []*ccr.Job{
		{Name: "a_backlog"},
		{Name: "b_caught_up_no_last_ts"},
		{Name: "c_caught_up_with_last_ts"},
		{Name: "d_lag_err"},
		{Name: "e_never_compute"},
	}
	service.jobLagsJobs = func() []*ccr.Job { return jobsList }

	// Before any snapshot is published, optional position fields are omitted.
	code, body = get(http.MethodGet)
	require.Equal(t, http.StatusOK, code)
	initialJobs := body["jobs"].([]any)
	require.Len(t, initialJobs, 5)
	for _, item := range initialJobs {
		entry := item.(map[string]any)
		_, hasNext := entry["next_commit_seq"]
		_, hasLastTs := entry["last_binlog_timestamp_ms"]
		require.False(t, hasNext)
		require.False(t, hasLastTs)
	}

	jobManager.PublishJobLagSnapshot(&ccr.JobLagSnapshot{
		GeneratedAt: 1234,
		Jobs: map[string]ccr.JobLag{
			"a_backlog": {
				Lag:                   4,
				NextCommitSeq:         105,
				NextBinlogTimestampMs: 1100,
				LastBinlogTimestampMs: 1200,
				CommitSeq:             101,
				ComputedAt:            1230,
			},
			"b_caught_up_no_last_ts": {
				Lag:                   0,
				NextCommitSeq:         0,
				NextBinlogTimestampMs: -1,
				LastBinlogTimestampMs: -1,
				CommitSeq:             200,
				ComputedAt:            1231,
			},
			"c_caught_up_with_last_ts": {
				Lag:                   0,
				NextCommitSeq:         0,
				NextBinlogTimestampMs: -1,
				LastBinlogTimestampMs: 1220,
				CommitSeq:             201,
				ComputedAt:            1232,
			},
			"d_lag_err": {
				Lag:                   2,
				NextCommitSeq:         305,
				NextBinlogTimestampMs: 900,
				LastBinlogTimestampMs: 950,
				CommitSeq:             303,
				ComputedAt:            1000,
				Error:                 "rpc get bin log failed",
			},
			"e_never_compute": {
				Error: "get binlog lag failed, status: BINLOG_NOT_FOUND_DB",
			},
		},
	})
	code, body = get(http.MethodGet)
	require.Equal(t, http.StatusOK, code)
	require.Equal(t, float64(1234), body["snapshot_at"])
	jobs := body["jobs"].([]any)
	require.Len(t, jobs, 5)

	backlog := jobs[0].(map[string]any)
	require.Equal(t, "a_backlog", backlog["name"])
	require.Equal(t, float64(4), backlog["lag"])
	require.Equal(t, float64(105), backlog["next_commit_seq"])
	require.Equal(t, float64(1100), backlog["next_binlog_timestamp_ms"])
	require.Equal(t, float64(1200), backlog["last_binlog_timestamp_ms"])

	caughtUpNoLast := jobs[1].(map[string]any)
	require.Equal(t, "b_caught_up_no_last_ts", caughtUpNoLast["name"])
	require.Equal(t, float64(0), caughtUpNoLast["lag"])
	nextSeq, hasNext := caughtUpNoLast["next_commit_seq"]
	require.True(t, hasNext)
	require.Equal(t, float64(0), nextSeq)
	nextTs, hasNextTs := caughtUpNoLast["next_binlog_timestamp_ms"]
	require.True(t, hasNextTs)
	require.Nil(t, nextTs)
	_, hasLastTs := caughtUpNoLast["last_binlog_timestamp_ms"]
	require.False(t, hasLastTs)

	caughtUpWithLast := jobs[2].(map[string]any)
	require.Equal(t, "c_caught_up_with_last_ts", caughtUpWithLast["name"])
	nextSeq, hasNext = caughtUpWithLast["next_commit_seq"]
	require.True(t, hasNext)
	require.Equal(t, float64(0), nextSeq)
	require.Equal(t, float64(1220), caughtUpWithLast["last_binlog_timestamp_ms"])

	lagErr := jobs[3].(map[string]any)
	require.Equal(t, "d_lag_err", lagErr["name"])
	require.Equal(t, "rpc get bin log failed", lagErr["lag_error"])
	require.Equal(t, float64(305), lagErr["next_commit_seq"])
	require.Equal(t, float64(950), lagErr["last_binlog_timestamp_ms"])

	neverComputed := jobs[4].(map[string]any)
	require.Equal(t, "e_never_compute", neverComputed["name"])
	require.Equal(t, "get binlog lag failed, status: BINLOG_NOT_FOUND_DB", neverComputed["lag_error"])
	_, hasNext = neverComputed["next_commit_seq"]
	_, hasLastTs = neverComputed["last_binlog_timestamp_ms"]
	require.False(t, hasNext)
	require.False(t, hasLastTs)

	// Turning the feature flag off makes the platform fall back to /get_lag.
	featureJobLags = false
	defer func() { featureJobLags = true }()
	code, body = get(http.MethodGet)
	require.Equal(t, http.StatusOK, code)
	require.Equal(t, map[string]any{
		"success": false, "error_msg": "job_lags is disabled by feature_job_lags=false",
	}, body)
}

func TestFeaturesDeclareJobLags(t *testing.T) {
	service := NewHttpServer("127.0.0.1", 9190, nil, ccr.NewJobManager(nil, nil, "test-syncer"))
	service.RegisterHandlers()
	response := httptest.NewRecorder()
	service.mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/features", nil))
	require.Equal(t, http.StatusOK, response.Code)

	// The shape the platform decodes (syncerclient.FeaturesResponse).
	var features struct {
		Success bool `json:"success"`
		Flags   []struct {
			Feature string `json:"feature"`
			Value   bool   `json:"value"`
			Default string `json:"default"`
		} `json:"flags"`
	}
	require.NoError(t, json.NewDecoder(response.Body).Decode(&features))
	require.True(t, features.Success)
	found := false
	for _, flag := range features.Flags {
		if flag.Feature == "feature_job_lags" {
			found = true
			require.True(t, flag.Value)
			require.Equal(t, "true", flag.Default)
		}
	}
	require.True(t, found, "feature_job_lags is not declared in /features")
}

type lagHandlerTestDB struct {
	storage.DB
	jobs       []string
	infos      map[string]string
	progresses map[string]string
}

func (db *lagHandlerTestDB) GetAllData() (map[string][]string, error) {
	return map[string][]string{"jobs": db.jobs}, nil
}

func (db *lagHandlerTestDB) GetJobInfo(name string) (string, error) {
	if info, ok := db.infos[name]; ok {
		return info, nil
	}
	return "", errors.New("job not found")
}

func (db *lagHandlerTestDB) GetProgress(name string) (string, error) {
	if progress, ok := db.progresses[name]; ok {
		return progress, nil
	}
	return "", errors.New("progress not found")
}

type lagHandlerTestFeRPC struct {
	rpc.IFeRpc
	fn func(spec *base.Spec, commitSeq int64) (*frontendservice.TGetBinlogLagResult_, error)
}

func (fe *lagHandlerTestFeRPC) GetBinlogLag(spec *base.Spec, commitSeq int64) (*frontendservice.TGetBinlogLagResult_, error) {
	return fe.fn(spec, commitSeq)
}

type lagHandlerTestRPCFactory struct {
	fe rpc.IFeRpc
}

func (f *lagHandlerTestRPCFactory) NewFeRpc(*base.Spec) (rpc.IFeRpc, error) { return f.fe, nil }
func (f *lagHandlerTestRPCFactory) NewBeRpc(*base.Backend) (rpc.IBeRpc, error) {
	return nil, errors.New("unused")
}

func TestGetLagUsesPrevCommitSeqAndClampsCaughtUpInterval(t *testing.T) {
	src := base.Spec{
		Frontend: base.Frontend{Host: "fe-src", Port: "9030", ThriftPort: "9020"},
		Database: "db1",
		Table:    "t1",
	}
	jobJSON, err := json.Marshal(&ccr.Job{Name: "job1", State: ccr.JobRunning, SyncType: ccr.TableSync, Src: src})
	require.NoError(t, err)

	db := &lagHandlerTestDB{
		jobs:       []string{"job1"},
		infos:      map[string]string{"job1": string(jobJSON)},
		progresses: map[string]string{},
	}

	var queriedSeqs []int64
	var mockResp *frontendservice.TGetBinlogLagResult_
	fe := &lagHandlerTestFeRPC{fn: func(_ *base.Spec, commitSeq int64) (*frontendservice.TGetBinlogLagResult_, error) {
		queriedSeqs = append(queriedSeqs, commitSeq)
		return mockResp, nil
	}}
	factory := &ccr.Factory{IRpcFactory: &lagHandlerTestRPCFactory{fe: fe}}
	jm := ccr.NewJobManager(db, factory, "127.0.0.1:9190")
	svc := NewHttpServer("127.0.0.1", 9190, db, jm)
	svc.RegisterHandlers()

	callGetLag := func() map[string]any {
		resp := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/get_lag", strings.NewReader(`{"name":"job1"}`))
		svc.mux.ServeHTTP(resp, req)
		require.Equal(t, http.StatusOK, resp.Code)
		var out map[string]any
		require.NoError(t, json.NewDecoder(resp.Body).Decode(&out))
		require.Equal(t, true, out["success"])
		return out
	}

	int64Ptr := func(v int64) *int64 { return &v }

	// Case 1: In-flight last binlog (PrevCommitSeq=101, CommitSeq=102).
	// /get_lag must pass 101 to FE and compute positive time_interval_secs when timestamps are valid.
	progInFlight, err := json.Marshal(&ccr.JobProgress{PrevCommitSeq: 101, CommitSeq: 102, SubSyncState: ccr.IngestBinlog})
	require.NoError(t, err)
	db.progresses["job1"] = string(progInFlight)
	mockResp = &frontendservice.TGetBinlogLagResult_{
		Status:               &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
		Lag:                  int64Ptr(1),
		FirstCommitSeq:       int64Ptr(90),
		LastCommitSeq:        int64Ptr(102),
		NextCommitSeq:        int64Ptr(102),
		FirstBinlogTimestamp: int64Ptr(1735000000000),
		NextBinlogTimestamp:  int64Ptr(1735000000000),
		LastBinlogTimestamp:  int64Ptr(1735000005000),
	}
	out := callGetLag()
	require.Equal(t, []int64{101}, queriedSeqs)
	require.Equal(t, float64(1), out["lag"])
	require.Equal(t, float64(5), out["time_interval_secs"])

	// Case 2: Caught up (PrevCommitSeq=102, CommitSeq=102) with FE returning
	// lag=0, next_binlog_timestamp=0 (placeholder) and a valid last_binlog_timestamp.
	progDone, err := json.Marshal(&ccr.JobProgress{PrevCommitSeq: 102, CommitSeq: 102, SubSyncState: ccr.Done})
	require.NoError(t, err)
	db.progresses["job1"] = string(progDone)
	mockResp = &frontendservice.TGetBinlogLagResult_{
		Status:               &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
		Lag:                  int64Ptr(0),
		FirstCommitSeq:       int64Ptr(90),
		LastCommitSeq:        int64Ptr(102),
		NextCommitSeq:        int64Ptr(0),
		FirstBinlogTimestamp: int64Ptr(1735000000000),
		NextBinlogTimestamp:  int64Ptr(0),
		LastBinlogTimestamp:  int64Ptr(1735000005000),
	}
	out = callGetLag()
	require.Equal(t, []int64{101, 102}, queriedSeqs)
	require.Equal(t, float64(0), out["lag"])
	require.Equal(t, float64(0), out["time_interval_secs"])
	require.Equal(t, "1970-01-01 08:00:00", out["next_binlog_timestamp"])

	// Case 3: Caught up with FE returning next_binlog_timestamp=-1 (placeholder).
	mockResp.NextBinlogTimestamp = int64Ptr(-1)
	out = callGetLag()
	require.Equal(t, float64(0), out["lag"])
	require.Equal(t, float64(0), out["time_interval_secs"])
	require.Equal(t, "1970-01-01 08:00:00", out["next_binlog_timestamp"])

	// Case 4: Positive lag but placeholder next_binlog_timestamp=0 must not produce huge epoch difference.
	mockResp.Lag = int64Ptr(2)
	mockResp.NextBinlogTimestamp = int64Ptr(0)
	out = callGetLag()
	require.Equal(t, float64(2), out["lag"])
	require.Equal(t, float64(0), out["time_interval_secs"])
}

func TestViewUsesPrevCommitSeq(t *testing.T) {
	src := base.Spec{
		Frontend: base.Frontend{Host: "fe-src", Port: "9030", ThriftPort: "9020"},
		Database: "db1",
		Table:    "t1",
	}
	jobJSON, err := json.Marshal(&ccr.Job{Name: "job_view", State: ccr.JobRunning, SyncType: ccr.TableSync, Src: src})
	require.NoError(t, err)
	progJSON, err := json.Marshal(&ccr.JobProgress{
		SyncState:     ccr.TableIncrementalSync,
		SubSyncState:  ccr.IngestBinlog,
		PrevCommitSeq: 101,
		CommitSeq:     102,
	})
	require.NoError(t, err)

	db := &lagHandlerTestDB{
		jobs:       []string{"job_view"},
		infos:      map[string]string{"job_view": string(jobJSON)},
		progresses: map[string]string{"job_view": string(progJSON)},
	}

	var queriedSeq int64 = -1
	fe := &lagHandlerTestFeRPC{fn: func(_ *base.Spec, commitSeq int64) (*frontendservice.TGetBinlogLagResult_, error) {
		queriedSeq = commitSeq
		lag := int64(102 - commitSeq)
		firstTs := int64(1735000000000)
		lastTs := int64(1735000005000)
		return &frontendservice.TGetBinlogLagResult_{
			Status:               &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
			Lag:                  &lag,
			FirstBinlogTimestamp: &firstTs,
			LastBinlogTimestamp:  &lastTs,
		}, nil
	}}
	factory := &ccr.Factory{IRpcFactory: &lagHandlerTestRPCFactory{fe: fe}}
	jm := ccr.NewJobManager(db, factory, "127.0.0.1:9190")
	svc := NewHttpServer("127.0.0.1", 9190, db, jm)
	svc.RegisterHandlers()

	resp := httptest.NewRecorder()
	svc.mux.ServeHTTP(resp, httptest.NewRequest(http.MethodGet, "/view?type=raw", nil))
	require.Equal(t, http.StatusOK, resp.Code)
	require.Equal(t, int64(101), queriedSeq)
	lines := strings.Split(strings.TrimSpace(resp.Body.String()), "\n")
	require.Len(t, lines, 2)
	cols := strings.Split(lines[1], "\t")
	require.Equal(t, "job_view", cols[0])
	require.Equal(t, "1", cols[2])
}

func TestJobLagsHandlerIsolatesRecreatedSameNameJob(t *testing.T) {
	oldJob := &ccr.Job{
		Name:       "recreated",
		Id:         "old-id",
		InstanceId: "inst-old",
		Src:        base.Spec{Frontend: base.Frontend{Host: "fe-old"}, Database: "db_old", Table: "t_old", TableId: 10},
	}
	newDiffSrcJob := &ccr.Job{
		Name:       "recreated",
		Id:         "new-id",
		InstanceId: "inst-new",
		Src:        base.Spec{Frontend: base.Frontend{Host: "fe-new"}, Database: "db_new", Table: "t_new", TableId: 20},
	}
	// Same source and even same InstanceId, but newly created before Job.Run
	// initializes rawStatus.syncId (LagSyncId() == 0).
	newSameSrcUninitJob := &ccr.Job{
		Name:       "recreated",
		Id:         "old-id",
		InstanceId: "inst-old",
		Src:        oldJob.Src,
	}

	jm := ccr.NewJobManager(nil, nil, "test-syncer")
	jm.PublishJobLagSnapshot(&ccr.JobLagSnapshot{
		GeneratedAt: 5000,
		Jobs: map[string]ccr.JobLag{
			"recreated": {
				Lag:                   88,
				NextCommitSeq:         500,
				NextBinlogTimestampMs: 4000,
				LastBinlogTimestampMs: 4500,
				CommitSeq:             412,
				ComputedAt:            4900,
				Error:                 "old error",
				JobFingerprint:        ccr.JobLagFingerprint(oldJob),
				SyncId:                1000,
			},
		},
	})

	svc := NewHttpServer("127.0.0.1", 9190, nil, jm)
	svc.RegisterHandlers()

	for _, tc := range []struct {
		name string
		job  *ccr.Job
	}{
		{name: "different_source", job: newDiffSrcJob},
		{name: "same_source_uninitialized_sync_id", job: newSameSrcUninitJob},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc.jobLagsJobs = func() []*ccr.Job { return []*ccr.Job{tc.job} }

			resp := httptest.NewRecorder()
			svc.mux.ServeHTTP(resp, httptest.NewRequest(http.MethodGet, "/job_lags", nil))
			require.Equal(t, http.StatusOK, resp.Code)

			var body map[string]any
			require.NoError(t, json.NewDecoder(resp.Body).Decode(&body))
			jobs := body["jobs"].([]any)
			require.Len(t, jobs, 1)
			entry := jobs[0].(map[string]any)
			require.Equal(t, "recreated", entry["name"])
			require.Nil(t, entry["lag"])
			require.Nil(t, entry["commit_seq"])
			require.Nil(t, entry["computed_at"])
			require.Nil(t, entry["next_binlog_timestamp_ms"])
			_, hasNext := entry["next_commit_seq"]
			_, hasLastTs := entry["last_binlog_timestamp_ms"]
			_, hasLagErr := entry["lag_error"]
			require.False(t, hasNext)
			require.False(t, hasLastTs)
			require.False(t, hasLagErr)
		})
	}
}
