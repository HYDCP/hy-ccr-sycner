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
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRegisterHandlersKeepsNodeInfoWithoutMigrationEndpoints(t *testing.T) {
	jobManager := ccr.NewJobManager(nil, nil, "test-syncer")
	service := NewHttpServer("127.0.0.1", 9190, nil, jobManager)
	service.RegisterHandlers()

	t.Run("node info remains available", func(t *testing.T) {
		request := httptest.NewRequest(http.MethodGet, "/node_info", nil)
		response := httptest.NewRecorder()

		service.mux.ServeHTTP(response, request)

		assert.Equal(t, http.StatusOK, response.Code)
		var result map[string]interface{}
		require.NoError(t, json.Unmarshal(response.Body.Bytes(), &result))
		assert.Equal(t, true, result["success"])
		assert.Equal(t, "127.0.0.1", result["host"])
		assert.Equal(t, float64(9190), result["port"])
	})

	for _, path := range []string{"/migrate", "/notify_update"} {
		t.Run(path+" is not registered", func(t *testing.T) {
			request := httptest.NewRequest(http.MethodPost, path, nil)
			response := httptest.NewRecorder()

			service.mux.ServeHTTP(response, request)

			assert.Equal(t, http.StatusNotFound, response.Code)
		})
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
	firstTs := int64(1735000000000)
	lastTs := int64(1735000005000)
	fe := &lagHandlerTestFeRPC{fn: func(_ *base.Spec, commitSeq int64) (*frontendservice.TGetBinlogLagResult_, error) {
		queriedSeq = commitSeq
		lag := int64(102 - commitSeq)
		fTs, lTs := firstTs, lastTs
		return &frontendservice.TGetBinlogLagResult_{
			Status:               &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
			Lag:                  &lag,
			FirstBinlogTimestamp: &fTs,
			LastBinlogTimestamp:  &lTs,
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

	// Placeholder timestamp 0 must clamp lag(secs) to 0 instead of subtracting epoch.
	firstTs = 0
	resp = httptest.NewRecorder()
	svc.mux.ServeHTTP(resp, httptest.NewRequest(http.MethodGet, "/view?type=raw", nil))
	require.Equal(t, http.StatusOK, resp.Code)
	lines = strings.Split(strings.TrimSpace(resp.Body.String()), "\n")
	require.Len(t, lines, 2)
	cols = strings.Split(lines[1], "\t")
	require.Equal(t, "0", cols[3])
}
