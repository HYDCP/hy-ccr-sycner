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
package service

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/selectdb/ccr_syncer/pkg/ccr"
	"github.com/selectdb/ccr_syncer/pkg/storage"
	"github.com/selectdb/ccr_syncer/pkg/utils"
	"github.com/stretchr/testify/require"
)

type inMemRoundTripper struct {
	mu       sync.Mutex
	handlers map[string]http.Handler
	calls    int
	err      error
}

func (tr *inMemRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	tr.mu.Lock()
	tr.calls++
	err := tr.err
	h := tr.handlers[req.URL.Host]
	tr.mu.Unlock()

	if err != nil {
		return nil, err
	}
	if h == nil {
		return nil, errors.New("unknown host: " + req.URL.Host)
	}
	if req.Body == nil {
		req.Body = http.NoBody
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	resp := rec.Result()
	resp.Request = req
	return resp, nil
}

func (tr *inMemRoundTripper) callCount() int {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	return tr.calls
}

func newTestForwardClient(rt http.RoundTripper) *http.Client {
	return &http.Client{
		Transport: rt,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

func TestHttpServiceForwardPreservesPostBody(t *testing.T) {
	db, err := storage.NewSQLiteDB(filepath.Join(t.TempDir(), "forward.db"))
	require.NoError(t, err)

	ownerHost := "owner.local:9190"
	nonOwnerHost := "non-owner.local:9190"
	require.NoError(t, db.AddSyncer(ownerHost))
	require.NoError(t, db.AddSyncer(nonOwnerHost))
	require.NoError(t, db.AddJob("job1", "{}", ownerHost))

	type capturedReq struct {
		method    string
		path      string
		body      string
		forwarded string
		ct        string
	}
	var mu sync.Mutex
	var captured capturedReq

	ownerHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		captured = capturedReq{
			method:    r.Method,
			path:      r.URL.RequestURI(),
			body:      string(body),
			forwarded: r.Header.Get(forwardedHeader),
			ct:        r.Header.Get("Content-Type"),
		}
		mu.Unlock()

		var req struct {
			Name          string `json:"name"`
			SkipBy        string `json:"skip_by"`
			SkipCommitSeq int64  `json:"skip_commit_seq"`
		}
		if err := json.Unmarshal(body, &req); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			writeJson(w, newErrorResult("EOF"))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		writeJson(w, newSuccessResult())
	})

	rt := &inMemRoundTripper{
		handlers: map[string]http.Handler{
			ownerHost: ownerHandler,
		},
	}
	nonOwner := NewHttpServer("non-owner.local", 9190, db, ccr.NewJobManager(db, nil, nonOwnerHost))
	nonOwner.forwardClient = newTestForwardClient(rt)
	nonOwner.RegisterHandlers()

	tests := []struct {
		name string
		path string
		body string
	}{
		{
			name: "pause",
			path: "/pause",
			body: `{"name":"job1"}`,
		},
		{
			name: "job_skip_binlog",
			path: "/job_skip_binlog",
			body: `{"name":"job1","skip_by":"silence","skip_commit_seq":101}`,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, tc.path, bytes.NewBufferString(tc.body))
			req.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()

			nonOwner.mux.ServeHTTP(rec, req)

			require.Equal(t, http.StatusOK, rec.Code)
			require.Equal(t, "application/json", rec.Header().Get("Content-Type"))

			var got defaultResult
			require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &got))
			require.True(t, got.Success, "expected success response, got: %s", rec.Body.String())

			mu.Lock()
			c := captured
			mu.Unlock()
			require.Equal(t, http.MethodPost, c.method)
			require.Equal(t, tc.path, c.path)
			require.Equal(t, tc.body, c.body)
			require.Equal(t, "1", c.forwarded)
			require.Equal(t, "application/json", c.ct)
		})
	}
}

func TestHttpServiceMissingRedirectHandlersForwardToOwner(t *testing.T) {
	db, err := storage.NewSQLiteDB(filepath.Join(t.TempDir(), "missing_redirect.db"))
	require.NoError(t, err)

	ownerHost := "owner.local:9190"
	nonOwnerHost := "non-owner.local:9190"
	require.NoError(t, db.AddSyncer(ownerHost))
	require.NoError(t, db.AddSyncer(nonOwnerHost))
	require.NoError(t, db.AddJob("job1", "{}", ownerHost))

	var mu sync.Mutex
	forwardedBodies := map[string]string{}

	ownerHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		forwardedBodies[r.URL.Path] = string(body)
		mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/invalidate_backends_cache" {
			_, _ = w.Write([]byte(`{"success":true,"invalidated_count":1}`))
			return
		}
		writeJson(w, newSuccessResult())
	})

	rt := &inMemRoundTripper{
		handlers: map[string]http.Handler{
			ownerHost: ownerHandler,
		},
	}
	nonOwner := NewHttpServer("non-owner.local", 9190, db, ccr.NewJobManager(db, nil, nonOwnerHost))
	nonOwner.forwardClient = newTestForwardClient(rt)
	nonOwner.RegisterHandlers()

	t.Run("update_host_mapping forwards to owner with full body", func(t *testing.T) {
		payload := `{"name":"job1","src_host_mapping":{"10.0.0.1":"1.2.3.4"}}`
		req := httptest.NewRequest(http.MethodPost, "/update_host_mapping", strings.NewReader(payload))
		rec := httptest.NewRecorder()
		nonOwner.mux.ServeHTTP(rec, req)

		require.Equal(t, http.StatusOK, rec.Code)
		var got defaultResult
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &got))
		require.True(t, got.Success, "body: %s", rec.Body.String())

		mu.Lock()
		gotBody := forwardedBodies["/update_host_mapping"]
		mu.Unlock()
		require.Equal(t, payload, gotBody)
	})

	t.Run("invalidate_backends_cache with job name forwards to owner", func(t *testing.T) {
		payload := `{"name":"job1"}`
		req := httptest.NewRequest(http.MethodPost, "/invalidate_backends_cache", strings.NewReader(payload))
		rec := httptest.NewRecorder()
		nonOwner.mux.ServeHTTP(rec, req)

		require.Equal(t, http.StatusOK, rec.Code)
		var got struct {
			Success          bool `json:"success"`
			InvalidatedCount int  `json:"invalidated_count"`
		}
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &got))
		require.True(t, got.Success)
		require.Equal(t, 1, got.InvalidatedCount)

		mu.Lock()
		gotBody := forwardedBodies["/invalidate_backends_cache"]
		mu.Unlock()
		require.Equal(t, payload, gotBody)
	})

	t.Run("invalidate_backends_cache with empty body stays local", func(t *testing.T) {
		callsBefore := rt.callCount()
		req := httptest.NewRequest(http.MethodPost, "/invalidate_backends_cache", nil)
		rec := httptest.NewRecorder()
		nonOwner.mux.ServeHTTP(rec, req)

		require.Equal(t, http.StatusOK, rec.Code)
		require.Equal(t, callsBefore, rt.callCount(), "empty body should not forward")
		var got struct {
			Success          bool `json:"success"`
			InvalidatedCount int  `json:"invalidated_count"`
		}
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &got))
		require.True(t, got.Success)
		require.Zero(t, got.InvalidatedCount)
	})

	t.Run("failpoint for job forwards to owner", func(t *testing.T) {
		defer utils.DisableFailpoint()
		payload := `{"name":"job1","failpoint":"handle_binlog_failed","value":true}`
		req := httptest.NewRequest(http.MethodPost, "/failpoint", strings.NewReader(payload))
		rec := httptest.NewRecorder()
		nonOwner.mux.ServeHTTP(rec, req)

		require.Equal(t, http.StatusOK, rec.Code)
		var got defaultResult
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &got))
		require.True(t, got.Success)

		mu.Lock()
		gotBody := forwardedBodies["/failpoint"]
		mu.Unlock()
		require.Equal(t, payload, gotBody)
		require.False(t, utils.HasJobFailpoint("job1", "handle_binlog_failed"), "should not mutate local failpoints")
	})
}

func TestHttpServiceForwardLoopDetectionAndValidation(t *testing.T) {
	db, err := storage.NewSQLiteDB(filepath.Join(t.TempDir(), "forward_guard.db"))
	require.NoError(t, err)

	nonOwnerHost := "non-owner.local:9190"
	ownerHost := "owner.local:9190"
	require.NoError(t, db.AddSyncer(nonOwnerHost))
	require.NoError(t, db.AddSyncer(ownerHost))
	require.NoError(t, db.AddJob("job_loop", "{}", ownerHost))
	require.NoError(t, db.AddJob("job_bad_host", "{}", "evil.host/path:9190"))
	require.NoError(t, db.AddJob("job_legacy_303", "{}", ownerHost))

	t.Run("loop header stops forwarding with 508", func(t *testing.T) {
		rt := &inMemRoundTripper{handlers: map[string]http.Handler{}}
		srv := NewHttpServer("non-owner.local", 9190, db, ccr.NewJobManager(db, nil, nonOwnerHost))
		srv.forwardClient = newTestForwardClient(rt)
		srv.RegisterHandlers()

		req := httptest.NewRequest(http.MethodPost, "/pause", strings.NewReader(`{"name":"job_loop"}`))
		req.Header.Set(forwardedHeader, "1")
		rec := httptest.NewRecorder()
		srv.mux.ServeHTTP(rec, req)

		require.Equal(t, http.StatusLoopDetected, rec.Code)
		require.Zero(t, rt.callCount())
		var got defaultResult
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &got))
		require.False(t, got.Success)
		require.Contains(t, got.ErrorMsg, "forwarding loop detected")
	})

	t.Run("invalid owner host is rejected with 502", func(t *testing.T) {
		rt := &inMemRoundTripper{handlers: map[string]http.Handler{}}
		srv := NewHttpServer("non-owner.local", 9190, db, ccr.NewJobManager(db, nil, nonOwnerHost))
		srv.forwardClient = newTestForwardClient(rt)
		srv.RegisterHandlers()

		req := httptest.NewRequest(http.MethodPost, "/pause", strings.NewReader(`{"name":"job_bad_host"}`))
		rec := httptest.NewRecorder()
		srv.mux.ServeHTTP(rec, req)

		require.Equal(t, http.StatusBadGateway, rec.Code)
		require.Zero(t, rt.callCount())
		var got defaultResult
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &got))
		require.False(t, got.Success)
		require.Contains(t, got.ErrorMsg, "invalid owner host")
	})

	t.Run("legacy target 303 redirect is not followed", func(t *testing.T) {
		rt := &inMemRoundTripper{
			handlers: map[string]http.Handler{
				ownerHost: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					http.Redirect(w, r, "http://third.local:9190/pause", http.StatusSeeOther)
				}),
			},
		}
		srv := NewHttpServer("non-owner.local", 9190, db, ccr.NewJobManager(db, nil, nonOwnerHost))
		srv.forwardClient = newTestForwardClient(rt)
		srv.RegisterHandlers()

		req := httptest.NewRequest(http.MethodPost, "/pause", strings.NewReader(`{"name":"job_legacy_303"}`))
		rec := httptest.NewRecorder()
		srv.mux.ServeHTTP(rec, req)

		require.Equal(t, http.StatusBadGateway, rec.Code)
		require.Equal(t, 1, rt.callCount())
		var got defaultResult
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &got))
		require.False(t, got.Success)
		require.Contains(t, got.ErrorMsg, "returned redirect (303)")
	})

	t.Run("unreachable owner returns 502 JSON error", func(t *testing.T) {
		rt := &inMemRoundTripper{err: errors.New("connection refused")}
		srv := NewHttpServer("non-owner.local", 9190, db, ccr.NewJobManager(db, nil, nonOwnerHost))
		srv.forwardClient = newTestForwardClient(rt)
		srv.RegisterHandlers()

		req := httptest.NewRequest(http.MethodPost, "/pause", strings.NewReader(`{"name":"job_loop"}`))
		rec := httptest.NewRecorder()
		srv.mux.ServeHTTP(rec, req)

		require.Equal(t, http.StatusBadGateway, rec.Code)
		require.Equal(t, 1, rt.callCount())
		var got defaultResult
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &got))
		require.False(t, got.Success)
		require.Contains(t, got.ErrorMsg, "connection refused")
	})
}
