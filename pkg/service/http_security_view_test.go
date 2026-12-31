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
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/selectdb/ccr_syncer/pkg/ccr"
	"github.com/selectdb/ccr_syncer/pkg/ccr/base"
	"github.com/selectdb/ccr_syncer/pkg/rpc"
	festruct "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/frontendservice"
	tstatus "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/status"
	"github.com/selectdb/ccr_syncer/pkg/storage"
	"github.com/stretchr/testify/require"
)

type stubLagRpcFactory struct {
	rpc.IRpcFactory
	rpc.IFeRpc
	newFeCalls atomic.Int32
	responses  map[string]*festruct.TGetBinlogLagResult_
}

func (f *stubLagRpcFactory) NewFeRpc(*base.Spec) (rpc.IFeRpc, error) {
	f.newFeCalls.Add(1)
	return f, nil
}

func (f *stubLagRpcFactory) GetBinlogLag(spec *base.Spec, _ int64) (*festruct.TGetBinlogLagResult_, error) {
	return f.responses[spec.Table], nil
}

func int64Ptr(v int64) *int64 { return &v }

func TestCreateCcrRequestStringOmitsPasswords(t *testing.T) {
	req := &CreateCcrRequest{
		Name: "secret_job",
		Src:  base.Spec{Frontend: base.Frontend{Host: "src", Port: "9030"}, User: "root", Password: "SRC_SECRET_PASSWORD_123"},
		Dest: base.Spec{Frontend: base.Frontend{Host: "dest", Port: "9030"}, User: "root", Password: "DEST_SECRET_PASSWORD_456"},
	}

	got := req.String()
	require.NotContains(t, got, "SRC_SECRET_PASSWORD_123")
	require.NotContains(t, got, "DEST_SECRET_PASSWORD_456")
	require.Contains(t, got, "name: secret_job")
	require.Contains(t, got, "host: src")
	require.Contains(t, got, "host: dest")
}

func TestJobDetailRedactsPasswords(t *testing.T) {
	db, err := storage.NewSQLiteDB(filepath.Join(t.TempDir(), "job_detail.db"))
	require.NoError(t, err)
	const hostInfo = "127.0.0.1:19192"
	require.NoError(t, db.AddSyncer(hostInfo))

	addJob := func(name, srcPass, destPass string) {
		jobJSON, err := json.Marshal(map[string]any{
			"name":      name,
			"sync_type": ccr.TableSync,
			"src":       base.Spec{Frontend: base.Frontend{Host: "10.0.0.1", Port: "9030", ThriftPort: "9020"}, User: "src_user", Password: srcPass, Database: "db1", Table: "t1"},
			"dest":      base.Spec{Frontend: base.Frontend{Host: "10.0.0.2", Port: "9030", ThriftPort: "9020"}, User: "dest_user", Password: destPass, Database: "db2", Table: "t2"},
		})
		require.NoError(t, err)
		require.NoError(t, db.AddJob(name, string(jobJSON), hostInfo))
	}

	addJob("with_passwords", "SRC_SECRET_PASSWORD_123", "DEST_SECRET_PASSWORD_456")
	addJob("empty_passwords", "", "")

	srv := NewHttpServer("127.0.0.1", 19192, db, ccr.NewJobManager(db, nil, hostInfo))

	// Job with configured passwords: passwords must be masked while preserving schema and other fields.
	rec := httptest.NewRecorder()
	srv.jobDetailHandler(rec, httptest.NewRequest(http.MethodPost, "/job_detail", bytes.NewBufferString(`{"name":"with_passwords"}`)))
	require.Equal(t, http.StatusOK, rec.Code)
	rawBody := rec.Body.String()
	require.NotContains(t, rawBody, "SRC_SECRET_PASSWORD_123")
	require.NotContains(t, rawBody, "DEST_SECRET_PASSWORD_456")

	var resp struct {
		Success   bool    `json:"success"`
		ErrorMsg  string  `json:"error_msg"`
		JobDetail ccr.Job `json:"job_detail"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &resp))
	require.True(t, resp.Success)
	require.Equal(t, "with_passwords", resp.JobDetail.Name)
	require.Equal(t, "10.0.0.1", resp.JobDetail.Src.Host)
	require.Equal(t, "src_user", resp.JobDetail.Src.User)
	require.Equal(t, "******", resp.JobDetail.Src.Password)
	require.Equal(t, "10.0.0.2", resp.JobDetail.Dest.Host)
	require.Equal(t, "dest_user", resp.JobDetail.Dest.User)
	require.Equal(t, "******", resp.JobDetail.Dest.Password)

	// Job with empty passwords: empty password stays empty.
	recEmpty := httptest.NewRecorder()
	srv.jobDetailHandler(recEmpty, httptest.NewRequest(http.MethodPost, "/job_detail", bytes.NewBufferString(`{"name":"empty_passwords"}`)))
	require.Equal(t, http.StatusOK, recEmpty.Code)
	var respEmpty struct {
		Success   bool    `json:"success"`
		JobDetail ccr.Job `json:"job_detail"`
	}
	require.NoError(t, json.Unmarshal(recEmpty.Body.Bytes(), &respEmpty))
	require.True(t, respEmpty.Success)
	require.Empty(t, respEmpty.JobDetail.Src.Password)
	require.Empty(t, respEmpty.JobDetail.Dest.Password)
}

func TestGetLagRejectsNonOkAndNilFeStatus(t *testing.T) {
	db, err := storage.NewSQLiteDB(filepath.Join(t.TempDir(), "get_lag_status.db"))
	require.NoError(t, err)
	const hostInfo = "127.0.0.1:19193"
	require.NoError(t, db.AddSyncer(hostInfo))

	addJob := func(name, table string) {
		jobJSON, err := json.Marshal(map[string]any{
			"name":      name,
			"sync_type": ccr.TableSync,
			"src":       base.Spec{Frontend: base.Frontend{Host: "src", Port: "9030", ThriftPort: "9020"}, Database: "db1", Table: table},
			"dest":      base.Spec{Frontend: base.Frontend{Host: "dest", Port: "9030", ThriftPort: "9020"}, Database: "db1", Table: table},
		})
		require.NoError(t, err)
		require.NoError(t, db.AddJob(name, string(jobJSON), hostInfo))
		p := ccr.NewJobProgress(name, ccr.TableSync, db)
		p.NextWithPersist(100, ccr.TableIncrementalSync, ccr.Done, "")
	}

	addJob("job_disabled", "t_disabled")
	addJob("job_nil_status", "t_nil_status")
	addJob("job_nil_resp", "t_nil_resp")
	addJob("job_ok", "t_ok")

	rpcStub := &stubLagRpcFactory{
		responses: map[string]*festruct.TGetBinlogLagResult_{
			"t_disabled": {
				Status: &tstatus.TStatus{
					StatusCode: tstatus.TStatusCode_BINLOG_DISABLE,
					ErrorMsgs:  []string{"binlog is disabled"},
				},
			},
			"t_nil_status": {},
			"t_nil_resp":   nil,
			"t_ok": {
				Status:               &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
				Lag:                  int64Ptr(7),
				FirstCommitSeq:       int64Ptr(1),
				LastCommitSeq:        int64Ptr(107),
				NextCommitSeq:        int64Ptr(101),
				FirstBinlogTimestamp: int64Ptr(1000),
				NextBinlogTimestamp:  int64Ptr(5000),
				LastBinlogTimestamp:  int64Ptr(12000),
			},
		},
	}

	factory := ccr.NewFactory(rpcStub, ccr.NewMetaFactory(), base.NewSpecerFactory(), ccr.DefaultThriftMetaFactory)
	jm := ccr.NewJobManager(db, factory, hostInfo)
	srv := NewHttpServer("127.0.0.1", 19193, db, jm)

	// 1. BINLOG_DISABLE must return HTTP 200 with success=false and error_msg, not fake lag=0.
	rec := httptest.NewRecorder()
	srv.getLagHandler(rec, httptest.NewRequest(http.MethodPost, "/get_lag", bytes.NewBufferString(`{"name":"job_disabled"}`)))
	require.Equal(t, http.StatusOK, rec.Code)
	var errResp struct {
		Success  bool   `json:"success"`
		ErrorMsg string `json:"error_msg"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &errResp))
	require.False(t, errResp.Success)
	require.Contains(t, errResp.ErrorMsg, "binlog is disabled")

	// 2. Nil TStatus must return success=false without panicking.
	recNil := httptest.NewRecorder()
	require.NotPanics(t, func() {
		srv.getLagHandler(recNil, httptest.NewRequest(http.MethodPost, "/get_lag", bytes.NewBufferString(`{"name":"job_nil_status"}`)))
	})
	require.Equal(t, http.StatusOK, recNil.Code)
	var nilResp struct {
		Success  bool   `json:"success"`
		ErrorMsg string `json:"error_msg"`
	}
	require.NoError(t, json.Unmarshal(recNil.Body.Bytes(), &nilResp))
	require.False(t, nilResp.Success)
	require.NotEmpty(t, nilResp.ErrorMsg)

	// 3. Nil response (nil, nil from RPC) must return success=false without panicking.
	recNilResp := httptest.NewRecorder()
	require.NotPanics(t, func() {
		srv.getLagHandler(recNilResp, httptest.NewRequest(http.MethodPost, "/get_lag", bytes.NewBufferString(`{"name":"job_nil_resp"}`)))
	})
	require.Equal(t, http.StatusOK, recNilResp.Code)
	var nilBodyResp struct {
		Success  bool   `json:"success"`
		ErrorMsg string `json:"error_msg"`
	}
	require.NoError(t, json.Unmarshal(recNilResp.Body.Bytes(), &nilBodyResp))
	require.False(t, nilBodyResp.Success)
	require.Contains(t, nilBodyResp.ErrorMsg, "empty response")

	// 4. OK status returns real lag.
	recOK := httptest.NewRecorder()
	srv.getLagHandler(recOK, httptest.NewRequest(http.MethodPost, "/get_lag", bytes.NewBufferString(`{"name":"job_ok"}`)))
	require.Equal(t, http.StatusOK, recOK.Code)
	var okResp struct {
		Success bool  `json:"success"`
		Lag     int64 `json:"lag"`
	}
	require.NoError(t, json.Unmarshal(recOK.Body.Bytes(), &okResp))
	require.True(t, okResp.Success)
	require.Equal(t, int64(7), okResp.Lag)
}

func TestViewReusesFactoryFixesLagSecsAndEscapesOutputs(t *testing.T) {
	db, err := storage.NewSQLiteDB(filepath.Join(t.TempDir(), "view_test.db"))
	require.NoError(t, err)
	const hostInfo = "127.0.0.1:19194"
	require.NoError(t, db.AddSyncer(hostInfo))

	xssReason := `<script>alert("xss")</script> & "quoted"`

	addJob := func(name, table, reason string) {
		jobJSON, err := json.Marshal(map[string]any{
			"name":      name,
			"sync_type": ccr.TableSync,
			"src":       base.Spec{Frontend: base.Frontend{Host: "src", Port: "9030", ThriftPort: "9020"}, Database: "db1", Table: table},
			"dest":      base.Spec{Frontend: base.Frontend{Host: "dest", Port: "9030", ThriftPort: "9020"}, Database: "db1", Table: table},
		})
		require.NoError(t, err)
		require.NoError(t, db.AddJob(name, string(jobJSON), hostInfo))
		p := ccr.NewJobProgress(name, ccr.TableSync, db)
		p.SetFullSyncInfo(reason)
		p.NextWithPersist(100, ccr.TableIncrementalSync, ccr.Done, "")
	}

	addJob("job_backlog", "t_backlog", xssReason)
	addJob("job_caught_up", "t_caught_up", "normal")
	addJob("job_fe_err", "t_fe_err", "err_job")
	addJob("job_nil_resp", "t_nil_resp", "nil_resp_job")

	rpcStub := &stubLagRpcFactory{
		responses: map[string]*festruct.TGetBinlogLagResult_{
			"t_backlog": {
				Status:               &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
				Lag:                  int64Ptr(10),
				FirstBinlogTimestamp: int64Ptr(1000),
				NextBinlogTimestamp:  int64Ptr(5000),
				LastBinlogTimestamp:  int64Ptr(12500), // 7.5 seconds lag
			},
			"t_caught_up": {
				Status:               &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
				Lag:                  int64Ptr(0),
				FirstBinlogTimestamp: int64Ptr(1000),
				NextBinlogTimestamp:  int64Ptr(-1),
				LastBinlogTimestamp:  int64Ptr(12500),
			},
			"t_fe_err": {
				Status: &tstatus.TStatus{
					StatusCode: tstatus.TStatusCode_BINLOG_DISABLE,
					ErrorMsgs:  []string{"binlog disabled"},
				},
			},
			"t_nil_resp": nil,
		},
	}

	factory := ccr.NewFactory(rpcStub, ccr.NewMetaFactory(), base.NewSpecerFactory(), ccr.DefaultThriftMetaFactory)
	jm := ccr.NewJobManager(db, factory, hostInfo)
	srv := NewHttpServer("127.0.0.1", 19194, db, jm)

	// 1. type=json: valid JSON despite quotes/XSS in FullSyncReason, accurate LagSec, -1 on FE error or nil resp.
	recJSON := httptest.NewRecorder()
	require.NotPanics(t, func() {
		srv.showJobStateHandler(recJSON, httptest.NewRequest(http.MethodGet, "/view?type=json", nil))
	})
	require.Equal(t, http.StatusOK, recJSON.Code)
	require.Equal(t, "application/json", recJSON.Header().Get("Content-Type"))
	require.Equal(t, int32(4), rpcStub.newFeCalls.Load(), "/view must obtain FeRpc through JobManager factory")

	var viewResp struct {
		Success bool `json:"success"`
		Jobs    []struct {
			JobName            string `json:"jobName"`
			Lag                string `json:"lag"`
			LagSec             string `json:"lagSec"`
			LastFullSyncReason string `json:"lastFullSyncReason"`
		} `json:"jobs"`
	}
	require.NoError(t, json.Unmarshal(recJSON.Body.Bytes(), &viewResp))
	require.True(t, viewResp.Success)
	require.Len(t, viewResp.Jobs, 4)

	byName := make(map[string]struct {
		lag, lagSec, reason string
	})
	for _, item := range viewResp.Jobs {
		byName[item.JobName] = struct{ lag, lagSec, reason string }{
			lag: item.Lag, lagSec: item.LagSec, reason: item.LastFullSyncReason,
		}
	}
	require.Equal(t, "10", byName["job_backlog"].lag)
	require.Equal(t, "7.5", byName["job_backlog"].lagSec)
	require.Equal(t, xssReason, byName["job_backlog"].reason)

	require.Equal(t, "0", byName["job_caught_up"].lag)
	require.Equal(t, "0", byName["job_caught_up"].lagSec)

	require.Equal(t, "-1", byName["job_fe_err"].lag)
	require.Equal(t, "-1", byName["job_fe_err"].lagSec)

	require.Equal(t, "-1", byName["job_nil_resp"].lag)
	require.Equal(t, "-1", byName["job_nil_resp"].lagSec)

	// 2. type=html: escapes HTML special characters to prevent XSS.
	recHTML := httptest.NewRecorder()
	srv.showJobStateHandler(recHTML, httptest.NewRequest(http.MethodGet, "/view?type=html", nil))
	require.Equal(t, http.StatusOK, recHTML.Code)
	require.Contains(t, recHTML.Header().Get("Content-Type"), "text/html")
	htmlBody := recHTML.Body.String()
	require.NotContains(t, htmlBody, `<script>alert("xss")</script>`)
	require.Contains(t, htmlBody, `&lt;script&gt;alert(&#34;xss&#34;)&lt;/script&gt;`)

	// 3. Unknown query type: escapes reflected RawQuery.
	recUnknown := httptest.NewRecorder()
	srv.showJobStateHandler(recUnknown, httptest.NewRequest(http.MethodGet, "/view?type=<script>alert(1)</script>", nil))
	require.NotContains(t, recUnknown.Body.String(), `<script>`)
}
