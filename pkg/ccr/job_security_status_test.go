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
package ccr

import (
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/selectdb/ccr_syncer/pkg/ccr/base"
	"github.com/selectdb/ccr_syncer/pkg/rpc"
	"github.com/selectdb/ccr_syncer/pkg/storage"
	log "github.com/sirupsen/logrus"
	logtest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/require"
)

type masterTokenTestMeta struct {
	Metaer
	token    string
	backends []*base.Backend
}

func (m *masterTokenTestMeta) GetMasterToken(rpc.IRpcFactory) (string, error) {
	return m.token, nil
}

func (m *masterTokenTestMeta) GetBackends() ([]*base.Backend, error) {
	return m.backends, nil
}

func TestGenExtraInfoOmitsMasterTokenFromLogs(t *testing.T) {
	const secretToken = "SUPER_SECRET_MASTER_TOKEN_98765"

	job := &Job{
		Name: "token_test_job",
		srcMeta: &masterTokenTestMeta{
			token: secretToken,
			backends: []*base.Backend{
				{Id: 1001, Host: "10.0.0.10", HttpPort: 8040},
			},
		},
	}

	hook := logtest.NewGlobal()
	defer hook.Reset()

	extraInfo, err := job.genExtraInfo()
	require.NoError(t, err)
	require.Equal(t, secretToken, extraInfo.Token, "extraInfo must preserve actual token for RPC")
	require.Equal(t, base.NetworkAddr{Ip: "10.0.0.10", Port: 8040}, extraInfo.BeNetworkMap[1001])

	var tokenLogged bool
	for _, entry := range hook.AllEntries() {
		require.NotContains(t, entry.Message, secretToken, "log entry leaked master token: %s", entry.Message)
		if strings.Contains(entry.Message, "gen extra info with master token") {
			tokenLogged = true
			require.Contains(t, entry.Message, "******")
		}
	}
	require.True(t, tokenLogged, "expected gen extra info log entry")
}

func TestAddExtraInfoTraceLogAndErrorMaskMasterToken(t *testing.T) {
	const secretToken = "SUPER_SECRET_TRACE_TOKEN_54321"

	job := &Job{
		Name: "trace_token_test_job",
		srcMeta: &masterTokenTestMeta{
			token: secretToken,
			backends: []*base.Backend{
				{Id: 2001, Host: "10.0.0.20", HttpPort: 8040},
			},
		},
	}

	prevLevel := log.GetLevel()
	log.SetLevel(log.TraceLevel)
	defer log.SetLevel(prevLevel)

	hook := logtest.NewGlobal()
	defer hook.Reset()

	jobInfoBytes, err := job.addExtraInfo([]byte(`{"job_id":123}`))
	require.NoError(t, err)

	// Returned JSON payload must retain the real masterToken for Doris FE/BE RPC.
	var payload struct {
		JobID     int64          `json:"job_id"`
		ExtraInfo base.ExtraInfo `json:"extra_info"`
	}
	require.NoError(t, json.Unmarshal(jobInfoBytes, &payload))
	require.Equal(t, int64(123), payload.JobID)
	require.Equal(t, secretToken, payload.ExtraInfo.Token)

	var traceLogged bool
	for _, entry := range hook.AllEntries() {
		require.NotContains(t, entry.Message, secretToken, "log entry leaked master token at level %s: %s", entry.Level, entry.Message)
		if entry.Level == log.TraceLevel && strings.Contains(entry.Message, "snapshot extra info:") {
			traceLogged = true
			require.Contains(t, entry.Message, "Token:******")
		}
	}
	require.True(t, traceLogged, "expected snapshot extra info trace log entry")

	// Formatting jobInfoMap (used in marshal error reporting) must also mask Token.
	errFormatted := fmt.Sprintf("marshal jobInfo failed, jobInfo: %v", map[string]interface{}{
		"job_id":     123,
		"extra_info": &payload.ExtraInfo,
	})
	require.NotContains(t, errFormatted, secretToken)
	require.Contains(t, errFormatted, "Token:******")
}

func TestRecoveredPausedJobInitializesRawStatus(t *testing.T) {
	db, err := storage.NewSQLiteDB(filepath.Join(t.TempDir(), "paused_status.db"))
	require.NoError(t, err)
	require.NoError(t, db.AddSyncer("127.0.0.1:19190"))

	raw, err := json.Marshal(map[string]any{
		"name":      "paused_job",
		"sync_type": TableSync,
		"state":     JobPaused,
		"src":       base.Spec{Frontend: base.Frontend{Host: "src", Port: "9030", ThriftPort: "9020"}, Database: "db1", Table: "t1"},
		"dest":      base.Spec{Frontend: base.Frontend{Host: "dest", Port: "9030", ThriftPort: "9020"}, Database: "db1", Table: "t1"},
	})
	require.NoError(t, err)
	require.NoError(t, db.AddJob("paused_job", string(raw), "127.0.0.1:19190"))

	p := NewJobProgress("paused_job", TableSync, db)
	p.PrevCommitSeq = 42
	p.NextWithPersist(42, TableIncrementalSync, Done, "")

	factory := NewFactory(nil, NewMetaFactory(), base.NewSpecerFactory(), DefaultThriftMetaFactory)
	job, err := NewJobFromJson(string(raw), db, factory)
	require.NoError(t, err)
	require.Equal(t, JobPaused, job.State)

	// Immediately after NewJobFromJson (before Run), Status() must report paused.
	stBeforeInit := job.Status()
	require.Equal(t, "paused", stBeforeInit.State)
	require.Equal(t, TableFullSync.String(), stBeforeInit.ProgressState)

	// Exercise initProgress concurrently with Status() reads to verify race safety.
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 50; i++ {
			_ = job.Status()
		}
	}()
	require.NoError(t, job.initProgress())
	wg.Wait()

	stAfterInit := job.Status()
	require.Equal(t, "paused", stAfterInit.State)
	require.Equal(t, TableIncrementalSync.String(), stAfterInit.ProgressState)
	require.Equal(t, int64(42), stAfterInit.CommitSeq)
	require.Zero(t, stAfterInit.LastSuccessAt, "recovering a paused job must not fabricate LastSuccessAt")
}

func TestPauseBeforeProgressInitDoesNotPanic(t *testing.T) {
	db, err := storage.NewSQLiteDB(filepath.Join(t.TempDir(), "pause_nil_progress.db"))
	require.NoError(t, err)
	require.NoError(t, db.AddSyncer("127.0.0.1:19190"))

	raw, err := json.Marshal(map[string]any{
		"name":      "new_running_job",
		"sync_type": TableSync,
		"state":     JobRunning,
		"src":       base.Spec{Frontend: base.Frontend{Host: "src", Port: "9030", ThriftPort: "9020"}, Database: "db1", Table: "t1"},
		"dest":      base.Spec{Frontend: base.Frontend{Host: "dest", Port: "9030", ThriftPort: "9020"}, Database: "db1", Table: "t1"},
	})
	require.NoError(t, err)
	require.NoError(t, db.AddJob("new_running_job", string(raw), "127.0.0.1:19190"))

	factory := NewFactory(nil, NewMetaFactory(), base.NewSpecerFactory(), DefaultThriftMetaFactory)
	job, err := NewJobFromJson(string(raw), db, factory)
	require.NoError(t, err)
	require.Nil(t, job.progress)

	require.NotPanics(t, func() {
		require.NoError(t, job.Pause())
	})
	require.Equal(t, "paused", job.Status().State)
}
