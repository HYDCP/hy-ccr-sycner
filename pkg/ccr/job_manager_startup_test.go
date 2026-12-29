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
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/selectdb/ccr_syncer/pkg/ccr/base"
	"github.com/selectdb/ccr_syncer/pkg/rpc"
	"github.com/selectdb/ccr_syncer/pkg/storage"
	"github.com/stretchr/testify/require"
)

func startupTestSQLite(t *testing.T) storage.DB {
	t.Helper()
	db, err := storage.NewSQLiteDB(filepath.Join(t.TempDir(), "startup_meta.db"))
	require.NoError(t, err)
	return db
}

func startupTestJobJSON(name string) string {
	j := Job{
		Name:     name,
		Id:       "id-" + name,
		SyncType: TableSync,
		Src: base.Spec{
			Frontend: base.Frontend{Host: "127.0.0.1", Port: "9030"},
			Database: "src_db",
			Table:    "src_tbl",
			DbId:     1,
			TableId:  11,
		},
		Dest: base.Spec{
			Frontend: base.Frontend{Host: "127.0.0.1", Port: "9031"},
			Database: "dest_db",
			Table:    "dest_tbl",
			DbId:     2,
			TableId:  22,
		},
		State: JobRunning,
	}
	b, _ := json.Marshal(&j)
	return string(b)
}

func startupTestFactory() *Factory {
	return NewFactory(rpc.NewRpcFactory(), NewMetaFactory(), base.NewSpecerFactory(), DefaultThriftMetaFactory)
}

type startupStubMeta struct {
	Metaer
	dbId    int64
	tableId int64
}

func (m *startupStubMeta) GetFrontends() ([]*base.Frontend, error) { return nil, nil }
func (m *startupStubMeta) CheckBinlogFeature() error               { return nil }
func (m *startupStubMeta) GetDbId() (int64, error)                 { return m.dbId, nil }
func (m *startupStubMeta) GetTableId(string) (int64, error)        { return m.tableId, nil }

type startupStubSpecer struct {
	base.Specer
	tableExists bool
}

func (s *startupStubSpecer) CheckDatabaseExists() (bool, error)         { return true, nil }
func (s *startupStubSpecer) CheckTableExists() (bool, error)            { return s.tableExists, nil }
func (s *startupStubSpecer) CheckTablePropertyValid() ([]string, error) { return nil, nil }

func newStartupAddableJob(name string, db storage.DB) *Job {
	return &Job{
		Name:     name,
		Id:       "id-" + name,
		SyncType: TableSync,
		Src: base.Spec{
			Frontend: base.Frontend{Host: "127.0.0.1", Port: "9030"},
			Database: "src_db",
			Table:    "src_tbl",
		},
		ISrc:    &startupStubSpecer{tableExists: true},
		srcMeta: &startupStubMeta{dbId: 1, tableId: 11},
		Dest: base.Spec{
			Frontend: base.Frontend{Host: "127.0.0.1", Port: "9031"},
			Database: "dest_db",
			Table:    "dest_tbl",
		},
		IDest:    &startupStubSpecer{tableExists: false},
		destMeta: &startupStubMeta{dbId: 2, tableId: 22},
		State:    JobRunning,
		Extra: JobExtra{
			InterruptCh: make(chan any, 1),
		},
		db:   db,
		stop: make(chan struct{}),
	}
}

func TestJobManagerRecoverBeforeStartRunsJobOnce(t *testing.T) {
	db := startupTestSQLite(t)
	require.NoError(t, db.AddSyncer("A"))
	require.NoError(t, db.AddJob("job1", startupTestJobJSON("job1"), "A"))

	var runs atomic.Int32
	entered := make(chan struct{}, 4)

	jm := NewJobManager(db, startupTestFactory(), "A")
	jm.runJobFunc = func(job *Job) error {
		runs.Add(1)
		entered <- struct{}{}
		<-job.stop
		return nil
	}

	require.NoError(t, jm.Recover([]string{"job1"}))
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for recovered job to enter run loop")
	}

	startDone := make(chan error, 1)
	go func() {
		startDone <- jm.Start()
	}()

	// Give Start() a chance to execute; it must not launch a second run loop.
	select {
	case <-entered:
		t.Fatal("JobManager.Start launched a duplicate run loop for recovered job")
	case <-time.After(100 * time.Millisecond):
	}

	require.Equal(t, int32(1), runs.Load())
	require.NoError(t, jm.Stop())
	require.NoError(t, <-startDone)
	require.Equal(t, int32(1), runs.Load())
}

func TestJobManagerRecoverExitsBeforeStartDoesNotRestart(t *testing.T) {
	db := startupTestSQLite(t)
	require.NoError(t, db.AddSyncer("A"))
	require.NoError(t, db.AddJob("job1", startupTestJobJSON("job1"), "A"))

	var runs atomic.Int32

	jm := NewJobManager(db, startupTestFactory(), "A")
	jm.runJobFunc = func(job *Job) error {
		runs.Add(1)
		return nil
	}

	require.NoError(t, jm.Recover([]string{"job1"}))
	jm.wg.Wait()
	require.Equal(t, int32(1), runs.Load())

	startDone := make(chan error, 1)
	go func() {
		startDone <- jm.Start()
	}()
	time.Sleep(50 * time.Millisecond)

	require.NoError(t, jm.Stop())
	require.NoError(t, <-startDone)
	require.Equal(t, int32(1), runs.Load(), "Start must not re-run a job already launched by Recover")
}

func TestJobManagerStartBeforeRecoverRunsJobOnce(t *testing.T) {
	db := startupTestSQLite(t)
	require.NoError(t, db.AddSyncer("A"))
	require.NoError(t, db.AddJob("job1", startupTestJobJSON("job1"), "A"))

	var runs atomic.Int32
	entered := make(chan struct{}, 4)

	jm := NewJobManager(db, startupTestFactory(), "A")
	jm.runJobFunc = func(job *Job) error {
		runs.Add(1)
		entered <- struct{}{}
		<-job.stop
		return nil
	}

	startDone := make(chan error, 1)
	go func() {
		startDone <- jm.Start()
	}()
	time.Sleep(30 * time.Millisecond)

	require.NoError(t, jm.Recover([]string{"job1"}))
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for recovered job to enter run loop")
	}

	// Re-invoking Recover for the same job must also be a no-op.
	require.NoError(t, jm.Recover([]string{"job1"}))
	time.Sleep(50 * time.Millisecond)

	require.Equal(t, int32(1), runs.Load())
	require.NoError(t, jm.Stop())
	require.NoError(t, <-startDone)
}

func TestJobManagerAddJobAndStartOrderingRunsJobOnce(t *testing.T) {
	for _, tc := range []struct {
		name string
		mode string
	}{
		{name: "add_before_start", mode: "add_first"},
		{name: "start_before_add", mode: "start_first"},
		{name: "concurrent_add_and_start", mode: "concurrent"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := startupTestSQLite(t)
			require.NoError(t, db.AddSyncer("A"))

			var runs atomic.Int32
			entered := make(chan struct{}, 4)

			jm := NewJobManager(db, startupTestFactory(), "A")
			jm.runJobFunc = func(job *Job) error {
				runs.Add(1)
				entered <- struct{}{}
				<-job.stop
				return nil
			}

			job := newStartupAddableJob("job_add", db)
			startDone := make(chan error, 1)

			switch tc.mode {
			case "add_first":
				require.NoError(t, jm.AddJob(job))
				<-entered
				go func() { startDone <- jm.Start() }()
			case "start_first":
				go func() { startDone <- jm.Start() }()
				time.Sleep(30 * time.Millisecond)
				require.NoError(t, jm.AddJob(job))
				<-entered
			case "concurrent":
				var startGate sync.WaitGroup
				startGate.Add(1)
				addDone := make(chan error, 1)
				go func() {
					startGate.Wait()
					startDone <- jm.Start()
				}()
				go func() {
					startGate.Wait()
					addDone <- jm.AddJob(job)
				}()
				startGate.Done()
				require.NoError(t, <-addDone)
				<-entered
			}

			select {
			case <-entered:
				t.Fatalf("mode %s launched duplicate run loop", tc.mode)
			case <-time.After(100 * time.Millisecond):
			}

			require.Equal(t, int32(1), runs.Load())
			require.NoError(t, jm.Stop())
			require.NoError(t, <-startDone)
			require.Equal(t, int32(1), runs.Load())
		})
	}
}

func TestJobManagerConcurrentRunJobGuardsSameInstance(t *testing.T) {
	jm := NewJobManager(nil, nil, "A")

	var active atomic.Int32
	var maxActive atomic.Int32
	var totalRuns atomic.Int32
	entered := make(chan struct{}, 1)
	release := make(chan struct{})

	jm.runJobFunc = func(job *Job) error {
		cur := active.Add(1)
		for {
			prev := maxActive.Load()
			if cur <= prev || maxActive.CompareAndSwap(prev, cur) {
				break
			}
		}
		totalRuns.Add(1)
		select {
		case entered <- struct{}{}:
		default:
		}
		<-release
		active.Add(-1)
		return nil
	}

	job := &Job{Name: "guarded_job", stop: make(chan struct{})}

	const callers = 16
	var barrier sync.WaitGroup
	barrier.Add(1)
	var callWG sync.WaitGroup
	for i := 0; i < callers; i++ {
		callWG.Add(1)
		go func() {
			defer callWG.Done()
			barrier.Wait()
			jm.runJob(job)
		}()
	}
	barrier.Done()
	callWG.Wait()

	<-entered
	require.Equal(t, int32(1), maxActive.Load(), "same *Job must never run concurrently")
	require.Equal(t, int32(1), totalRuns.Load(), "duplicate runJob calls while running must be skipped")

	close(release)
	jm.wg.Wait()
	require.False(t, job.running.Load(), "running guard must be cleared after goroutine exits")
}

func TestCheckerInitBeforeRunRecoversJobOnce(t *testing.T) {
	db := startupTestSQLite(t)
	require.NoError(t, db.AddSyncer("A:9190"))
	require.NoError(t, db.AddJob("job1", startupTestJobJSON("job1"), "A:9190"))

	var runs atomic.Int32
	entered := make(chan struct{}, 4)

	jm := NewJobManager(db, startupTestFactory(), "A:9190")
	jm.runJobFunc = func(job *Job) error {
		runs.Add(1)
		entered <- struct{}{}
		<-job.stop
		return nil
	}

	checker := NewChecker("A:9190", db, jm)

	startDone := make(chan error, 1)
	go func() { startDone <- jm.Start() }()

	require.NoError(t, checker.Init())
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for job recovered by Checker.Init")
	}

	checkerDone := make(chan error, 1)
	go func() { checkerDone <- checker.Run() }()
	time.Sleep(50 * time.Millisecond)

	require.Equal(t, int32(1), runs.Load())

	checker.Stop()
	require.NoError(t, <-checkerDone)
	require.NoError(t, jm.Stop())
	require.NoError(t, <-startDone)
}
