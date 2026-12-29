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
package storage

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/selectdb/ccr_syncer/pkg/xerror"
	"github.com/stretchr/testify/require"
)

type recordedStmt struct {
	query string
	args  []driver.Value
	inTx  bool
}

type mockSQLState struct {
	mu sync.Mutex

	queries []recordedStmt
	execs   []recordedStmt

	openedConns int
	closedConns int
	commits     int
	rollbacks   int

	rowsAffected int64

	execHook  func(query string, args []driver.NamedValue) (driver.Result, error)
	queryHook func(query string, args []driver.NamedValue) (driver.Rows, error)
}

func (s *mockSQLState) recordExec(query string, args []driver.NamedValue, inTx bool) {
	vals := make([]driver.Value, len(args))
	for i, a := range args {
		vals[i] = a.Value
	}
	s.mu.Lock()
	s.execs = append(s.execs, recordedStmt{query: query, args: vals, inTx: inTx})
	s.mu.Unlock()
}

func (s *mockSQLState) recordQuery(query string, args []driver.NamedValue, inTx bool) {
	vals := make([]driver.Value, len(args))
	for i, a := range args {
		vals[i] = a.Value
	}
	s.mu.Lock()
	s.queries = append(s.queries, recordedStmt{query: query, args: vals, inTx: inTx})
	s.mu.Unlock()
}

type mockSQLDriver struct {
	state *mockSQLState
}

func (d *mockSQLDriver) Open(name string) (driver.Conn, error) {
	d.state.mu.Lock()
	d.state.openedConns++
	d.state.mu.Unlock()
	return &mockSQLConn{state: d.state}, nil
}

type mockSQLConn struct {
	state      *mockSQLState
	inTx       bool
	activeRows int
	closed     bool
	mu         sync.Mutex
}

func (c *mockSQLConn) Prepare(query string) (driver.Stmt, error) {
	return nil, errors.New("prepare not implemented")
}

func (c *mockSQLConn) Close() error {
	c.mu.Lock()
	alreadyClosed := c.closed
	c.closed = true
	c.mu.Unlock()
	if !alreadyClosed {
		c.state.mu.Lock()
		c.state.closedConns++
		c.state.mu.Unlock()
	}
	return nil
}

func (c *mockSQLConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (c *mockSQLConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	c.mu.Lock()
	c.inTx = true
	c.mu.Unlock()
	return &mockSQLTx{conn: c}, nil
}

func (c *mockSQLConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	c.mu.Lock()
	inTx := c.inTx
	c.mu.Unlock()
	c.state.recordExec(query, args, inTx)

	c.state.mu.Lock()
	hook := c.state.execHook
	ra := c.state.rowsAffected
	c.state.mu.Unlock()
	if hook != nil {
		return hook(query, args)
	}
	return driver.RowsAffected(ra), nil
}

func (c *mockSQLConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	c.mu.Lock()
	inTx := c.inTx
	c.mu.Unlock()
	c.state.recordQuery(query, args, inTx)

	c.state.mu.Lock()
	hook := c.state.queryHook
	c.state.mu.Unlock()

	var rows driver.Rows
	var err error
	if hook != nil {
		rows, err = hook(query, args)
		if err != nil {
			return nil, err
		}
	} else {
		rows = &mockSQLRows{cols: []string{"col"}, data: [][]driver.Value{{int64(0)}}}
	}

	c.mu.Lock()
	c.activeRows++
	c.mu.Unlock()
	return &trackingRows{inner: rows, conn: c}, nil
}

type mockSQLTx struct {
	conn *mockSQLConn
}

func (tx *mockSQLTx) Commit() error {
	tx.conn.mu.Lock()
	active := tx.conn.activeRows
	tx.conn.inTx = false
	tx.conn.mu.Unlock()
	if active > 0 {
		return fmt.Errorf("commit called with %d unclosed rows", active)
	}
	tx.conn.state.mu.Lock()
	tx.conn.state.commits++
	tx.conn.state.mu.Unlock()
	return nil
}

func (tx *mockSQLTx) Rollback() error {
	tx.conn.mu.Lock()
	tx.conn.inTx = false
	tx.conn.mu.Unlock()
	tx.conn.state.mu.Lock()
	tx.conn.state.rollbacks++
	tx.conn.state.mu.Unlock()
	return nil
}

type trackingRows struct {
	inner  driver.Rows
	conn   *mockSQLConn
	closed bool
}

func (r *trackingRows) Columns() []string { return r.inner.Columns() }
func (r *trackingRows) Close() error {
	if !r.closed {
		r.closed = true
		r.conn.mu.Lock()
		r.conn.activeRows--
		r.conn.mu.Unlock()
	}
	return r.inner.Close()
}
func (r *trackingRows) Next(dest []driver.Value) error { return r.inner.Next(dest) }

type mockSQLRows struct {
	cols   []string
	data   [][]driver.Value
	idx    int
	endErr error
}

func (r *mockSQLRows) Columns() []string { return r.cols }
func (r *mockSQLRows) Close() error      { return nil }
func (r *mockSQLRows) Next(dest []driver.Value) error {
	if r.idx >= len(r.data) {
		if r.endErr != nil {
			return r.endErr
		}
		return io.EOF
	}
	copy(dest, r.data[r.idx])
	r.idx++
	return nil
}

var mockDriverCounter int64

func registerMockDriver(t *testing.T, st *mockSQLState) string {
	t.Helper()
	name := fmt.Sprintf("storage_mock_driver_%d", atomic.AddInt64(&mockDriverCounter, 1))
	sql.Register(name, &mockSQLDriver{state: st})
	return name
}

func openMockSQLDB(t *testing.T, st *mockSQLState) *sql.DB {
	t.Helper()
	driverName := registerMockDriver(t, st)
	db, err := sql.Open(driverName, "")
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func TestValidateSQLIdentifier(t *testing.T) {
	valid := []string{
		"ccr",
		"ccr_meta_01",
		"_private_schema",
		"CCR_Prod",
		strings.Repeat("a", maxSQLIdentifierLen),
	}
	for _, id := range valid {
		require.NoError(t, validateSQLIdentifier(id), "expected valid identifier: %q", id)
	}

	invalid := []string{
		"",
		"123db",
		"ccr-meta",
		"ccr.meta",
		"ccr; DROP DATABASE mysql;--",
		"ccr' OR '1'='1",
		"ccr`bad",
		`ccr"bad`,
		"ccr meta",
		"ccr\nmeta",
		"ccr\x00meta",
		strings.Repeat("a", maxSQLIdentifierLen+1),
	}
	for _, id := range invalid {
		err := validateSQLIdentifier(id)
		require.Error(t, err, "expected invalid identifier: %q", id)
		require.True(t, xerror.IsCategory(err, xerror.DB))
	}
}

func TestSQLite_GetStampAndJobs_SingleConnNoDeadlockAndConcurrent(t *testing.T) {
	dbIface, err := NewSQLiteDB(filepath.Join(t.TempDir(), "single_conn.db"))
	require.NoError(t, err)
	sdb := dbIface.(*SQLiteDB)
	t.Cleanup(func() { _ = sdb.db.Close() })

	require.NoError(t, sdb.AddSyncer("127.0.0.1:9190"))
	require.NoError(t, sdb.AddJob("job1", `{"name":"job1"}`, "127.0.0.1:9190"))
	require.NoError(t, sdb.AddJob("job2", `{"name":"job2"}`, "127.0.0.1:9190"))
	require.NoError(t, sdb.AddJob("other_job", `{"name":"other"}`, "127.0.0.2:9190"))

	// Force connection pool size to 1 (equivalent to --db_max_open_conns=1).
	sdb.db.SetMaxOpenConns(1)
	sdb.db.SetMaxIdleConns(1)

	type result struct {
		stamp int64
		jobs  []string
		err   error
	}
	done := make(chan result, 1)
	go func() {
		stamp, jobs, callErr := sdb.GetStampAndJobs("127.0.0.1:9190")
		done <- result{stamp: stamp, jobs: jobs, err: callErr}
	}()

	select {
	case res := <-done:
		require.NoError(t, res.err)
		require.Greater(t, res.stamp, int64(0))
		sort.Strings(res.jobs)
		require.Equal(t, []string{"job1", "job2"}, res.jobs)
	case <-time.After(3 * time.Second):
		t.Fatal("SQLiteDB.GetStampAndJobs deadlocked with MaxOpenConns(1)")
	}

	// Querying a missing syncer must roll back cleanly without leaking the single pool connection.
	_, _, err = sdb.GetStampAndJobs("missing-syncer")
	require.Error(t, err)

	// Concurrent callers sharing the single connection must all succeed without deadlock or race.
	var wg sync.WaitGroup
	errCh := make(chan error, 16)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			for j := 0; j < 5; j++ {
				stamp, jobs, callErr := sdb.GetStampAndJobs("127.0.0.1:9190")
				if callErr != nil {
					errCh <- callErr
					return
				}
				if stamp <= 0 || len(jobs) != 2 {
					errCh <- fmt.Errorf("unexpected stamp=%d jobs=%v", stamp, jobs)
					return
				}
				if _, callErr = sdb.GetAllData(); callErr != nil {
					errCh <- callErr
					return
				}
			}
		}(i)
	}
	wg.Wait()
	close(errCh)
	for callErr := range errCh {
		require.NoError(t, callErr)
	}
}

func TestSQLite_RebalanceLoadFromDeadSyncers_SingleConn(t *testing.T) {
	dbIface, err := NewSQLiteDB(filepath.Join(t.TempDir(), "rebalance.db"))
	require.NoError(t, err)
	sdb := dbIface.(*SQLiteDB)
	t.Cleanup(func() { _ = sdb.db.Close() })

	require.NoError(t, sdb.AddSyncer("dead-1"))
	require.NoError(t, sdb.AddSyncer("alive-1"))
	require.NoError(t, sdb.AddSyncer("alive-2"))
	require.NoError(t, sdb.AddJob("job-a", `{"name":"job-a"}`, "dead-1"))
	require.NoError(t, sdb.AddJob("job-b", `{"name":"job-b"}`, "dead-1"))
	require.NoError(t, sdb.AddJob("job-c", `{"name":"job-c"}`, "alive-1"))

	sdb.db.SetMaxOpenConns(1)
	sdb.db.SetMaxIdleConns(1)

	require.NoError(t, sdb.RebalanceLoadFromDeadSyncers([]string{"dead-1"}))

	_, _, err = sdb.GetStampAndJobs("dead-1")
	require.Error(t, err)

	_, jobs1, err := sdb.GetStampAndJobs("alive-1")
	require.NoError(t, err)
	_, jobs2, err := sdb.GetStampAndJobs("alive-2")
	require.NoError(t, err)
	require.Equal(t, 3, len(jobs1)+len(jobs2))
}

func TestSQLite_SpecialCharactersAndInjectionPayloads(t *testing.T) {
	dbIface, err := NewSQLiteDB(filepath.Join(t.TempDir(), "special_chars.db"))
	require.NoError(t, err)
	sdb := dbIface.(*SQLiteDB)
	t.Cleanup(func() { _ = sdb.db.Close() })

	host := "10.0.0.1:9190' OR '1'='1"
	jobName := "job'1; DROP TABLE jobs;--"
	jobInfo := `{"name":"job'1","src":{"password":"pa'ss\\word; --"},"dest":{"path":"/a'b/c"}}`
	updatedInfo := `{"name":"job'1","src":{"password":"new'pa'ss"}}`
	progress := `{"commit_seq":101,"note":"o'clock; DELETE FROM progresses;--"}`

	require.NoError(t, sdb.AddSyncer(host))
	require.NoError(t, sdb.AddJob(jobName, jobInfo, host))

	exists, err := sdb.IsJobExist(jobName)
	require.NoError(t, err)
	require.True(t, exists)

	gotInfo, err := sdb.GetJobInfo(jobName)
	require.NoError(t, err)
	require.Equal(t, jobInfo, gotInfo)

	gotBelong, err := sdb.GetJobBelong(jobName)
	require.NoError(t, err)
	require.Equal(t, host, gotBelong)

	require.NoError(t, sdb.UpdateJob(jobName, updatedInfo))
	gotInfo, err = sdb.GetJobInfo(jobName)
	require.NoError(t, err)
	require.Equal(t, updatedInfo, gotInfo)

	require.NoError(t, sdb.UpdateProgress(jobName, progress))
	// Idempotent update with identical progress must succeed on SQLite.
	require.NoError(t, sdb.UpdateProgress(jobName, progress))

	pExists, err := sdb.IsProgressExist(jobName)
	require.NoError(t, err)
	require.True(t, pExists)

	gotProgress, err := sdb.GetProgress(jobName)
	require.NoError(t, err)
	require.Equal(t, progress, gotProgress)

	stamp, jobs, err := sdb.GetStampAndJobs(host)
	require.NoError(t, err)
	require.Greater(t, stamp, int64(0))
	require.Equal(t, []string{jobName}, jobs)

	allJobs, err := sdb.GetJobs()
	require.NoError(t, err)
	require.Equal(t, []string{jobName}, allJobs)

	require.NoError(t, sdb.RemoveJob(jobName))
	exists, err = sdb.IsJobExist(jobName)
	require.NoError(t, err)
	require.False(t, exists)
	pExists, err = sdb.IsProgressExist(jobName)
	require.NoError(t, err)
	require.False(t, pExists)
}

func TestMysqlAndPostgres_GetStampAndJobs_SingleConnNoDeadlock(t *testing.T) {
	newState := func() *mockSQLState {
		return &mockSQLState{
			rowsAffected: 1,
			queryHook: func(query string, args []driver.NamedValue) (driver.Rows, error) {
				if strings.Contains(query, "SELECT timestamp") {
					return &mockSQLRows{
						cols: []string{"timestamp"},
						data: [][]driver.Value{{int64(123456789)}},
					}, nil
				}
				return &mockSQLRows{
					cols: []string{"job_name"},
					data: [][]driver.Value{{"job-1"}, {"job-2"}},
				}, nil
			},
		}
	}

	t.Run("mysql", func(t *testing.T) {
		st := newState()
		rawDB := openMockSQLDB(t, st)
		rawDB.SetMaxOpenConns(1)
		rawDB.SetMaxIdleConns(1)
		mdb := &MysqlDB{db: rawDB, dbName: "ccr"}

		done := make(chan error, 1)
		var stamp int64
		var jobs []string
		go func() {
			var err error
			stamp, jobs, err = mdb.GetStampAndJobs("syncer-1")
			done <- err
		}()

		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(3 * time.Second):
			t.Fatal("MysqlDB.GetStampAndJobs deadlocked with MaxOpenConns(1)")
		}
		require.Equal(t, int64(123456789), stamp)
		require.Equal(t, []string{"job-1", "job-2"}, jobs)
		require.Equal(t, 1, st.commits)
		require.Equal(t, 0, st.rollbacks)
		require.Len(t, st.queries, 2)
		require.True(t, st.queries[0].inTx)
		require.True(t, st.queries[1].inTx)
		require.Equal(t, "SELECT job_name FROM jobs WHERE belong_to = ?", st.queries[1].query)
		require.Equal(t, []driver.Value{"syncer-1"}, st.queries[1].args)
	})

	t.Run("postgresql", func(t *testing.T) {
		st := newState()
		rawDB := openMockSQLDB(t, st)
		rawDB.SetMaxOpenConns(1)
		rawDB.SetMaxIdleConns(1)
		pgdb := &PostgresqlDB{db: rawDB, dbName: "custom_schema"}

		done := make(chan error, 1)
		var stamp int64
		var jobs []string
		go func() {
			var err error
			stamp, jobs, err = pgdb.GetStampAndJobs("syncer-1")
			done <- err
		}()

		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(3 * time.Second):
			t.Fatal("PostgresqlDB.GetStampAndJobs deadlocked with MaxOpenConns(1)")
		}
		require.Equal(t, int64(123456789), stamp)
		require.Equal(t, []string{"job-1", "job-2"}, jobs)
		require.Equal(t, 1, st.commits)
		require.Equal(t, 0, st.rollbacks)
		require.Len(t, st.queries, 2)
		require.True(t, st.queries[0].inTx)
		require.True(t, st.queries[1].inTx)
		require.Equal(t, "SELECT job_name FROM custom_schema.jobs WHERE belong_to = $1", st.queries[1].query)
		require.Equal(t, []driver.Value{"syncer-1"}, st.queries[1].args)
	})

	t.Run("rows_err_rolls_back_tx", func(t *testing.T) {
		iterErr := errors.New("stream reset")
		makeErrState := func() *mockSQLState {
			return &mockSQLState{
				rowsAffected: 1,
				queryHook: func(query string, args []driver.NamedValue) (driver.Rows, error) {
					if strings.Contains(query, "SELECT timestamp") {
						return &mockSQLRows{
							cols: []string{"timestamp"},
							data: [][]driver.Value{{int64(42)}},
						}, nil
					}
					return &mockSQLRows{
						cols:   []string{"job_name"},
						data:   [][]driver.Value{{"job-1"}},
						endErr: iterErr,
					}, nil
				},
			}
		}

		for _, tc := range []struct {
			name string
			fn   func(*sql.DB) error
		}{
			{"sqlite", func(db *sql.DB) error { _, _, err := (&SQLiteDB{db: db}).GetStampAndJobs("h"); return err }},
			{"mysql", func(db *sql.DB) error {
				_, _, err := (&MysqlDB{db: db, dbName: "ccr"}).GetStampAndJobs("h")
				return err
			}},
			{"postgresql", func(db *sql.DB) error {
				_, _, err := (&PostgresqlDB{db: db, dbName: "ccr"}).GetStampAndJobs("h")
				return err
			}},
		} {
			st := makeErrState()
			rawDB := openMockSQLDB(t, st)
			rawDB.SetMaxOpenConns(1)
			err := tc.fn(rawDB)
			require.Error(t, err, tc.name)
			require.Equal(t, 0, st.commits, tc.name)
			require.Equal(t, 1, st.rollbacks, tc.name)
		}
	})
}

func TestRowsAffectedValidation_AllBackends(t *testing.T) {
	st := &mockSQLState{rowsAffected: 1}
	rawDB := openMockSQLDB(t, st)
	mdb := &MysqlDB{db: rawDB, dbName: "ccr"}
	pgdb := &PostgresqlDB{db: rawDB, dbName: "ccr"}
	sdb := &SQLiteDB{db: rawDB}

	// SQLite and PostgreSQL ON CONFLICT DO UPDATE always report 1 affected row.
	for _, ra := range []int64{0, 2, -1} {
		st.mu.Lock()
		st.rowsAffected = ra
		st.mu.Unlock()

		err := sdb.UpdateProgress("job1", `{"commit_seq":1}`)
		require.Error(t, err, "sqlite UpdateProgress must fail when RowsAffected=%d", ra)
		require.True(t, xerror.IsCategory(err, xerror.DB))

		err = sdb.AddSyncer("127.0.0.1:9190")
		require.Error(t, err, "sqlite AddSyncer must fail when RowsAffected=%d", ra)
		require.True(t, xerror.IsCategory(err, xerror.DB))

		err = pgdb.UpdateProgress("job1", `{"commit_seq":1}`)
		require.Error(t, err, "postgresql UpdateProgress must fail when RowsAffected=%d", ra)
		require.True(t, xerror.IsCategory(err, xerror.DB))

		err = pgdb.AddSyncer("127.0.0.1:9190")
		require.Error(t, err, "postgresql AddSyncer must fail when RowsAffected=%d", ra)
		require.True(t, xerror.IsCategory(err, xerror.DB))
	}

	// Valid RowsAffected=1 succeeds on SQLite and PostgreSQL.
	st.mu.Lock()
	st.rowsAffected = 1
	st.mu.Unlock()
	require.NoError(t, sdb.UpdateProgress("job1", `{"commit_seq":1}`))
	require.NoError(t, sdb.AddSyncer("127.0.0.1:9190"))
	require.NoError(t, pgdb.UpdateProgress("job1", `{"commit_seq":1}`))
	require.NoError(t, pgdb.AddSyncer("127.0.0.1:9190"))

	// MySQL ON DUPLICATE KEY UPDATE legitimately returns 0 (no-op), 1 (insert), or 2 (update).
	for _, ra := range []int64{0, 1, 2} {
		st.mu.Lock()
		st.rowsAffected = ra
		st.mu.Unlock()
		require.NoError(t, mdb.UpdateProgress("job1", `{"commit_seq":1}`), "mysql UpdateProgress should allow RowsAffected=%d", ra)
		require.NoError(t, mdb.AddSyncer("127.0.0.1:9190"), "mysql AddSyncer should allow RowsAffected=%d", ra)
	}

	// Out-of-range RowsAffected on MySQL must return an error instead of being silenced by Wrapf(nil).
	for _, ra := range []int64{-1, 3} {
		st.mu.Lock()
		st.rowsAffected = ra
		st.mu.Unlock()

		err := mdb.UpdateProgress("job1", `{"commit_seq":1}`)
		require.Error(t, err, "mysql UpdateProgress must fail when RowsAffected=%d", ra)
		require.True(t, xerror.IsCategory(err, xerror.DB))

		err = mdb.AddSyncer("127.0.0.1:9190")
		require.Error(t, err, "mysql AddSyncer must fail when RowsAffected=%d", ra)
		require.True(t, xerror.IsCategory(err, xerror.DB))
	}
}

func TestPostgres_SchemaQualificationAndParameterizedSQL(t *testing.T) {
	const schema = "custom_ccr_schema"
	const jobName = "job'1; DROP TABLE jobs;--"
	const jobInfo = `{"name":"job'1","src":{"password":"pa'ss"}}`
	const hostInfo = "127.0.0.1:9190' OR '1'='1"
	const progress = `{"commit_seq":101,"msg":"it's ok"}`
	encodedProgress := base64.StdEncoding.EncodeToString([]byte(progress))

	var existCount int64
	st := &mockSQLState{
		rowsAffected: 1,
		queryHook: func(query string, args []driver.NamedValue) (driver.Rows, error) {
			switch {
			case strings.Contains(query, "SELECT COUNT(*)"):
				return &mockSQLRows{cols: []string{"cnt"}, data: [][]driver.Value{{existCount}}}, nil
			case strings.Contains(query, "SELECT job_info"):
				return &mockSQLRows{cols: []string{"job_info"}, data: [][]driver.Value{{jobInfo}}}, nil
			case strings.Contains(query, "SELECT belong_to"):
				return &mockSQLRows{cols: []string{"belong_to"}, data: [][]driver.Value{{hostInfo}}}, nil
			case strings.Contains(query, "SELECT progress"):
				return &mockSQLRows{cols: []string{"progress"}, data: [][]driver.Value{{encodedProgress}}}, nil
			case strings.Contains(query, "SELECT timestamp"):
				return &mockSQLRows{cols: []string{"timestamp"}, data: [][]driver.Value{{int64(999)}}}, nil
			case strings.Contains(query, "SELECT job_name, belong_to"):
				return &mockSQLRows{cols: []string{"job_name", "belong_to"}, data: [][]driver.Value{{jobName, hostInfo}}}, nil
			case strings.Contains(query, "SELECT host_info, timestamp"):
				return &mockSQLRows{cols: []string{"host_info", "timestamp"}, data: [][]driver.Value{{hostInfo, int64(999)}}}, nil
			case strings.Contains(query, "SELECT host_info"):
				return &mockSQLRows{cols: []string{"host_info"}, data: [][]driver.Value{{hostInfo}}}, nil
			default:
				return &mockSQLRows{cols: []string{"job_name"}, data: [][]driver.Value{{jobName}}}, nil
			}
		},
	}

	rawDB := openMockSQLDB(t, st)
	pgdb := &PostgresqlDB{db: rawDB, dbName: schema}

	existCount = 0
	require.NoError(t, pgdb.AddJob(jobName, jobInfo, hostInfo))
	existCount = 1
	require.NoError(t, pgdb.UpdateJob(jobName, jobInfo))
	_, err := pgdb.IsJobExist(jobName)
	require.NoError(t, err)
	gotInfo, err := pgdb.GetJobInfo(jobName)
	require.NoError(t, err)
	require.Equal(t, jobInfo, gotInfo)
	gotBelong, err := pgdb.GetJobBelong(jobName)
	require.NoError(t, err)
	require.Equal(t, hostInfo, gotBelong)
	require.NoError(t, pgdb.UpdateProgress(jobName, progress))
	_, err = pgdb.IsProgressExist(jobName)
	require.NoError(t, err)
	gotProgress, err := pgdb.GetProgress(jobName)
	require.NoError(t, err)
	require.Equal(t, progress, gotProgress)
	require.NoError(t, pgdb.AddSyncer(hostInfo))
	_, err = pgdb.RefreshSyncer(hostInfo, 999)
	require.NoError(t, err)
	_, _, err = pgdb.GetStampAndJobs(hostInfo)
	require.NoError(t, err)
	jobs, err := pgdb.GetJobs()
	require.NoError(t, err)
	require.Equal(t, []string{jobName}, jobs)
	_, err = pgdb.GetDeadSyncers(1000)
	require.NoError(t, err)
	require.NoError(t, pgdb.RebalanceLoadFromDeadSyncers([]string{hostInfo}))
	_, err = pgdb.GetAllData()
	require.NoError(t, err)
	require.NoError(t, pgdb.RemoveJob(jobName))

	// Specifically verify GetJobs uses schema-qualified table name.
	foundGetJobs := false
	for _, q := range st.queries {
		if q.query == fmt.Sprintf("SELECT job_name FROM %s.jobs", schema) {
			foundGetJobs = true
		}
	}
	require.True(t, foundGetJobs, "PostgresqlDB.GetJobs must query %s.jobs", schema)

	// Verify EVERY executed query/exec uses schema prefix and never interpolates raw payloads.
	allStmts := append(append([]recordedStmt(nil), st.queries...), st.execs...)
	require.NotEmpty(t, allStmts)
	for _, stmt := range allStmts {
		require.Contains(t, stmt.query, schema+".", "missing schema prefix in SQL: %s", stmt.query)
		require.NotContains(t, stmt.query, "DROP TABLE", "raw payload interpolated into SQL: %s", stmt.query)
		require.NotContains(t, stmt.query, "pa'ss", "raw job_info interpolated into SQL: %s", stmt.query)
		require.NotContains(t, stmt.query, "OR '1'='1", "raw host_info interpolated into SQL: %s", stmt.query)
		require.NotContains(t, stmt.query, encodedProgress, "raw progress interpolated into SQL: %s", stmt.query)
		if len(stmt.args) > 0 {
			require.Contains(t, stmt.query, "$1", "expected PG placeholder in SQL: %s", stmt.query)
		}
	}

	// Verify AddJob passed the raw values as positional parameters.
	require.Equal(t, fmt.Sprintf("INSERT INTO %s.jobs (job_name, job_info, belong_to) VALUES ($1, $2, $3)", schema), st.execs[0].query)
	require.Equal(t, []driver.Value{jobName, jobInfo, hostInfo}, st.execs[0].args)

	// Verify invalid schema name on struct is rejected before executing any SQL.
	badPG := &PostgresqlDB{db: rawDB, dbName: "ccr; DROP SCHEMA public;--"}
	prevQueries := len(st.queries)
	_, err = badPG.GetJobs()
	require.Error(t, err)
	require.Equal(t, prevQueries, len(st.queries))
}

func TestMysql_ParameterizedSQL_AllMethodsAndRollbackOnOrphanError(t *testing.T) {
	const jobName = "job'1; DROP TABLE jobs;--"
	const jobInfo = `{"name":"job'1","src":{"password":"pa'ss"}}`
	const hostInfo = "127.0.0.1:9190' OR '1'='1"
	const progress = `{"commit_seq":101,"msg":"it's ok"}`
	encodedProgress := base64.StdEncoding.EncodeToString([]byte(progress))

	var existCount int64
	st := &mockSQLState{
		rowsAffected: 1,
		queryHook: func(query string, args []driver.NamedValue) (driver.Rows, error) {
			switch {
			case strings.Contains(query, "SELECT COUNT(*)"):
				return &mockSQLRows{cols: []string{"cnt"}, data: [][]driver.Value{{existCount}}}, nil
			case strings.Contains(query, "SELECT job_info"):
				return &mockSQLRows{cols: []string{"job_info"}, data: [][]driver.Value{{jobInfo}}}, nil
			case strings.Contains(query, "SELECT belong_to"):
				return &mockSQLRows{cols: []string{"belong_to"}, data: [][]driver.Value{{hostInfo}}}, nil
			case strings.Contains(query, "SELECT progress"):
				return &mockSQLRows{cols: []string{"progress"}, data: [][]driver.Value{{encodedProgress}}}, nil
			case strings.Contains(query, "SELECT timestamp"):
				return &mockSQLRows{cols: []string{"timestamp"}, data: [][]driver.Value{{int64(999)}}}, nil
			case strings.Contains(query, "SELECT job_name, belong_to"):
				return &mockSQLRows{cols: []string{"job_name", "belong_to"}, data: [][]driver.Value{{jobName, hostInfo}}}, nil
			case strings.Contains(query, "SELECT host_info, timestamp"):
				return &mockSQLRows{cols: []string{"host_info", "timestamp"}, data: [][]driver.Value{{hostInfo, int64(999)}}}, nil
			case strings.Contains(query, "SELECT host_info"):
				return &mockSQLRows{cols: []string{"host_info"}, data: [][]driver.Value{{hostInfo}}}, nil
			default:
				return &mockSQLRows{cols: []string{"job_name"}, data: [][]driver.Value{{jobName}}}, nil
			}
		},
	}

	rawDB := openMockSQLDB(t, st)
	mdb := &MysqlDB{db: rawDB, dbName: "ccr"}

	existCount = 0
	require.NoError(t, mdb.AddJob(jobName, jobInfo, hostInfo))
	existCount = 1
	require.NoError(t, mdb.UpdateJob(jobName, jobInfo))
	_, err := mdb.IsJobExist(jobName)
	require.NoError(t, err)
	gotInfo, err := mdb.GetJobInfo(jobName)
	require.NoError(t, err)
	require.Equal(t, jobInfo, gotInfo)
	gotBelong, err := mdb.GetJobBelong(jobName)
	require.NoError(t, err)
	require.Equal(t, hostInfo, gotBelong)
	require.NoError(t, mdb.UpdateProgress(jobName, progress))
	_, err = mdb.IsProgressExist(jobName)
	require.NoError(t, err)
	gotProgress, err := mdb.GetProgress(jobName)
	require.NoError(t, err)
	require.Equal(t, progress, gotProgress)
	require.NoError(t, mdb.AddSyncer(hostInfo))
	_, err = mdb.RefreshSyncer(hostInfo, 999)
	require.NoError(t, err)
	_, _, err = mdb.GetStampAndJobs(hostInfo)
	require.NoError(t, err)
	_, err = mdb.GetJobs()
	require.NoError(t, err)
	_, err = mdb.GetDeadSyncers(1000)
	require.NoError(t, err)
	require.NoError(t, mdb.RebalanceLoadFromDeadSyncers([]string{hostInfo}))
	_, err = mdb.GetAllData()
	require.NoError(t, err)
	require.NoError(t, mdb.RemoveJob(jobName))

	allStmts := append(append([]recordedStmt(nil), st.queries...), st.execs...)
	require.NotEmpty(t, allStmts)
	for _, stmt := range allStmts {
		require.NotContains(t, stmt.query, "DROP TABLE", "raw payload interpolated into SQL: %s", stmt.query)
		require.NotContains(t, stmt.query, "pa'ss", "raw job_info interpolated into SQL: %s", stmt.query)
		require.NotContains(t, stmt.query, "OR '1'='1", "raw host_info interpolated into SQL: %s", stmt.query)
		require.NotContains(t, stmt.query, encodedProgress, "raw progress interpolated into SQL: %s", stmt.query)
		if len(stmt.args) > 0 {
			require.Contains(t, stmt.query, "?", "expected MySQL placeholder in SQL: %s", stmt.query)
		}
	}

	require.Equal(t, "INSERT INTO jobs (job_name, job_info, belong_to) VALUES (?, ?, ?)", st.execs[0].query)
	require.Equal(t, []driver.Value{jobName, jobInfo, hostInfo}, st.execs[0].args)

	// Verify RebalanceLoadFromDeadSyncers rolls back when getOrphanJobs fails
	// (regression for shadowed `orphanJobs, err :=` preventing defer rollback).
	errState := &mockSQLState{
		queryHook: func(query string, args []driver.NamedValue) (driver.Rows, error) {
			return nil, errors.New("orphan query failed")
		},
	}
	errDB := openMockSQLDB(t, errState)
	errMDB := &MysqlDB{db: errDB, dbName: "ccr"}
	err = errMDB.RebalanceLoadFromDeadSyncers([]string{"dead-syncer"})
	require.Error(t, err)
	require.Equal(t, 0, errState.commits)
	require.Equal(t, 1, errState.rollbacks)
}

func TestNewDB_DDLConnectionCloseOnFailureAndIdentifierValidation(t *testing.T) {
	t.Run("mysql_invalid_db_name_rejected_without_opening_conn", func(t *testing.T) {
		st := &mockSQLState{}
		driverName := registerMockDriver(t, st)
		_, err := newMysqlDBWithDriver(driverName, "ddl", "db", "127.0.0.1", 3306, "user", "ccr; DROP DATABASE mysql;--")
		require.Error(t, err)
		require.Equal(t, 0, st.openedConns)
		require.Empty(t, st.execs)
	})

	t.Run("mysql_create_database_failure_closes_dbForDDL", func(t *testing.T) {
		st := &mockSQLState{
			execHook: func(query string, args []driver.NamedValue) (driver.Result, error) {
				if strings.HasPrefix(query, "CREATE DATABASE") {
					return nil, errors.New("access denied")
				}
				return driver.RowsAffected(0), nil
			},
		}
		driverName := registerMockDriver(t, st)
		_, err := newMysqlDBWithDriver(driverName, "ddl", "db", "127.0.0.1", 3306, "user", "ccr_meta")
		require.Error(t, err)
		require.Equal(t, 1, st.openedConns)
		require.Equal(t, 1, st.closedConns, "dbForDDL must be closed when CREATE DATABASE fails")
		require.Equal(t, "CREATE DATABASE IF NOT EXISTS `ccr_meta`", st.execs[0].query)
	})

	t.Run("mysql_create_table_failure_closes_both_dbs", func(t *testing.T) {
		st := &mockSQLState{
			execHook: func(query string, args []driver.NamedValue) (driver.Result, error) {
				if strings.Contains(query, "CREATE TABLE IF NOT EXISTS progresses") {
					return nil, errors.New("disk full")
				}
				return driver.RowsAffected(0), nil
			},
		}
		driverName := registerMockDriver(t, st)
		_, err := newMysqlDBWithDriver(driverName, "ddl", "db", "127.0.0.1", 3306, "user", "ccr_meta")
		require.Error(t, err)
		require.Equal(t, 2, st.openedConns)
		require.Equal(t, 2, st.closedConns, "both dbForDDL and business db must be closed when table creation fails")
	})

	t.Run("mysql_init_success_closes_dbForDDL", func(t *testing.T) {
		st := &mockSQLState{}
		driverName := registerMockDriver(t, st)
		dbIface, err := newMysqlDBWithDriver(driverName, "ddl", "db", "127.0.0.1", 3306, "user", "ccr_meta")
		require.NoError(t, err)
		mdb := dbIface.(*MysqlDB)
		require.Equal(t, 2, st.openedConns)
		require.Equal(t, 1, st.closedConns, "dbForDDL must be closed after CREATE DATABASE succeeds")
		require.NoError(t, mdb.db.Close())
		require.Equal(t, 2, st.closedConns)
	})

	t.Run("postgres_invalid_schema_rejected_without_opening_conn", func(t *testing.T) {
		st := &mockSQLState{}
		driverName := registerMockDriver(t, st)
		_, err := newPostgresqlDBWithDriver(driverName, "dsn", "127.0.0.1", 5432, "ccr; DROP SCHEMA public;--")
		require.Error(t, err)
		require.Equal(t, 0, st.openedConns)
		require.Empty(t, st.execs)
	})

	t.Run("postgres_create_schema_failure_closes_db", func(t *testing.T) {
		st := &mockSQLState{
			execHook: func(query string, args []driver.NamedValue) (driver.Result, error) {
				if strings.HasPrefix(query, "CREATE SCHEMA") {
					return nil, errors.New("permission denied")
				}
				return driver.RowsAffected(0), nil
			},
		}
		driverName := registerMockDriver(t, st)
		_, err := newPostgresqlDBWithDriver(driverName, "dsn", "127.0.0.1", 5432, "ccr_schema")
		require.Error(t, err)
		require.Equal(t, 1, st.openedConns)
		require.Equal(t, 1, st.closedConns, "pg db must be closed when CREATE SCHEMA fails")
	})

	t.Run("postgres_create_table_failure_closes_db", func(t *testing.T) {
		st := &mockSQLState{
			execHook: func(query string, args []driver.NamedValue) (driver.Result, error) {
				if strings.Contains(query, "CREATE TABLE IF NOT EXISTS ccr_schema.syncers") {
					return nil, errors.New("disk full")
				}
				return driver.RowsAffected(0), nil
			},
		}
		driverName := registerMockDriver(t, st)
		_, err := newPostgresqlDBWithDriver(driverName, "dsn", "127.0.0.1", 5432, "ccr_schema")
		require.Error(t, err)
		require.Equal(t, 1, st.openedConns)
		require.Equal(t, 1, st.closedConns, "pg db must be closed when CREATE TABLE fails")
	})
}
