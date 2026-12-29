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
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	mysql "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
)

// recordedStmt captures a single SQL statement executed through the fake driver.
type recordedStmt struct {
	query string
	args  []driver.NamedValue
	isQry bool
}

// fakeMetaState holds in-memory jobs/syncers tables with snapshot rollback support.
type fakeMetaState struct {
	mu           sync.Mutex
	schemaPrefix string // "" for sqlite/mysql, "ccr." for postgresql
	jobs         map[string]string
	syncers      map[string]int64
	stmts        []recordedStmt
	txBegins     int
	txCommits    int
	txRollbacks  int
	failHook     func(query string, args []driver.NamedValue, execCount int) error
	execCount    int

	// Active transaction snapshot (single-tx model for deterministic unit tests).
	inTx        bool
	snapJobs    map[string]string
	snapSyncers map[string]int64
}

func newFakeMetaState(schemaPrefix string) *fakeMetaState {
	return &fakeMetaState{
		schemaPrefix: schemaPrefix,
		jobs:         make(map[string]string),
		syncers:      make(map[string]int64),
	}
}

func cloneStringMap(src map[string]string) map[string]string {
	dst := make(map[string]string, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

func cloneInt64Map(src map[string]int64) map[string]int64 {
	dst := make(map[string]int64, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

var (
	fakeDriverRegistryMu sync.Mutex
	fakeDriverStates     = make(map[string]*fakeMetaState)
	fakeDriverSeq        uint64
)

func init() {
	sql.Register("ccr_fake_rebalance", &fakeMetaDriver{})
}

func openFakeMetaDB(t *testing.T, state *fakeMetaState) *sql.DB {
	t.Helper()
	dsn := fmt.Sprintf("fake-%d", atomic.AddUint64(&fakeDriverSeq, 1))
	fakeDriverRegistryMu.Lock()
	fakeDriverStates[dsn] = state
	fakeDriverRegistryMu.Unlock()

	db, err := sql.Open("ccr_fake_rebalance", dsn)
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = db.Close()
		fakeDriverRegistryMu.Lock()
		delete(fakeDriverStates, dsn)
		fakeDriverRegistryMu.Unlock()
	})
	return db
}

type fakeMetaDriver struct{}

func (d *fakeMetaDriver) Open(name string) (driver.Conn, error) {
	fakeDriverRegistryMu.Lock()
	state, ok := fakeDriverStates[name]
	fakeDriverRegistryMu.Unlock()
	if !ok {
		return nil, fmt.Errorf("unknown fake dsn: %s", name)
	}
	return &fakeMetaConn{state: state}, nil
}

type fakeMetaConn struct {
	state *fakeMetaState
}

func (c *fakeMetaConn) Prepare(query string) (driver.Stmt, error) {
	return nil, errors.New("Prepare not used; ExecContext/QueryContext should be called")
}

func (c *fakeMetaConn) Close() error { return nil }

func (c *fakeMetaConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (c *fakeMetaConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	c.state.mu.Lock()
	defer c.state.mu.Unlock()
	c.state.txBegins++
	c.state.inTx = true
	c.state.snapJobs = cloneStringMap(c.state.jobs)
	c.state.snapSyncers = cloneInt64Map(c.state.syncers)
	return &fakeMetaTx{state: c.state}, nil
}

type fakeMetaTx struct {
	state *fakeMetaState
}

func (tx *fakeMetaTx) Commit() error {
	tx.state.mu.Lock()
	defer tx.state.mu.Unlock()
	tx.state.txCommits++
	tx.state.inTx = false
	tx.state.snapJobs = nil
	tx.state.snapSyncers = nil
	return nil
}

func (tx *fakeMetaTx) Rollback() error {
	tx.state.mu.Lock()
	defer tx.state.mu.Unlock()
	tx.state.txRollbacks++
	if tx.state.inTx {
		tx.state.jobs = tx.state.snapJobs
		tx.state.syncers = tx.state.snapSyncers
		tx.state.inTx = false
		tx.state.snapJobs = nil
		tx.state.snapSyncers = nil
	}
	return nil
}

var (
	reQuestionMark = regexp.MustCompile(`\?`)
	reDollarParam  = regexp.MustCompile(`\$\d+`)
)

func countSQLPlaceholders(query string) int {
	if q := len(reQuestionMark.FindAllStringIndex(query, -1)); q > 0 {
		return q
	}
	return len(reDollarParam.FindAllStringIndex(query, -1))
}

func (c *fakeMetaConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	c.state.mu.Lock()
	defer c.state.mu.Unlock()

	c.state.execCount++
	copiedArgs := append([]driver.NamedValue(nil), args...)
	c.state.stmts = append(c.state.stmts, recordedStmt{
		query: query,
		args:  copiedArgs,
		isQry: false,
	})

	if c.state.failHook != nil {
		if err := c.state.failHook(query, copiedArgs, c.state.execCount); err != nil {
			return nil, err
		}
	}

	norm := strings.TrimSpace(query)
	if strings.HasPrefix(norm, "CREATE ") {
		return driver.RowsAffected(0), nil
	}

	if strings.HasPrefix(norm, fmt.Sprintf("DELETE FROM %ssyncers WHERE host_info IN (", c.state.schemaPrefix)) {
		if countSQLPlaceholders(norm) != len(args) {
			return nil, fmt.Errorf("placeholder count mismatch in DELETE: %s", norm)
		}
		var affected int64
		for _, arg := range args {
			host := arg.Value.(string)
			if _, ok := c.state.syncers[host]; ok {
				delete(c.state.syncers, host)
				affected++
			}
		}
		return driver.RowsAffected(affected), nil
	}

	if strings.HasPrefix(norm, fmt.Sprintf("UPDATE %sjobs SET belong_to = ", c.state.schemaPrefix)) &&
		strings.Contains(norm, " WHERE job_name IN (") {
		if countSQLPlaceholders(norm) != len(args) {
			return nil, fmt.Errorf("placeholder count mismatch in UPDATE jobs: %s", norm)
		}
		targetHost := args[0].Value.(string)
		var affected int64
		for _, arg := range args[1:] {
			jobName := arg.Value.(string)
			if _, ok := c.state.jobs[jobName]; ok {
				c.state.jobs[jobName] = targetHost
				affected++
			}
		}
		return driver.RowsAffected(affected), nil
	}

	if strings.HasPrefix(norm, fmt.Sprintf("UPDATE %ssyncers SET timestamp = ", c.state.schemaPrefix)) &&
		strings.Contains(norm, " WHERE host_info IN (") {
		if countSQLPlaceholders(norm) != len(args) {
			return nil, fmt.Errorf("placeholder count mismatch in UPDATE syncers: %s", norm)
		}
		ts := args[0].Value.(int64)
		var affected int64
		for _, arg := range args[1:] {
			host := arg.Value.(string)
			if _, ok := c.state.syncers[host]; ok {
				c.state.syncers[host] = ts
				affected++
			}
		}
		return driver.RowsAffected(affected), nil
	}

	return nil, fmt.Errorf("unexpected Exec SQL: %s", norm)
}

func (c *fakeMetaConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	c.state.mu.Lock()
	defer c.state.mu.Unlock()

	c.state.execCount++
	copiedArgs := append([]driver.NamedValue(nil), args...)
	c.state.stmts = append(c.state.stmts, recordedStmt{
		query: query,
		args:  copiedArgs,
		isQry: true,
	})

	if c.state.failHook != nil {
		if err := c.state.failHook(query, copiedArgs, c.state.execCount); err != nil {
			return nil, err
		}
	}

	norm := strings.TrimSpace(query)
	if strings.HasPrefix(norm, fmt.Sprintf("SELECT job_name FROM %sjobs WHERE belong_to IN (", c.state.schemaPrefix)) {
		if countSQLPlaceholders(norm) != len(args) {
			return nil, fmt.Errorf("placeholder count mismatch in SELECT orphan jobs: %s", norm)
		}
		want := make(map[string]struct{}, len(args))
		for _, arg := range args {
			want[arg.Value.(string)] = struct{}{}
		}
		matched := make([]string, 0)
		for jobName, belong := range c.state.jobs {
			if _, ok := want[belong]; ok {
				matched = append(matched, jobName)
			}
		}
		sort.Strings(matched)
		rows := make([][]driver.Value, len(matched))
		for i, jobName := range matched {
			rows[i] = []driver.Value{jobName}
		}
		return &fakeRows{cols: []string{"job_name"}, data: rows}, nil
	}

	expectedLoadSQL := fmt.Sprintf(
		"SELECT s.host_info, COUNT(j.belong_to) FROM %ssyncers s LEFT JOIN %sjobs j ON j.belong_to = s.host_info GROUP BY s.host_info",
		c.state.schemaPrefix, c.state.schemaPrefix,
	)
	if norm == expectedLoadSQL {
		hosts := make([]string, 0, len(c.state.syncers))
		for host := range c.state.syncers {
			hosts = append(hosts, host)
		}
		sort.Strings(hosts)

		counts := make(map[string]int64, len(hosts))
		for _, belong := range c.state.jobs {
			if _, ok := c.state.syncers[belong]; ok {
				counts[belong]++
			}
		}

		rows := make([][]driver.Value, len(hosts))
		for i, host := range hosts {
			rows[i] = []driver.Value{host, counts[host]}
		}
		return &fakeRows{cols: []string{"host_info", "count"}, data: rows}, nil
	}

	return nil, fmt.Errorf("unexpected Query SQL: %s", norm)
}

type fakeRows struct {
	cols []string
	data [][]driver.Value
	idx  int
}

func (r *fakeRows) Columns() []string { return r.cols }
func (r *fakeRows) Close() error      { return nil }
func (r *fakeRows) Next(dest []driver.Value) error {
	if r.idx >= len(r.data) {
		return io.EOF
	}
	copy(dest, r.data[r.idx])
	r.idx++
	return nil
}

func TestSQLiteJobsBelongToIndexUpgradeIdempotentAndQueryPlan(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "legacy.db")

	// Simulate an existing legacy database created before idx_jobs_belong_to existed.
	rawDB, err := sql.Open("sqlite3", dbPath)
	require.NoError(t, err)
	_, err = rawDB.Exec("CREATE TABLE jobs (job_name TEXT PRIMARY KEY, job_info TEXT, belong_to TEXT)")
	require.NoError(t, err)
	_, err = rawDB.Exec("CREATE TABLE progresses (job_name TEXT PRIMARY KEY, progress TEXT)")
	require.NoError(t, err)
	_, err = rawDB.Exec("CREATE TABLE syncers (host_info TEXT PRIMARY KEY, timestamp INTEGER)")
	require.NoError(t, err)
	_, err = rawDB.Exec("INSERT INTO syncers (host_info, timestamp) VALUES ('s1', 100), ('s2', 200)")
	require.NoError(t, err)
	_, err = rawDB.Exec("INSERT INTO jobs (job_name, job_info, belong_to) VALUES ('j1', '{}', 's1'), ('j2', '{}', 's2')")
	require.NoError(t, err)
	require.NoError(t, rawDB.Close())

	// Reopen twice via NewSQLiteDB to confirm smooth upgrade and idempotency.
	db1, err := NewSQLiteDB(dbPath)
	require.NoError(t, err)
	sqlite1 := db1.(*SQLiteDB)
	t.Cleanup(func() { _ = sqlite1.db.Close() })

	db2, err := NewSQLiteDB(dbPath)
	require.NoError(t, err)
	sqlite2 := db2.(*SQLiteDB)
	t.Cleanup(func() { _ = sqlite2.db.Close() })

	// Legacy rows remain intact.
	belong1, err := db2.GetJobBelong("j1")
	require.NoError(t, err)
	require.Equal(t, "s1", belong1)

	// Verify idx_jobs_belong_to exists on column belong_to.
	idxRows, err := sqlite2.db.Query("PRAGMA index_info('idx_jobs_belong_to')")
	require.NoError(t, err)
	defer idxRows.Close()
	cols := make([]string, 0)
	for idxRows.Next() {
		var seqno, cid int
		var name string
		require.NoError(t, idxRows.Scan(&seqno, &cid, &name))
		cols = append(cols, name)
	}
	require.NoError(t, idxRows.Err())
	require.Equal(t, []string{"belong_to"}, cols)

	// Verify SQLite uses idx_jobs_belong_to for orphan query and LEFT JOIN load query.
	for _, tc := range []struct {
		name  string
		query string
		args  []interface{}
	}{
		{
			name:  "orphan_jobs_in",
			query: "EXPLAIN QUERY PLAN SELECT job_name FROM jobs WHERE belong_to IN (?, ?)",
			args:  []interface{}{"s1", "s2"},
		},
		{
			name:  "load_info_left_join",
			query: "EXPLAIN QUERY PLAN SELECT s.host_info, COUNT(j.belong_to) FROM syncers s LEFT JOIN jobs j ON j.belong_to = s.host_info GROUP BY s.host_info",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			planRows, err := sqlite2.db.Query(tc.query, tc.args...)
			require.NoError(t, err)
			defer planRows.Close()

			var details []string
			for planRows.Next() {
				var id, parent, notused int
				var detail string
				require.NoError(t, planRows.Scan(&id, &parent, &notused, &detail))
				details = append(details, detail)
			}
			require.NoError(t, planRows.Err())
			joined := strings.Join(details, "\n")
			require.Contains(t, joined, "idx_jobs_belong_to", "expected query plan to use idx_jobs_belong_to, got:\n%s", joined)
		})
	}
}

func TestSQLiteRebalanceLoadEquivalenceAndBatching(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "rebalance.db")
	db, err := NewSQLiteDB(dbPath)
	require.NoError(t, err)
	sqliteDB := db.(*SQLiteDB)
	t.Cleanup(func() { _ = sqliteDB.db.Close() })

	// 5 dead syncers owning 1200 orphan jobs (forces multi-batch UPDATE > 500 if assigned heavily).
	deadSyncers := []string{"dead-1", "dead-2", "dead-3", "dead-4", "dead-5"}
	// 6 alive syncers: two zero-load, three moderate-load, one high-load that should receive 0 new jobs.
	aliveInitial := map[string]int{
		"alive-zero-1": 0,
		"alive-zero-2": 0,
		"alive-low":    10,
		"alive-mid":    50,
		"alive-med2":   100,
		"alive-high":   1500,
	}

	tx, err := sqliteDB.db.Begin()
	require.NoError(t, err)
	for _, h := range deadSyncers {
		_, err = tx.Exec("INSERT INTO syncers (host_info, timestamp) VALUES (?, ?)", h, int64(100))
		require.NoError(t, err)
	}
	initialAliveTS := int64(200)
	for h := range aliveInitial {
		_, err = tx.Exec("INSERT INTO syncers (host_info, timestamp) VALUES (?, ?)", h, initialAliveTS)
		require.NoError(t, err)
	}

	const orphanCount = 1200
	expectedJobs := make(map[string]struct{}, orphanCount+1660)
	for i := 0; i < orphanCount; i++ {
		jobName := fmt.Sprintf("orphan-job-%04d", i)
		owner := deadSyncers[i%len(deadSyncers)]
		_, err = tx.Exec("INSERT INTO jobs (job_name, job_info, belong_to) VALUES (?, '{}', ?)", jobName, owner)
		require.NoError(t, err)
		expectedJobs[jobName] = struct{}{}
	}
	for host, count := range aliveInitial {
		for i := 0; i < count; i++ {
			jobName := fmt.Sprintf("alive-%s-job-%04d", host, i)
			_, err = tx.Exec("INSERT INTO jobs (job_name, job_info, belong_to) VALUES (?, '{}', ?)", jobName, host)
			require.NoError(t, err)
			expectedJobs[jobName] = struct{}{}
		}
	}
	require.NoError(t, tx.Commit())

	// Pass duplicated dead syncers to also verify deduplication.
	inputDead := append(append([]string(nil), deadSyncers...), deadSyncers[0], deadSyncers[2])
	require.NoError(t, db.RebalanceLoadFromDeadSyncers(inputDead))

	// Verify dead syncers are removed and alive syncers remain.
	syncerTS := make(map[string]int64)
	sRows, err := sqliteDB.db.Query("SELECT host_info, timestamp FROM syncers")
	require.NoError(t, err)
	for sRows.Next() {
		var h string
		var ts int64
		require.NoError(t, sRows.Scan(&h, &ts))
		syncerTS[h] = ts
	}
	require.NoError(t, sRows.Err())
	require.NoError(t, sRows.Close())
	require.Len(t, syncerTS, len(aliveInitial))
	for _, dead := range deadSyncers {
		require.NotContains(t, syncerTS, dead)
	}

	// Verify every job is uniquely owned by an alive syncer and counts match expected rebalance.
	counts := make(map[string]int, len(aliveInitial))
	seenJobs := make(map[string]struct{}, len(expectedJobs))
	jRows, err := sqliteDB.db.Query("SELECT job_name, belong_to FROM jobs")
	require.NoError(t, err)
	for jRows.Next() {
		var jobName, belong string
		require.NoError(t, jRows.Scan(&jobName, &belong))
		_, alive := aliveInitial[belong]
		require.True(t, alive, "job %s still assigned to non-alive host %s", jobName, belong)
		seenJobs[jobName] = struct{}{}
		counts[belong]++
	}
	require.NoError(t, jRows.Err())
	require.NoError(t, jRows.Close())
	require.Equal(t, expectedJobs, seenJobs)

	// 5 non-high nodes start with 0 + 0 + 10 + 50 + 100 = 160; + 1200 = 1360 => 272 each!
	require.Equal(t, 1500, counts["alive-high"])
	require.Equal(t, initialAliveTS, syncerTS["alive-high"], "high-load syncer receiving 0 jobs should not have timestamp bumped")
	for _, h := range []string{"alive-zero-1", "alive-zero-2", "alive-low", "alive-mid", "alive-med2"} {
		require.Equal(t, 272, counts[h], "unexpected final load for %s", h)
		require.Greater(t, syncerTS[h], initialAliveTS, "syncer %s receiving jobs should have refreshed timestamp", h)
	}
}

func TestSQLiteRebalanceEdgeCasesAndSpecialChars(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "edge.db")
	db, err := NewSQLiteDB(dbPath)
	require.NoError(t, err)
	sqliteDB := db.(*SQLiteDB)
	t.Cleanup(func() { _ = sqliteDB.db.Close() })

	// 1. Empty dead syncers slice is a no-op.
	require.NoError(t, db.RebalanceLoadFromDeadSyncers(nil))
	require.NoError(t, db.RebalanceLoadFromDeadSyncers([]string{}))

	// 2. Dead syncers with 0 orphan jobs are still deleted cleanly.
	require.NoError(t, db.AddSyncer("dead-empty"))
	require.NoError(t, db.AddSyncer("alive-1"))
	require.NoError(t, db.AddJob("existing-job", "{}", "alive-1"))
	require.NoError(t, db.RebalanceLoadFromDeadSyncers([]string{"dead-empty"}))

	var cnt int
	require.NoError(t, sqliteDB.db.QueryRow("SELECT COUNT(*) FROM syncers WHERE host_info = ?", "dead-empty").Scan(&cnt))
	require.Equal(t, 0, cnt)

	// 3. Special characters / single quotes in host_info and job_name.
	deadSpecial := "10.0.0.1:9140'dead;--"
	aliveSpecial := "10.0.0.2:9140'alive"
	jobSpecial := "job'or'1=1;DROP TABLE jobs;--"
	require.NoError(t, db.AddSyncer(deadSpecial))
	require.NoError(t, db.AddSyncer(aliveSpecial))
	require.NoError(t, db.AddJob(jobSpecial, "{}", deadSpecial))

	require.NoError(t, db.RebalanceLoadFromDeadSyncers([]string{deadSpecial}))
	belong, err := db.GetJobBelong(jobSpecial)
	require.NoError(t, err)
	require.Equal(t, aliveSpecial, belong)

	// 4. More than 500 dead syncers to exercise multi-batch getOrphanJobs & deleteDeadSyncers.
	const manyDead = 520
	tx, err := sqliteDB.db.Begin()
	require.NoError(t, err)
	deadList := make([]string, 0, manyDead)
	for i := 0; i < manyDead; i++ {
		h := fmt.Sprintf("many-dead-%04d", i)
		deadList = append(deadList, h)
		_, err = tx.Exec("INSERT INTO syncers (host_info, timestamp) VALUES (?, ?)", h, int64(10))
		require.NoError(t, err)
		if i%10 == 0 {
			_, err = tx.Exec("INSERT INTO jobs (job_name, job_info, belong_to) VALUES (?, '{}', ?)", fmt.Sprintf("many-dead-job-%04d", i), h)
			require.NoError(t, err)
		}
	}
	require.NoError(t, tx.Commit())

	require.NoError(t, db.RebalanceLoadFromDeadSyncers(deadList))
	require.NoError(t, sqliteDB.db.QueryRow("SELECT COUNT(*) FROM syncers WHERE host_info LIKE 'many-dead-%'").Scan(&cnt))
	require.Equal(t, 0, cnt)
	require.NoError(t, sqliteDB.db.QueryRow("SELECT COUNT(*) FROM jobs WHERE belong_to LIKE 'many-dead-%'").Scan(&cnt))
	require.Equal(t, 0, cnt)
}

func TestSQLiteRebalanceConcurrentRecovery(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "concurrent.db")
	dsn := fmt.Sprintf("file:%s?_busy_timeout=5000&_journal_mode=WAL", dbPath)
	db, err := NewSQLiteDB(dsn)
	require.NoError(t, err)
	sqliteDB := db.(*SQLiteDB)
	t.Cleanup(func() { _ = sqliteDB.db.Close() })

	dead := []string{"dead-a", "dead-b"}
	alive := []string{"alive-a", "alive-b", "alive-c"}
	for _, h := range append(append([]string(nil), dead...), alive...) {
		require.NoError(t, db.AddSyncer(h))
	}
	const totalJobs = 60
	for i := 0; i < totalJobs; i++ {
		require.NoError(t, db.AddJob(fmt.Sprintf("conc-job-%03d", i), "{}", dead[i%len(dead)]))
	}

	var wg sync.WaitGroup
	errs := make(chan error, 4)
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- db.RebalanceLoadFromDeadSyncers(dead)
		}()
	}
	wg.Wait()
	close(errs)

	successes := 0
	for err := range errs {
		if err == nil {
			successes++
		}
	}
	require.GreaterOrEqual(t, successes, 1, "at least one concurrent rebalance must succeed")

	// Regardless of lock contention on concurrent callers, final DB state must be completely consistent.
	var deadRemain int
	require.NoError(t, sqliteDB.db.QueryRow("SELECT COUNT(*) FROM syncers WHERE host_info IN (?, ?)", dead[0], dead[1]).Scan(&deadRemain))
	require.Equal(t, 0, deadRemain)

	aliveSet := map[string]bool{"alive-a": true, "alive-b": true, "alive-c": true}
	counts := make(map[string]int)
	rows, err := sqliteDB.db.Query("SELECT job_name, belong_to FROM jobs")
	require.NoError(t, err)
	defer rows.Close()
	total := 0
	for rows.Next() {
		var j, b string
		require.NoError(t, rows.Scan(&j, &b))
		require.True(t, aliveSet[b], "job %s unexpectedly belongs to %s", j, b)
		counts[b]++
		total++
	}
	require.NoError(t, rows.Err())
	require.Equal(t, totalJobs, total)
	for _, h := range alive {
		require.Equal(t, totalJobs/len(alive), counts[h])
	}
}

func TestAllBackendsRebalanceStatementCountBatchingAndParameterization(t *testing.T) {
	type backendCase struct {
		name         string
		schemaPrefix string
		wantDollar   bool
		makeDB       func(raw *sql.DB) DB
	}

	backends := []backendCase{
		{
			name:         "sqlite",
			schemaPrefix: "",
			wantDollar:   false,
			makeDB:       func(raw *sql.DB) DB { return &SQLiteDB{db: raw} },
		},
		{
			name:         "mysql",
			schemaPrefix: "",
			wantDollar:   false,
			makeDB:       func(raw *sql.DB) DB { return &MysqlDB{db: raw, dbName: "ccr"} },
		},
		{
			name:         "postgresql",
			schemaPrefix: "ccr.",
			wantDollar:   true,
			makeDB:       func(raw *sql.DB) DB { return &PostgresqlDB{db: raw, dbName: "ccr"} },
		},
	}

	for _, bc := range backends {
		t.Run(bc.name+"/reduced_round_trips_and_zero_load", func(t *testing.T) {
			state := newFakeMetaState(bc.schemaPrefix)
			// D=10 dead syncers, L=12 alive syncers (including 0-load and high-load), K=600 orphan jobs.
			dead := make([]string, 10)
			for i := range dead {
				dead[i] = fmt.Sprintf("dead-%02d", i)
				state.syncers[dead[i]] = 100
			}
			// 10 moderate/zero alive syncers + 2 high-load alive syncers (1000 each).
			for i := 0; i < 10; i++ {
				h := fmt.Sprintf("alive-%02d", i)
				state.syncers[h] = 200
				// First 3 alive nodes have 0 load.
				if i >= 3 {
					for j := 0; j < i*5; j++ {
						state.jobs[fmt.Sprintf("exist-%s-%03d", h, j)] = h
					}
				}
			}
			for i := 0; i < 2; i++ {
				h := fmt.Sprintf("alive-high-%02d", i)
				state.syncers[h] = 200
				for j := 0; j < 1000; j++ {
					state.jobs[fmt.Sprintf("high-%s-%04d", h, j)] = h
				}
			}
			for i := 0; i < 600; i++ {
				state.jobs[fmt.Sprintf("orphan-%04d", i)] = dead[i%len(dead)]
			}

			raw := openFakeMetaDB(t, state)
			db := bc.makeDB(raw)
			require.NoError(t, db.RebalanceLoadFromDeadSyncers(dead))

			// Legacy implementation required 2*D + (1+L) + K + M = 20 + 13 + 600 + 10 = 643 statements.
			// Optimized implementation requires:
			//   1 (getOrphanJobs) + 1 (deleteDeadSyncers) + 1 (getLoadInfo)
			//   + 10 (1 batched UPDATE per target alive syncer) + 1 (batch UPDATE syncers timestamp) = 14 statements.
			require.Equal(t, 1, state.txBegins)
			require.Equal(t, 1, state.txCommits)
			require.Equal(t, 0, state.txRollbacks)
			require.Equal(t, 14, len(state.stmts), "expected 14 batched SQL statements, got %d", len(state.stmts))

			// Verify placeholder dialect and exact batching.
			var selectOrphan, deleteDead, selectLoad, updateJobs, updateSyncers int
			for _, st := range state.stmts {
				if bc.wantDollar {
					require.NotContains(t, st.query, "?", "PG query must not use ? placeholders: %s", st.query)
				} else {
					require.NotContains(t, st.query, "$1", "MySQL/SQLite query must not use $N placeholders: %s", st.query)
				}
				switch {
				case strings.HasPrefix(st.query, fmt.Sprintf("SELECT job_name FROM %sjobs WHERE belong_to IN (", bc.schemaPrefix)):
					selectOrphan++
					require.Len(t, st.args, 10)
				case strings.HasPrefix(st.query, fmt.Sprintf("DELETE FROM %ssyncers WHERE host_info IN (", bc.schemaPrefix)):
					deleteDead++
					require.Len(t, st.args, 10)
				case strings.Contains(st.query, "LEFT JOIN"):
					selectLoad++
					require.Empty(t, st.args)
				case strings.HasPrefix(st.query, fmt.Sprintf("UPDATE %sjobs SET belong_to =", bc.schemaPrefix)):
					updateJobs++
				case strings.HasPrefix(st.query, fmt.Sprintf("UPDATE %ssyncers SET timestamp =", bc.schemaPrefix)):
					updateSyncers++
					require.Len(t, st.args, 11) // 1 timestamp + 10 updated hosts
				default:
					t.Fatalf("unexpected statement: %s", st.query)
				}
			}
			require.Equal(t, 1, selectOrphan)
			require.Equal(t, 1, deleteDead)
			require.Equal(t, 1, selectLoad)
			require.Equal(t, 10, updateJobs)
			require.Equal(t, 1, updateSyncers)

			// Verify dead syncers deleted and all jobs balanced across the 10 non-high alive syncers.
			for _, d := range dead {
				require.NotContains(t, state.syncers, d)
			}
			loadByHost := make(map[string]int)
			for _, belong := range state.jobs {
				_, ok := state.syncers[belong]
				require.True(t, ok, "job belongs to non-existent syncer %s", belong)
				loadByHost[belong]++
			}
			require.Equal(t, 1000, loadByHost["alive-high-00"])
			require.Equal(t, 1000, loadByHost["alive-high-01"])
			require.Equal(t, int64(200), state.syncers["alive-high-00"])
			require.Equal(t, int64(200), state.syncers["alive-high-01"])

			minLoad, maxLoad := int(1e9), 0
			for i := 0; i < 10; i++ {
				h := fmt.Sprintf("alive-%02d", i)
				c := loadByHost[h]
				if c < minLoad {
					minLoad = c
				}
				if c > maxLoad {
					maxLoad = c
				}
				require.Greater(t, state.syncers[h], int64(200))
			}
			require.LessOrEqual(t, maxLoad-minLoad, 1, "load across target syncers must be balanced: min=%d max=%d", minLoad, maxLoad)
		})

		t.Run(bc.name+"/batch_size_500_limit_enforced", func(t *testing.T) {
			state := newFakeMetaState(bc.schemaPrefix)
			// 505 dead syncers => 2 SELECT orphan batches + 2 DELETE syncers batches.
			// 1050 orphan jobs assigned to 2 alive syncers => 525 jobs each => 2 UPDATE jobs batches per alive syncer (4 total).
			dead := make([]string, 505)
			for i := range dead {
				dead[i] = fmt.Sprintf("dead-%04d", i)
				state.syncers[dead[i]] = 100
			}
			state.syncers["alive-a"] = 200
			state.syncers["alive-b"] = 200
			for i := 0; i < 1050; i++ {
				state.jobs[fmt.Sprintf("job-%04d", i)] = dead[i%len(dead)]
			}

			raw := openFakeMetaDB(t, state)
			db := bc.makeDB(raw)
			require.NoError(t, db.RebalanceLoadFromDeadSyncers(dead))

			// 2 (orphan) + 2 (delete) + 1 (load) + 4 (dispatch: 2x2) + 1 (timestamp) = 10 statements.
			require.Equal(t, 10, len(state.stmts))
			for _, st := range state.stmts {
				require.LessOrEqual(t, len(st.args), rebalanceSQLBatchSize+1, "statement exceeded batch parameter limit: %s", st.query)
			}

			counts := make(map[string]int)
			for _, belong := range state.jobs {
				counts[belong]++
			}
			require.Equal(t, 525, counts["alive-a"])
			require.Equal(t, 525, counts["alive-b"])
		})

		t.Run(bc.name+"/parameterized_special_chars_no_sql_interpolation", func(t *testing.T) {
			state := newFakeMetaState(bc.schemaPrefix)
			deadHost := "dead'syncer;DROP TABLE jobs;--"
			aliveHost := "alive'syncer;--"
			job1 := "job'one'or'1'='1"
			job2 := "job'two;DELETE FROM syncers;--"

			state.syncers[deadHost] = 100
			state.syncers[aliveHost] = 200
			state.jobs[job1] = deadHost
			state.jobs[job2] = deadHost

			raw := openFakeMetaDB(t, state)
			db := bc.makeDB(raw)
			require.NoError(t, db.RebalanceLoadFromDeadSyncers([]string{deadHost}))

			for _, st := range state.stmts {
				require.NotContains(t, st.query, deadHost, "SQL must not interpolate deadHost")
				require.NotContains(t, st.query, aliveHost, "SQL must not interpolate aliveHost")
				require.NotContains(t, st.query, job1, "SQL must not interpolate job1")
				require.NotContains(t, st.query, job2, "SQL must not interpolate job2")
			}

			require.NotContains(t, state.syncers, deadHost)
			require.Equal(t, aliveHost, state.jobs[job1])
			require.Equal(t, aliveHost, state.jobs[job2])
		})

		t.Run(bc.name+"/midway_failure_rolls_back_atomically", func(t *testing.T) {
			state := newFakeMetaState(bc.schemaPrefix)
			state.syncers["dead-1"] = 100
			state.syncers["alive-1"] = 200
			state.syncers["alive-2"] = 200
			for i := 0; i < 600; i++ {
				state.jobs[fmt.Sprintf("job-%04d", i)] = "dead-1"
			}
			origJobs := cloneStringMap(state.jobs)
			origSyncers := cloneInt64Map(state.syncers)

			// Inject error on the 2nd UPDATE jobs statement (midway through dispatch).
			updateJobHits := 0
			state.failHook = func(query string, args []driver.NamedValue, execCount int) error {
				if strings.HasPrefix(query, fmt.Sprintf("UPDATE %sjobs SET belong_to =", bc.schemaPrefix)) {
					updateJobHits++
					if updateJobHits == 2 {
						return errors.New("injected midway failure")
					}
				}
				return nil
			}

			raw := openFakeMetaDB(t, state)
			db := bc.makeDB(raw)
			err := db.RebalanceLoadFromDeadSyncers([]string{"dead-1"})
			require.Error(t, err)
			require.Contains(t, err.Error(), "injected midway failure")

			require.Equal(t, 1, state.txBegins)
			require.Equal(t, 0, state.txCommits)
			require.Equal(t, 1, state.txRollbacks)
			require.Equal(t, origJobs, state.jobs, "jobs must be rolled back completely")
			require.Equal(t, origSyncers, state.syncers, "syncers must be rolled back completely")
		})
	}
}

func TestMySQLJobsBelongToIndexIdempotentAndErrorClassification(t *testing.T) {
	t.Run("isMySQLDupKeyNameErr_classification", func(t *testing.T) {
		dupErr := &mysql.MySQLError{Number: 1061, Message: "Duplicate key name 'idx_jobs_belong_to'"}
		require.True(t, isMySQLDupKeyNameErr(dupErr))
		require.True(t, isMySQLDupKeyNameErr(fmt.Errorf("wrapped: %w", dupErr)))

		// Permission denied (1142), syntax error (1064), and generic errors must NEVER be ignored.
		permErr := &mysql.MySQLError{Number: 1142, Message: "INDEX command denied to user"}
		syntaxErr := &mysql.MySQLError{Number: 1064, Message: "You have an error in your SQL syntax"}
		require.False(t, isMySQLDupKeyNameErr(permErr))
		require.False(t, isMySQLDupKeyNameErr(syntaxErr))
		require.False(t, isMySQLDupKeyNameErr(errors.New("connection refused")))
		require.False(t, isMySQLDupKeyNameErr(nil))
	})

	t.Run("initMysqlSchema_creates_index_and_ignores_1061_only", func(t *testing.T) {
		state := newFakeMetaState("")
		raw := openFakeMetaDB(t, state)

		// First initialization succeeds and issues CREATE INDEX.
		require.NoError(t, initMysqlSchema(raw))
		foundIndexDDL := false
		for _, st := range state.stmts {
			if st.query == "CREATE INDEX idx_jobs_belong_to ON jobs (`belong_to`)" {
				foundIndexDDL = true
			}
		}
		require.True(t, foundIndexDDL, "expected MySQL schema init to create idx_jobs_belong_to")

		// Legacy upgrade / repeated startup returning MySQL 1061 must succeed idempotently.
		state.failHook = func(query string, args []driver.NamedValue, execCount int) error {
			if strings.HasPrefix(query, "CREATE INDEX idx_jobs_belong_to") {
				return &mysql.MySQLError{Number: 1061, Message: "Duplicate key name 'idx_jobs_belong_to'"}
			}
			return nil
		}
		require.NoError(t, initMysqlSchema(raw))

		// Permission error (1142) must propagate and fail startup.
		state.failHook = func(query string, args []driver.NamedValue, execCount int) error {
			if strings.HasPrefix(query, "CREATE INDEX idx_jobs_belong_to") {
				return &mysql.MySQLError{Number: 1142, Message: "INDEX command denied"}
			}
			return nil
		}
		err := initMysqlSchema(raw)
		require.Error(t, err)
		require.Contains(t, err.Error(), "mysql: create index idx_jobs_belong_to failed")

		// Syntax error (1064) must propagate and fail startup.
		state.failHook = func(query string, args []driver.NamedValue, execCount int) error {
			if strings.HasPrefix(query, "CREATE INDEX idx_jobs_belong_to") {
				return &mysql.MySQLError{Number: 1064, Message: "syntax error"}
			}
			return nil
		}
		err = initMysqlSchema(raw)
		require.Error(t, err)
		require.Contains(t, err.Error(), "mysql: create index idx_jobs_belong_to failed")
	})

	t.Run("initPostgresqlSchema_creates_idempotent_index", func(t *testing.T) {
		state := newFakeMetaState("ccr.")
		raw := openFakeMetaDB(t, state)
		require.NoError(t, initPostgresqlSchema(raw, "ccr"))

		found := false
		for _, st := range state.stmts {
			if st.query == "CREATE INDEX IF NOT EXISTS idx_jobs_belong_to ON ccr.jobs (belong_to)" {
				found = true
			}
		}
		require.True(t, found, "expected PostgreSQL schema init to create idempotent idx_jobs_belong_to")

		// Propagate real DDL error.
		state.failHook = func(query string, args []driver.NamedValue, execCount int) error {
			if strings.HasPrefix(query, "CREATE INDEX IF NOT EXISTS idx_jobs_belong_to") {
				return errors.New("permission denied for table jobs")
			}
			return nil
		}
		err := initPostgresqlSchema(raw, "ccr")
		require.Error(t, err)
		require.Contains(t, err.Error(), "postgresql: create index idx_jobs_belong_to failed")
	})
}

func TestRebalanceBatchHelpers(t *testing.T) {
	require.Equal(t, []string{"a", "b", "c"}, dedupStrings([]string{"a", "b", "a", "c", "b"}))
	require.Equal(t, "?, ?, ?", buildQuestionPlaceholders(3))
	require.Equal(t, "$2, $3, $4", buildDollarPlaceholders(2, 3))
	require.Equal(t, "", buildQuestionPlaceholders(0))
	require.Equal(t, "", buildDollarPlaceholders(1, 0))

	// Sanity check timestamp freshness helper does not block or panic on empty slice.
	state := newFakeMetaState("")
	raw := openFakeMetaDB(t, state)
	tx, err := raw.Begin()
	require.NoError(t, err)
	s := &SQLiteDB{db: raw}
	require.NoError(t, s.updateSyncersTimestamp(tx, nil, time.Now().UnixNano()))
	require.NoError(t, tx.Commit())
	require.Empty(t, state.stmts)
}
