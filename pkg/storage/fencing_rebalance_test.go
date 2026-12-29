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
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	mysql "github.com/go-sql-driver/mysql"
	pq "github.com/lib/pq"
	sqlite3 "github.com/mattn/go-sqlite3"
	"github.com/stretchr/testify/require"
)

func openTestSQLiteFencingDB(t *testing.T) (FencingDB, string) {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "fencing_meta.db")
	db, err := NewSQLiteDB(dbPath)
	require.NoError(t, err)
	fdb, ok := db.(FencingDB)
	require.True(t, ok, "SQLiteDB must implement FencingDB")
	return fdb, dbPath
}

func TestSQLiteSchemaMigrationFromLegacyTables(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "legacy_meta.db")

	// Seed a legacy pre-fencing schema without owner_epoch or instance_id.
	rawDB, err := sql.Open("sqlite3", dbPath)
	require.NoError(t, err)
	_, err = rawDB.Exec("CREATE TABLE jobs (job_name TEXT PRIMARY KEY, job_info TEXT, belong_to TEXT)")
	require.NoError(t, err)
	_, err = rawDB.Exec("CREATE TABLE progresses (job_name TEXT PRIMARY KEY, progress TEXT)")
	require.NoError(t, err)
	_, err = rawDB.Exec("CREATE TABLE syncers (host_info TEXT PRIMARY KEY, timestamp INTEGER)")
	require.NoError(t, err)

	_, err = rawDB.Exec("INSERT INTO syncers (host_info, timestamp) VALUES (?, ?)", "10.0.0.1:9190", time.Now().UnixNano())
	require.NoError(t, err)
	_, err = rawDB.Exec("INSERT INTO jobs (job_name, job_info, belong_to) VALUES (?, ?, ?)", "legacy_job", `{"name":"legacy_job"}`, "10.0.0.1:9190")
	require.NoError(t, err)
	_, err = rawDB.Exec("INSERT INTO progresses (job_name, progress) VALUES (?, ?)", "legacy_job", `{"commit_seq":42}`)
	require.NoError(t, err)
	require.NoError(t, rawDB.Close())

	// First initialization automatically migrates legacy tables.
	db1, err := NewSQLiteDB(dbPath)
	require.NoError(t, err)
	fdb1 := db1.(FencingDB)

	own, err := fdb1.GetJobOwnership("legacy_job")
	require.NoError(t, err)
	require.Equal(t, JobOwnership{BelongTo: "10.0.0.1:9190", OwnerEpoch: 1}, own)

	_, jobsMap, err := fdb1.GetStampAndJobsWithInstance("10.0.0.1:9190", "")
	require.NoError(t, err)
	require.Equal(t, map[string]int64{"legacy_job": 1}, jobsMap)

	allData, err := db1.GetAllData()
	require.NoError(t, err)
	require.Len(t, allData["jobs"], 1)
	require.Len(t, allData["syncers"], 1)

	// Verify ccr-platform style explicit-column queries remain 100% compatible.
	rawCheck, err := sql.Open("sqlite3", dbPath)
	require.NoError(t, err)
	defer rawCheck.Close()
	var jName, jInfo, jBelong, jProg string
	require.NoError(t, rawCheck.QueryRow("SELECT job_name, job_info, belong_to FROM jobs WHERE job_name = ?", "legacy_job").Scan(&jName, &jInfo, &jBelong))
	require.Equal(t, "legacy_job", jName)
	require.Equal(t, `{"name":"legacy_job"}`, jInfo)
	require.Equal(t, "10.0.0.1:9190", jBelong)
	require.NoError(t, rawCheck.QueryRow("SELECT progress FROM progresses WHERE job_name = ?", "legacy_job").Scan(&jProg))
	require.Equal(t, `{"commit_seq":42}`, jProg)

	// Repeated initialization must be idempotent and ignore only duplicate column errors.
	db2, err := NewSQLiteDB(dbPath)
	require.NoError(t, err)
	own2, err := db2.(FencingDB).GetJobOwnership("legacy_job")
	require.NoError(t, err)
	require.Equal(t, own, own2)
}

type migrationStubDriver struct {
	errFn func(query string) error
}

func (d *migrationStubDriver) Open(string) (driver.Conn, error) {
	return &migrationStubConn{errFn: d.errFn}, nil
}

type migrationStubConn struct {
	errFn func(query string) error
}

func (c *migrationStubConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("unused") }
func (c *migrationStubConn) Close() error                        { return nil }
func (c *migrationStubConn) Begin() (driver.Tx, error)           { return nil, errors.New("unused") }

func (c *migrationStubConn) ExecContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Result, error) {
	if c.errFn != nil {
		if err := c.errFn(query); err != nil {
			return nil, err
		}
	}
	return driver.RowsAffected(0), nil
}

func TestMigrationDuplicateColumnErrorClassification(t *testing.T) {
	// Real SQLite error classification via in-memory SQLite database.
	memDB, err := sql.Open("sqlite3", ":memory:")
	require.NoError(t, err)
	defer memDB.Close()
	_, err = memDB.Exec("CREATE TABLE jobs (job_name TEXT PRIMARY KEY, owner_epoch INTEGER NOT NULL DEFAULT 1)")
	require.NoError(t, err)

	_, dupErr := memDB.Exec("ALTER TABLE jobs ADD COLUMN owner_epoch INTEGER NOT NULL DEFAULT 1")
	require.Error(t, dupErr)
	require.True(t, isSQLiteDuplicateColumnErr(dupErr), "real SQLite duplicate column error must be recognized")

	_, syntaxErr := memDB.Exec("ALTER TABLE jobs ??? INVALID")
	require.Error(t, syntaxErr)
	require.False(t, isSQLiteDuplicateColumnErr(syntaxErr), "SQLite syntax error must not be treated as duplicate column")

	_, missingTableErr := memDB.Exec("ALTER TABLE no_such_table ADD COLUMN owner_epoch INTEGER")
	require.Error(t, missingTableErr)
	require.False(t, isSQLiteDuplicateColumnErr(missingTableErr), "SQLite missing table error must not be treated as duplicate column")

	require.False(t, isSQLiteDuplicateColumnErr(sqlite3.Error{Code: sqlite3.ErrPerm}))
	require.False(t, isSQLiteDuplicateColumnErr(sqlite3.Error{Code: sqlite3.ErrBusy}))
	require.False(t, isSQLiteDuplicateColumnErr(sqlite3.Error{Code: sqlite3.ErrReadonly}))

	// Verify SQLiteDB.migrateSchema returns non-duplicate errors (e.g. missing syncers table).
	sdbMissing := &SQLiteDB{db: memDB}
	require.Error(t, sdbMissing.migrateSchema(), "SQLite migrateSchema must not swallow non-duplicate DDL errors")

	// MySQL error classification
	require.True(t, isMySQLDuplicateColumnErr(&mysql.MySQLError{Number: 1060, Message: "Duplicate column name 'owner_epoch'"}))
	require.False(t, isMySQLDuplicateColumnErr(&mysql.MySQLError{Number: 1142, Message: "ALTER command denied"}))
	require.False(t, isMySQLDuplicateColumnErr(&mysql.MySQLError{Number: 1064, Message: "syntax error"}))

	// PostgreSQL error classification
	require.True(t, isPGDuplicateColumnErr(&pq.Error{Code: "42701", Message: "column \"owner_epoch\" of relation \"jobs\" already exists"}))
	require.False(t, isPGDuplicateColumnErr(&pq.Error{Code: "42501", Message: "permission denied for table jobs"}))
	require.False(t, isPGDuplicateColumnErr(&pq.Error{Code: "42601", Message: "syntax error"}))

	// Exercise MysqlDB.migrateSchema and PostgresqlDB.migrateSchema with stub driver.
	var nextErr error
	driverName := fmt.Sprintf("fencing_migrate_stub_%d", time.Now().UnixNano())
	sql.Register(driverName, &migrationStubDriver{errFn: func(string) error { return nextErr }})
	stubSQLDB, err := sql.Open(driverName, "")
	require.NoError(t, err)
	defer stubSQLDB.Close()

	mdb := &MysqlDB{db: stubSQLDB, dbName: "ccr"}
	nextErr = &mysql.MySQLError{Number: 1060, Message: "Duplicate column name"}
	require.NoError(t, mdb.migrateSchema(), "MySQL 1060 duplicate column must be ignored")

	nextErr = &mysql.MySQLError{Number: 1142, Message: "ALTER command denied"}
	require.Error(t, mdb.migrateSchema(), "MySQL 1142 permission error must NOT be swallowed")

	pgdb := &PostgresqlDB{db: stubSQLDB, dbName: "ccr"}
	nextErr = &pq.Error{Code: "42701", Message: "duplicate column"}
	require.NoError(t, pgdb.migrateSchema(), "PG 42701 duplicate column must be ignored")

	nextErr = &pq.Error{Code: "42501", Message: "permission denied"}
	require.Error(t, pgdb.migrateSchema(), "PG 42501 permission error must NOT be swallowed")
}

func TestSQLiteFencingUpdateProgressAndJobWithOwner(t *testing.T) {
	db, _ := openTestSQLiteFencingDB(t)

	require.NoError(t, db.AddSyncerWithInstance("A", "inst-A"))
	require.NoError(t, db.AddJob("j1", `{"state":"running"}`, "A"))

	own, err := db.GetJobOwnership("j1")
	require.NoError(t, err)
	require.Equal(t, JobOwnership{BelongTo: "A", OwnerEpoch: 1}, own)

	// Valid owner writes succeed.
	require.NoError(t, db.UpdateProgressWithOwner("j1", `{"commit_seq":100}`, "A", 1))
	require.NoError(t, db.UpdateJobWithOwner("j1", `{"state":"running","v":1}`, "A", 1))

	// Wrong host or wrong epoch are rejected.
	require.ErrorIs(t, db.UpdateProgressWithOwner("j1", `{"commit_seq":999}`, "B", 1), ErrOwnershipLost)
	require.ErrorIs(t, db.UpdateProgressWithOwner("j1", `{"commit_seq":999}`, "A", 2), ErrOwnershipLost)
	require.ErrorIs(t, db.UpdateJobWithOwner("j1", `{"state":"paused"}`, "B", 1), ErrOwnershipLost)
	require.ErrorIs(t, db.UpdateJobWithOwner("j1", `{"state":"paused"}`, "A", 2), ErrOwnershipLost)

	prog, err := db.GetProgress("j1")
	require.NoError(t, err)
	require.Equal(t, `{"commit_seq":100}`, prog)

	// B takes over j1 via rebalance -> owner becomes ("B", 2).
	require.NoError(t, db.AddSyncerWithInstance("B", "inst-B"))
	require.NoError(t, db.RebalanceLoadFromDeadSyncers([]string{"A"}))

	own, err = db.GetJobOwnership("j1")
	require.NoError(t, err)
	require.Equal(t, JobOwnership{BelongTo: "B", OwnerEpoch: 2}, own)

	// B advances progress to 102.
	require.NoError(t, db.UpdateProgressWithOwner("j1", `{"commit_seq":102}`, "B", 2))

	// Stale A with ("A", 1) is fenced for both lower (101) and higher (103) progress and UpdateJob.
	require.ErrorIs(t, db.UpdateProgressWithOwner("j1", `{"commit_seq":101}`, "A", 1), ErrOwnershipLost)
	require.ErrorIs(t, db.UpdateProgressWithOwner("j1", `{"commit_seq":103}`, "A", 1), ErrOwnershipLost)
	require.ErrorIs(t, db.UpdateJobWithOwner("j1", `{"state":"stale"}`, "A", 1), ErrOwnershipLost)

	prog, err = db.GetProgress("j1")
	require.NoError(t, err)
	require.Equal(t, `{"commit_seq":102}`, prog)

	// Deleting and recreating the same-name job on C fences stale B ("B", 2).
	require.NoError(t, db.RemoveJob("j1"))
	require.NoError(t, db.AddSyncerWithInstance("C", "inst-C"))
	require.NoError(t, db.AddJob("j1", `{"state":"fresh"}`, "C"))
	require.NoError(t, db.UpdateProgressWithOwner("j1", `{"commit_seq":0}`, "C", 1))

	require.ErrorIs(t, db.UpdateProgressWithOwner("j1", `{"commit_seq":105}`, "B", 2), ErrOwnershipLost)
	prog, err = db.GetProgress("j1")
	require.NoError(t, err)
	require.Equal(t, `{"commit_seq":0}`, prog)
}

func TestSQLiteSameAddressRestartBumpsEpochAndRejectsOldInstance(t *testing.T) {
	db, _ := openTestSQLiteFencingDB(t)

	require.NoError(t, db.AddSyncerWithInstance("A:9190", "inst-1"))
	require.NoError(t, db.AddJob("j1", `{"name":"j1"}`, "A:9190"))
	require.NoError(t, db.UpdateProgressWithOwner("j1", `{"commit_seq":10}`, "A:9190", 1))

	stamp1, jobs1, err := db.GetStampAndJobsWithInstance("A:9190", "inst-1")
	require.NoError(t, err)
	require.Equal(t, map[string]int64{"j1": 1}, jobs1)

	stamp1, err = db.RefreshSyncerWithInstance("A:9190", "inst-1", stamp1)
	require.NoError(t, err)
	require.NotEqual(t, InvalidCheckTimestamp, stamp1)

	// New process starts on the SAME host_info with inst-2.
	require.NoError(t, db.AddSyncerWithInstance("A:9190", "inst-2"))

	// owner_epoch must have been incremented to 2 immediately.
	own, err := db.GetJobOwnership("j1")
	require.NoError(t, err)
	require.Equal(t, JobOwnership{BelongTo: "A:9190", OwnerEpoch: 2}, own)

	// Old process inst-1 is fenced from writing progress, refreshing heartbeat, and reading jobs.
	require.ErrorIs(t, db.UpdateProgressWithOwner("j1", `{"commit_seq":11}`, "A:9190", 1), ErrOwnershipLost)

	refreshedOld, err := db.RefreshSyncerWithInstance("A:9190", "inst-1", stamp1)
	require.NoError(t, err)
	require.Equal(t, InvalidCheckTimestamp, refreshedOld)

	_, _, err = db.GetStampAndJobsWithInstance("A:9190", "inst-1")
	require.ErrorIs(t, err, ErrSyncerReplaced)

	// New process inst-2 succeeds and sees epoch 2.
	stamp2, jobs2, err := db.GetStampAndJobsWithInstance("A:9190", "inst-2")
	require.NoError(t, err)
	require.Greater(t, stamp2, stamp1)
	require.Equal(t, map[string]int64{"j1": 2}, jobs2)
	require.NoError(t, db.UpdateProgressWithOwner("j1", `{"commit_seq":12}`, "A:9190", 2))
}

func TestSQLiteRebalanceBeforeReverifiesExpirationAndCleansZeroOrphan(t *testing.T) {
	t.Run("recovered_syncer_not_evicted", func(t *testing.T) {
		db, _ := openTestSQLiteFencingDB(t)
		require.NoError(t, db.AddSyncerWithInstance("A", "inst-A"))
		require.NoError(t, db.AddJob("job1", "{}", "A"))

		stampA0, _, err := db.GetStampAndJobsWithInstance("A", "inst-A")
		require.NoError(t, err)
		require.NoError(t, db.AddSyncerWithInstance("B", "inst-B"))

		expiredTime := stampA0 + 1
		dead, err := db.GetDeadSyncers(expiredTime)
		require.NoError(t, err)
		require.Equal(t, []string{"A"}, dead)

		// A recovers its heartbeat BEFORE B commits rebalance.
		stampA1, err := db.RefreshSyncerWithInstance("A", "inst-A", stampA0)
		require.NoError(t, err)
		require.Greater(t, stampA1, stampA0)

		// B rebalances with expiredTime -> must re-check timestamp < expiredTime inside txn and skip A.
		require.NoError(t, db.RebalanceLoadFromDeadSyncersBefore(dead, expiredTime))

		own, err := db.GetJobOwnership("job1")
		require.NoError(t, err)
		require.Equal(t, JobOwnership{BelongTo: "A", OwnerEpoch: 1}, own, "recovered syncer A must keep job1 with unchanged epoch")

		nextStamp, err := db.RefreshSyncerWithInstance("A", "inst-A", stampA1)
		require.NoError(t, err)
		require.Greater(t, nextStamp, stampA1, "recovered syncer A must remain in syncers table")
	})

	t.Run("expired_syncer_rebalanced_with_epoch_increment", func(t *testing.T) {
		db, _ := openTestSQLiteFencingDB(t)
		require.NoError(t, db.AddSyncerWithInstance("A", "inst-A"))
		require.NoError(t, db.AddJob("job1", "{}", "A"))

		stampA0, _, err := db.GetStampAndJobsWithInstance("A", "inst-A")
		require.NoError(t, err)
		require.NoError(t, db.AddSyncerWithInstance("B", "inst-B"))

		expiredTime := stampA0 + 1
		require.NoError(t, db.RebalanceLoadFromDeadSyncersBefore([]string{"A"}, expiredTime))

		own, err := db.GetJobOwnership("job1")
		require.NoError(t, err)
		require.Equal(t, JobOwnership{BelongTo: "B", OwnerEpoch: 2}, own)

		_, _, err = db.GetStampAndJobsWithInstance("A", "inst-A")
		require.ErrorIs(t, err, ErrSyncerNotFound)
	})

	t.Run("zero_orphan_dead_syncer_cleaned_up_with_equal_live_loads", func(t *testing.T) {
		db, _ := openTestSQLiteFencingDB(t)
		require.NoError(t, db.AddSyncerWithInstance("deadA", "inst-dead"))
		stampDead, _, err := db.GetStampAndJobsWithInstance("deadA", "inst-dead")
		require.NoError(t, err)

		require.NoError(t, db.AddSyncerWithInstance("liveB", "inst-B"))
		require.NoError(t, db.AddSyncerWithInstance("liveC", "inst-C"))
		require.NoError(t, db.AddJob("b_j1", "{}", "liveB"))
		require.NoError(t, db.AddJob("c_j1", "{}", "liveC"))

		require.NoError(t, db.RebalanceLoadFromDeadSyncersBefore([]string{"deadA"}, stampDead+1))

		_, _, err = db.GetStampAndJobsWithInstance("deadA", "inst-dead")
		require.ErrorIs(t, err, ErrSyncerNotFound, "0-orphan dead syncer must be deleted from syncers table")
	})
}

func TestFilterHighLoadSyncerAndRebalanceLoadNoNegativeAddedLoad(t *testing.T) {
	cases := []struct {
		name           string
		additionalLoad int
		loads          []int
		wantErr        bool
	}{
		{name: "high_load_skew_2_5_10_plus_1", additionalLoad: 1, loads: []int{2, 5, 10}},
		{name: "zero_orphan_equal_loads", additionalLoad: 0, loads: []int{1, 1}},
		{name: "exact_boundary_2_3_plus_1", additionalLoad: 1, loads: []int{2, 3}},
		{name: "remainder_distribution_2_3_3_plus_2", additionalLoad: 2, loads: []int{2, 3, 3}},
		{name: "extreme_outlier_0_0_100_plus_5", additionalLoad: 5, loads: []int{0, 0, 100}},
		{name: "all_equal_5_5_5_plus_4", additionalLoad: 4, loads: []int{5, 5, 5}},
		{name: "multiple_outliers_1_2_100_200_plus_3", additionalLoad: 3, loads: []int{1, 2, 100, 200}},
		{name: "no_live_syncers_with_orphans", additionalLoad: 2, loads: []int{}, wantErr: true},
		{name: "no_live_syncers_zero_orphans", additionalLoad: 0, loads: []int{}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			list := make(LoadSlice, len(tc.loads))
			current := 0
			for i, l := range tc.loads {
				list[i] = LoadInfo{NowLoad: l, HostInfo: fmt.Sprintf("node-%d", i)}
				current += l
			}

			res, err := RebalanceLoad(tc.additionalLoad, current, list)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)

			totalAdded := 0
			for _, item := range res {
				require.GreaterOrEqual(t, item.AddedLoad, 0, "AddedLoad must never be negative: %+v", item)
				totalAdded += item.AddedLoad
			}
			require.Equal(t, tc.additionalLoad, totalAdded)
		})
	}

	// End-to-end SQLite rebalance test for [2, 5, 10] + 1 (previously panicked with slice bounds out of range [-1:1]).
	t.Run("sqlite_rebalance_2_5_10_plus_1_no_panic", func(t *testing.T) {
		db, _ := openTestSQLiteFencingDB(t)
		require.NoError(t, db.AddSyncer("deadA"))
		require.NoError(t, db.AddSyncer("liveB"))
		require.NoError(t, db.AddSyncer("liveC"))
		require.NoError(t, db.AddSyncer("liveD"))

		require.NoError(t, db.AddJob("dead_j1", "{}", "deadA"))
		for i := 0; i < 2; i++ {
			require.NoError(t, db.AddJob(fmt.Sprintf("b_j%d", i), "{}", "liveB"))
		}
		for i := 0; i < 5; i++ {
			require.NoError(t, db.AddJob(fmt.Sprintf("c_j%d", i), "{}", "liveC"))
		}
		for i := 0; i < 10; i++ {
			require.NoError(t, db.AddJob(fmt.Sprintf("d_j%d", i), "{}", "liveD"))
		}

		require.NotPanics(t, func() {
			require.NoError(t, db.RebalanceLoadFromDeadSyncers([]string{"deadA"}))
		})

		own, err := db.GetJobOwnership("dead_j1")
		require.NoError(t, err)
		require.Equal(t, JobOwnership{BelongTo: "liveB", OwnerEpoch: 2}, own)
	})
}

func TestSQLiteFencingConcurrentTakeoverRace(t *testing.T) {
	db, _ := openTestSQLiteFencingDB(t)
	require.NoError(t, db.AddSyncerWithInstance("A", "inst-A"))
	require.NoError(t, db.AddJob("race_job", "{}", "A"))
	require.NoError(t, db.UpdateProgressWithOwner("race_job", "A-init", "A", 1))

	stampA, _, err := db.GetStampAndJobsWithInstance("A", "inst-A")
	require.NoError(t, err)
	require.NoError(t, db.AddSyncerWithInstance("B", "inst-B"))

	var fencedCount atomic.Int32
	stopA := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stopA:
				return
			default:
			}
			err := db.UpdateProgressWithOwner("race_job", fmt.Sprintf("A-%d", i), "A", 1)
			if errors.Is(err, ErrOwnershipLost) {
				fencedCount.Add(1)
				return
			}
		}
	}()

	time.Sleep(10 * time.Millisecond)
	require.NoError(t, db.RebalanceLoadFromDeadSyncersBefore([]string{"A"}, stampA+1))
	require.NoError(t, db.UpdateProgressWithOwner("race_job", "B-final", "B", 2))

	require.Eventually(t, func() bool {
		return fencedCount.Load() > 0
	}, 2*time.Second, 5*time.Millisecond, "stale owner A must observe ErrOwnershipLost after takeover")
	close(stopA)
	wg.Wait()

	// Stale A must not have overwritten B-final.
	got, err := db.GetProgress("race_job")
	require.NoError(t, err)
	require.Equal(t, "B-final", got)
}
