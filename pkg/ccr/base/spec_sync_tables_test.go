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
package base

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/selectdb/ccr_syncer/pkg/xerror"
	"github.com/stretchr/testify/require"
)

type stubSyncTablesDriver struct {
	mu           sync.Mutex
	failSubstrs  []string
	executedSQLs []string
}

func (d *stubSyncTablesDriver) Open(_ string) (driver.Conn, error) {
	return &stubSyncTablesConn{drv: d}, nil
}

type stubSyncTablesConn struct {
	drv *stubSyncTablesDriver
}

func (c *stubSyncTablesConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("unused") }
func (c *stubSyncTablesConn) Close() error                        { return nil }
func (c *stubSyncTablesConn) Begin() (driver.Tx, error)           { return nil, errors.New("unused") }
func (c *stubSyncTablesConn) ExecContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Result, error) {
	c.drv.mu.Lock()
	c.drv.executedSQLs = append(c.drv.executedSQLs, query)
	failSubstrs := append([]string(nil), c.drv.failSubstrs...)
	c.drv.mu.Unlock()

	for _, substr := range failSubstrs {
		if strings.Contains(query, substr) {
			return nil, fmt.Errorf("injected alter failure for %s", substr)
		}
	}
	return driver.RowsAffected(1), nil
}

var registerSyncTablesDriverOnce sync.Once
var sharedSyncTablesDriver = &stubSyncTablesDriver{}

func newStubSpecForSyncTables(t *testing.T, dbName string, failSubstrs []string) *Spec {
	t.Helper()
	const drvName = "ccr_stub_sync_tables_driver"
	registerSyncTablesDriverOnce.Do(func() {
		sql.Register(drvName, sharedSyncTablesDriver)
	})

	sharedSyncTablesDriver.mu.Lock()
	sharedSyncTablesDriver.failSubstrs = append([]string(nil), failSubstrs...)
	sharedSyncTablesDriver.executedSQLs = nil
	sharedSyncTablesDriver.mu.Unlock()

	db, err := sql.Open(drvName, "")
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	spec := &Spec{
		Frontend: Frontend{Host: "stub-sync-tables.local", Port: "3306"},
		User:     "root",
		Database: dbName,
	}
	dsn := fmt.Sprintf("%s:%s@tcp(%s:%s)/", spec.User, spec.Password, spec.Host, spec.Port)
	cachedSqlDbPool.mu.Lock()
	cachedSqlDbPool.pool[dsn] = db
	cachedSqlDbPool.mu.Unlock()
	t.Cleanup(func() {
		cachedSqlDbPool.mu.Lock()
		delete(cachedSqlDbPool.pool, dsn)
		cachedSqlDbPool.mu.Unlock()
	})
	return spec
}

func TestSyncTablesAndDesyncTablesDoNotSwallowEarlierError(t *testing.T) {
	t.Run("earlier table fails and last table succeeds", func(t *testing.T) {
		spec := newStubSpecForSyncTables(t, "test_db", []string{"t_fail"})

		errSync := spec.SyncTables("t_fail", "t_ok")
		require.Error(t, errSync, "SyncTables must not swallow earlier error when later table succeeds")
		require.True(t, xerror.IsCategory(errSync, xerror.FE))
		require.Contains(t, errSync.Error(), "t_fail")
		require.Contains(t, errSync.Error(), "injected alter failure for t_fail")

		errDesync := spec.DesyncTables("t_fail", "t_ok")
		require.Error(t, errDesync, "DesyncTables must not swallow earlier error when later table succeeds")
		require.True(t, xerror.IsCategory(errDesync, xerror.FE))
		require.Contains(t, errDesync.Error(), "t_fail")
		require.Contains(t, errDesync.Error(), "injected alter failure for t_fail")
	})

	t.Run("multiple failed tables are aggregated", func(t *testing.T) {
		spec := newStubSpecForSyncTables(t, "test_db", []string{"t_fail_1", "t_fail_2"})

		errSync := spec.SyncTables("t_fail_1", "t_ok_1", "t_fail_2", "t_ok_2")
		require.Error(t, errSync)
		require.Contains(t, errSync.Error(), "t_fail_1")
		require.Contains(t, errSync.Error(), "t_fail_2")

		errDesync := spec.DesyncTables("t_fail_1", "t_ok_1", "t_fail_2", "t_ok_2")
		require.Error(t, errDesync)
		require.Contains(t, errDesync.Error(), "t_fail_1")
		require.Contains(t, errDesync.Error(), "t_fail_2")
	})

	t.Run("all tables succeed returns nil", func(t *testing.T) {
		spec := newStubSpecForSyncTables(t, "test_db", nil)

		require.NoError(t, spec.SyncTables("t_ok_1", "t_ok_2"))
		require.NoError(t, spec.DesyncTables("t_ok_1", "t_ok_2"))
	})
}
