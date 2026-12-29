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
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/selectdb/ccr_syncer/pkg/xerror"
	"github.com/stretchr/testify/require"
)

type stubQueryFunc func(ctx context.Context, query string, attempt int) (driver.Rows, error)

type stubConnector struct {
	queryFn     stubQueryFunc
	mu          sync.Mutex
	queries     []string
	openConns   int64
	closedConns int64
	activeConns int64
}

func (c *stubConnector) Connect(ctx context.Context) (driver.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	atomic.AddInt64(&c.openConns, 1)
	atomic.AddInt64(&c.activeConns, 1)
	return &stubConn{connector: c}, nil
}

func (c *stubConnector) Driver() driver.Driver {
	return stubDriver{}
}

func (c *stubConnector) queryCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.queries)
}

func (c *stubConnector) recordQuery(query string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.queries = append(c.queries, query)
	return len(c.queries)
}

type stubDriver struct{}

func (stubDriver) Open(string) (driver.Conn, error) {
	return nil, errors.New("use sql.OpenDB with stubConnector")
}

type stubConn struct {
	connector *stubConnector
	closed    atomic.Bool
}

func (c *stubConn) Prepare(string) (driver.Stmt, error) { return nil, driver.ErrSkip }
func (c *stubConn) Begin() (driver.Tx, error)           { return nil, driver.ErrSkip }

func (c *stubConn) Close() error {
	if c.closed.CompareAndSwap(false, true) {
		atomic.AddInt64(&c.connector.closedConns, 1)
		atomic.AddInt64(&c.connector.activeConns, -1)
	}
	return nil
}

func (c *stubConn) QueryContext(ctx context.Context, query string, _ []driver.NamedValue) (driver.Rows, error) {
	attempt := c.connector.recordQuery(query)
	rows, err := c.connector.queryFn(ctx, query, attempt)
	if err != nil {
		if ctx.Err() != nil {
			// Mimic go-sql-driver/mysql closing and invalidating the underlying connection on ctx cancellation.
			_ = c.Close()
			return nil, driver.ErrBadConn
		}
		return nil, err
	}
	return rows, nil
}

type stubRows struct {
	columns []string
	data    [][]driver.Value
	idx     int
}

func (r *stubRows) Columns() []string { return r.columns }
func (r *stubRows) Close() error      { return nil }
func (r *stubRows) Next(dest []driver.Value) error {
	if r.idx >= len(r.data) {
		return io.EOF
	}
	copy(dest, r.data[r.idx])
	r.idx++
	return nil
}

func installStubSpecDB(t *testing.T, suffix string, queryFn stubQueryFunc) (*Spec, *stubConnector, *sql.DB) {
	t.Helper()
	spec := &Spec{
		Frontend: Frontend{Host: "stub-fe-" + suffix, Port: "9030", ThriftPort: "9020"},
		User:     "root",
		Password: "",
		Database: "test_db",
		Table:    "test_tbl",
	}
	dsn := fmt.Sprintf("%s:%s@tcp(%s:%s)/", spec.User, spec.Password, spec.Host, spec.Port)
	connector := &stubConnector{queryFn: queryFn}
	db := sql.OpenDB(connector)
	db.SetMaxOpenConns(4)
	db.SetMaxIdleConns(2)

	cachedSqlDbPool.mu.Lock()
	cachedSqlDbPool.pool[dsn] = db
	cachedSqlDbPool.mu.Unlock()

	t.Cleanup(func() {
		cachedSqlDbPool.mu.Lock()
		delete(cachedSqlDbPool.pool, dsn)
		cachedSqlDbPool.mu.Unlock()
		_ = db.Close()
	})
	return spec, connector, db
}

func setPollIntervalForTest(t *testing.T, d time.Duration) {
	t.Helper()
	prev := waitTransactionPollInterval
	waitTransactionPollInterval = d
	t.Cleanup(func() { waitTransactionPollInterval = prev })
}

func setMetaQueryTimeoutForTest(t *testing.T, d time.Duration) {
	t.Helper()
	prev := MetaQueryTimeout
	MetaQueryTimeout = d
	t.Cleanup(func() { MetaQueryTimeout = prev })
}

func TestWaitTransactionDoneImmediateVisibleNoOneSecondDelay(t *testing.T) {
	spec, connector, _ := installStubSpecDB(t, t.Name(), func(_ context.Context, _ string, _ int) (driver.Rows, error) {
		return &stubRows{
			columns: []string{"TransactionId", "TransactionStatus"},
			data:    [][]driver.Value{{"101", "VISIBLE"}},
		}, nil
	})

	start := time.Now()
	err := spec.WaitTransactionDoneWithContext(context.Background(), 101)
	elapsed := time.Since(start)

	require.NoError(t, err)
	require.Equal(t, 1, connector.queryCount())
	require.Less(t, elapsed, 300*time.Millisecond, "already-VISIBLE txn should not pay the 1s ticker delay")
}

func TestWaitTransactionDoneDelayedVisiblePollsUntilVisible(t *testing.T) {
	setPollIntervalForTest(t, 25*time.Millisecond)

	spec, connector, _ := installStubSpecDB(t, t.Name(), func(_ context.Context, _ string, attempt int) (driver.Rows, error) {
		status := "COMMITTED"
		if attempt >= 2 {
			status = "VISIBLE"
		}
		return &stubRows{
			columns: []string{"TransactionId", "TransactionStatus"},
			data:    [][]driver.Value{{"202", status}},
		}, nil
	})

	start := time.Now()
	err := spec.WaitTransactionDoneWithContext(context.Background(), 202)
	elapsed := time.Since(start)

	require.NoError(t, err)
	require.Equal(t, 2, connector.queryCount())
	require.GreaterOrEqual(t, elapsed, 20*time.Millisecond)
	require.Less(t, elapsed, 500*time.Millisecond)
}

func TestWaitTransactionDoneAlreadyCanceledBeforeFirstQuery(t *testing.T) {
	spec, connector, _ := installStubSpecDB(t, t.Name(), func(_ context.Context, _ string, _ int) (driver.Rows, error) {
		t.Fatal("should not execute SQL when context is already canceled")
		return nil, nil
	})

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := spec.WaitTransactionDoneWithContext(ctx, 303)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 0, connector.queryCount())
}

func TestWaitTransactionDoneCancelsBlockedSQLQuery(t *testing.T) {
	queryStarted := make(chan struct{}, 1)
	spec, connector, db := installStubSpecDB(t, t.Name(), func(ctx context.Context, _ string, _ int) (driver.Rows, error) {
		select {
		case queryStarted <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return nil, ctx.Err()
	})

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	start := time.Now()
	go func() {
		errCh <- spec.WaitTransactionDoneWithContext(ctx, 404)
	}()

	select {
	case <-queryStarted:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for SQL query to start")
	}

	cancel()

	select {
	case err := <-errCh:
		require.ErrorIs(t, err, context.Canceled)
		require.Less(t, time.Since(start), 300*time.Millisecond)
	case <-time.After(time.Second):
		t.Fatal("WaitTransactionDoneWithContext did not exit after context cancellation")
	}

	require.Equal(t, 1, connector.queryCount())
	require.GreaterOrEqual(t, atomic.LoadInt64(&connector.closedConns), int64(1))
	require.Equal(t, 0, db.Stats().InUse, "canceled query connection must be released from pool")
}

func TestWaitTransactionDoneTimesOutOnStalledQueryAndRecyclesConn(t *testing.T) {
	t.Run("caller_context_deadline", func(t *testing.T) {
		setMetaQueryTimeoutForTest(t, 10*time.Second)
		spec, connector, db := installStubSpecDB(t, t.Name(), func(ctx context.Context, _ string, _ int) (driver.Rows, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		})

		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
		defer cancel()

		start := time.Now()
		err := spec.WaitTransactionDoneWithContext(ctx, 505)
		elapsed := time.Since(start)

		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Less(t, elapsed, 400*time.Millisecond)
		require.Equal(t, 1, connector.queryCount())
		require.GreaterOrEqual(t, atomic.LoadInt64(&connector.closedConns), int64(1))
		require.Equal(t, 0, db.Stats().InUse)
	})

	t.Run("meta_query_timeout_fallback", func(t *testing.T) {
		setMetaQueryTimeoutForTest(t, 60*time.Millisecond)
		spec, connector, db := installStubSpecDB(t, t.Name(), func(ctx context.Context, _ string, _ int) (driver.Rows, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		})

		start := time.Now()
		err := spec.WaitTransactionDoneWithContext(context.Background(), 506)
		elapsed := time.Since(start)

		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Less(t, elapsed, 400*time.Millisecond)
		require.Equal(t, 1, connector.queryCount())
		require.GreaterOrEqual(t, atomic.LoadInt64(&connector.closedConns), int64(1))
		require.Equal(t, 0, db.Stats().InUse)
	})
}

func TestWaitTransactionDoneNonExistentReturnsMetaErrorImmediately(t *testing.T) {
	spec, connector, _ := installStubSpecDB(t, t.Name(), func(_ context.Context, _ string, _ int) (driver.Rows, error) {
		return nil, errors.New("transaction with id 606 does not exist")
	})

	start := time.Now()
	err := spec.WaitTransactionDoneWithContext(context.Background(), 606)
	elapsed := time.Since(start)

	require.Error(t, err)
	require.True(t, xerror.IsCategory(err, xerror.Meta))
	require.Equal(t, 1, connector.queryCount())
	require.Less(t, elapsed, 300*time.Millisecond)
}

func TestGetValidRestoreAndBackupJobWithContextCancelsAndTimesOut(t *testing.T) {
	t.Run("restore_job_cancel", func(t *testing.T) {
		queryStarted := make(chan struct{}, 1)
		spec, connector, db := installStubSpecDB(t, t.Name(), func(ctx context.Context, _ string, _ int) (driver.Rows, error) {
			select {
			case queryStarted <- struct{}{}:
			default:
			}
			<-ctx.Done()
			return nil, ctx.Err()
		})

		ctx, cancel := context.WithCancel(context.Background())
		errCh := make(chan error, 1)
		go func() {
			_, err := spec.GetValidRestoreJobWithContext(ctx, "snap_prefix")
			errCh <- err
		}()

		select {
		case <-queryStarted:
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for restore query to start")
		}
		cancel()

		select {
		case err := <-errCh:
			require.ErrorIs(t, err, context.Canceled)
		case <-time.After(time.Second):
			t.Fatal("GetValidRestoreJobWithContext did not exit after cancel")
		}
		require.Equal(t, 1, connector.queryCount())
		require.Equal(t, 0, db.Stats().InUse)
	})

	t.Run("restore_job_timeout", func(t *testing.T) {
		setMetaQueryTimeoutForTest(t, 60*time.Millisecond)
		spec, _, db := installStubSpecDB(t, t.Name(), func(ctx context.Context, _ string, _ int) (driver.Rows, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		})

		label, err := spec.GetValidRestoreJobWithContext(context.Background(), "snap_prefix")
		require.Empty(t, label)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Equal(t, 0, db.Stats().InUse)
	})

	t.Run("backup_job_cancel", func(t *testing.T) {
		queryStarted := make(chan struct{}, 1)
		spec, connector, db := installStubSpecDB(t, t.Name(), func(ctx context.Context, _ string, _ int) (driver.Rows, error) {
			select {
			case queryStarted <- struct{}{}:
			default:
			}
			<-ctx.Done()
			return nil, ctx.Err()
		})

		ctx, cancel := context.WithCancel(context.Background())
		errCh := make(chan error, 1)
		go func() {
			_, err := spec.GetValidBackupJobWithContext(ctx, "snap_prefix")
			errCh <- err
		}()

		select {
		case <-queryStarted:
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for backup query to start")
		}
		cancel()

		select {
		case err := <-errCh:
			require.ErrorIs(t, err, context.Canceled)
		case <-time.After(time.Second):
			t.Fatal("GetValidBackupJobWithContext did not exit after cancel")
		}
		require.Equal(t, 1, connector.queryCount())
		require.Equal(t, 0, db.Stats().InUse)
	})
}
