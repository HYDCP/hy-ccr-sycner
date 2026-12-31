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

type fakeTxnDriver struct {
	mu       sync.Mutex
	queryFn  func(query string, call int) ([]string, []driver.Value, error)
	queryCnt int32
}

func (d *fakeTxnDriver) Open(string) (driver.Conn, error) {
	return &fakeTxnConn{drv: d}, nil
}

type fakeTxnConn struct{ drv *fakeTxnDriver }

func (c *fakeTxnConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("unused") }
func (c *fakeTxnConn) Close() error                        { return nil }
func (c *fakeTxnConn) Begin() (driver.Tx, error)           { return nil, errors.New("unused") }
func (c *fakeTxnConn) QueryContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Rows, error) {
	call := int(atomic.AddInt32(&c.drv.queryCnt, 1))
	c.drv.mu.Lock()
	fn := c.drv.queryFn
	c.drv.mu.Unlock()
	cols, vals, err := fn(query, call)
	if err != nil {
		return nil, err
	}
	return &fakeTxnRows{cols: cols, vals: vals}, nil
}

type fakeTxnRows struct {
	cols []string
	vals []driver.Value
	done bool
}

func (r *fakeTxnRows) Columns() []string { return r.cols }
func (r *fakeTxnRows) Close() error      { return nil }
func (r *fakeTxnRows) Next(dest []driver.Value) error {
	if r.done {
		return io.EOF
	}
	r.done = true
	copy(dest, r.vals)
	return nil
}

var fakeTxnDriverSeq int64

func setupFakeTxnSpec(t *testing.T, drv *fakeTxnDriver) *Spec {
	t.Helper()
	seq := atomic.AddInt64(&fakeTxnDriverSeq, 1)
	drvName := fmt.Sprintf("fake_txn_mysql_%d", seq)
	sql.Register(drvName, drv)
	fakeDB, err := sql.Open(drvName, "fake")
	require.NoError(t, err)
	t.Cleanup(func() { _ = fakeDB.Close() })

	spec := &Spec{
		Frontend: Frontend{Host: fmt.Sprintf("fake-txn-host-%d", seq), Port: "9030"},
		User:     "root",
		Password: "",
		Database: "test_db",
	}
	dsn := fmt.Sprintf("%s:%s@tcp(%s:%s)/", spec.User, spec.Password, spec.Host, spec.Port)
	cachedSqlDbPool.mu.Lock()
	cachedSqlDbPool.pool[dsn] = fakeDB
	cachedSqlDbPool.mu.Unlock()
	t.Cleanup(func() {
		cachedSqlDbPool.mu.Lock()
		delete(cachedSqlDbPool.pool, dsn)
		cachedSqlDbPool.mu.Unlock()
	})
	return spec
}

func TestWaitTransactionDoneWithContextExitsImmediatelyOnAborted(t *testing.T) {
	t.Run("aborted_exits_on_first_poll", func(t *testing.T) {
		drv := &fakeTxnDriver{
			queryFn: func(string, int) ([]string, []driver.Value, error) {
				return []string{"TransactionStatus"}, []driver.Value{"ABORTED"}, nil
			},
		}
		spec := setupFakeTxnSpec(t, drv)

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		err := spec.WaitTransactionDoneWithContext(ctx, 701)
		require.Error(t, err)
		require.ErrorIs(t, err, ErrTransactionAborted)
		require.False(t, errors.Is(err, context.DeadlineExceeded), "must not hang until context deadline")
		require.Equal(t, int32(1), atomic.LoadInt32(&drv.queryCnt), "must exit immediately after first ABORTED poll")
	})

	t.Run("committed_then_visible_returns_nil", func(t *testing.T) {
		drv := &fakeTxnDriver{
			queryFn: func(_ string, call int) ([]string, []driver.Value, error) {
				if call == 1 {
					return []string{"TransactionStatus"}, []driver.Value{"COMMITTED"}, nil
				}
				return []string{"TransactionStatus"}, []driver.Value{"VISIBLE"}, nil
			},
		}
		spec := setupFakeTxnSpec(t, drv)

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		err := spec.WaitTransactionDoneWithContext(ctx, 702)
		require.NoError(t, err)
		require.Equal(t, int32(2), atomic.LoadInt32(&drv.queryCnt))
	})

	t.Run("does_not_exist_returns_meta_error", func(t *testing.T) {
		drv := &fakeTxnDriver{
			queryFn: func(string, int) ([]string, []driver.Value, error) {
				return nil, nil, errors.New("Error 1105: transaction with id 703 does not exist")
			},
		}
		spec := setupFakeTxnSpec(t, drv)

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		err := spec.WaitTransactionDoneWithContext(ctx, 703)
		require.Error(t, err)
		require.True(t, xerror.IsCategory(err, xerror.Meta))
	})
}

func TestGetTransactionStatusByLabel(t *testing.T) {
	var capturedQuery string
	drv := &fakeTxnDriver{
		queryFn: func(query string, _ int) ([]string, []driver.Value, error) {
			capturedQuery = query
			return []string{"TransactionId", "TransactionStatus"}, []driver.Value{int64(701), "VISIBLE"}, nil
		},
	}
	spec := setupFakeTxnSpec(t, drv)

	txnId, status, err := spec.GetTransactionStatusByLabel("ccrj:table:1:1_11:2_21:101")
	require.NoError(t, err)
	require.Equal(t, int64(701), txnId)
	require.Equal(t, "VISIBLE", status)
	require.Equal(t, "SHOW TRANSACTION FROM `test_db` WHERE label = 'ccrj:table:1:1_11:2_21:101'", capturedQuery)
}
