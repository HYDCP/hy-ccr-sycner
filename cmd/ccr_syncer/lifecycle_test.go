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

package main

import (
	"errors"
	"net"
	"net/http"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestOpenMetaDBRejectsUnknownDBType(t *testing.T) {
	for _, dbType := range []string{"oracle", "unknown", ""} {
		db, err := openMetaDB(Syncer{Db_type: dbType}, "")
		require.Nil(t, db, "db must be nil for unsupported db_type %q", dbType)
		require.Error(t, err, "unsupported db_type %q must return non-nil error", dbType)
		require.Contains(t, err.Error(), "unsupported db_type")
	}

	db, err := openMetaDB(Syncer{Db_type: "sqlite3"}, "")
	require.Nil(t, db)
	require.Error(t, err)
	require.Contains(t, err.Error(), "db_dir is empty")

	db, err = openMetaDB(Syncer{Db_type: "sqlite3"}, filepath.Join(t.TempDir(), "meta.db"))
	require.NoError(t, err)
	require.NotNil(t, db)
}

func TestShutdownPprofServerUnblocksServe(t *testing.T) {
	// nil server must be a safe no-op.
	require.NotPanics(t, func() {
		shutdownPprofServer(nil, time.Second)
	})

	// Calling shutdown before ListenAndServe/Serve must also unblock Serve immediately.
	preClosed := newPprofServer("127.0.0.1", 0)
	shutdownPprofServer(preClosed, time.Second)
	require.ErrorIs(t, preClosed.ListenAndServe(), http.ErrServerClosed)

	// If local loopback listen is allowed in the test environment, also verify
	// shutting down a live serving goroutine unblocks WaitGroup promptly.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Skipf("loopback listen unavailable in environment: %v", err)
	}
	srv := newPprofServer("127.0.0.1", 0)
	var wg sync.WaitGroup
	wg.Add(1)
	serveErrCh := make(chan error, 1)
	go func() {
		defer wg.Done()
		serveErrCh <- srv.Serve(ln)
	}()

	shutdownPprofServer(srv, 2*time.Second)

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("pprof server goroutine did not exit after shutdown")
	}

	serveErr := <-serveErrCh
	require.True(t, errors.Is(serveErr, http.ErrServerClosed), "expected http.ErrServerClosed, got %v", serveErr)
}
