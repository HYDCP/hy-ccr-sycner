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
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/selectdb/ccr_syncer/pkg/ccr/base"
	"github.com/selectdb/ccr_syncer/pkg/storage"
)

func newTestBackend(id int64, host string, bePort uint16) *base.Backend {
	return &base.Backend{
		Id:       id,
		Host:     host,
		BePort:   bePort,
		HttpPort: bePort + 1,
		BrpcPort: bePort + 2,
	}
}

func TestReplaceBackendsCacheSwapsEntries(t *testing.T) {
	meta := NewMeta(&base.Spec{})

	first := []*base.Backend{newTestBackend(1, "10.0.0.1", 9060), newTestBackend(2, "10.0.0.2", 9060)}
	if err := meta.replaceBackendsCache(first, "show backends", meta.getBackendsGeneration()); err != nil {
		t.Fatalf("replace backends cache failed: %v", err)
	}
	if got := len(meta.Backends); got != 2 {
		t.Fatalf("expected 2 cached backends, got %d", got)
	}
	if !meta.isBackendsCacheValid() {
		t.Fatal("expected the cache to be valid right after a refresh")
	}

	// A scale-in must drop the removed backend from both indexes.
	second := []*base.Backend{newTestBackend(2, "10.0.0.2", 9060)}
	if err := meta.replaceBackendsCache(second, "show backends", meta.getBackendsGeneration()); err != nil {
		t.Fatalf("replace backends cache failed: %v", err)
	}
	if _, ok := meta.Backends[1]; ok {
		t.Fatal("expected the removed backend to be dropped from the cache")
	}
	if _, ok := meta.lookupBackendId("10.0.0.1:9060"); ok {
		t.Fatal("expected the removed backend to be dropped from the host:port index")
	}
	if id, ok := meta.lookupBackendId("10.0.0.2:9060"); !ok || id != 2 {
		t.Fatalf("expected backend id 2 for 10.0.0.2:9060, got id=%d ok=%v", id, ok)
	}
}

func TestReplaceBackendsCacheKeepsPreviousOnEmptyResult(t *testing.T) {
	meta := NewMeta(&base.Spec{})

	backends := []*base.Backend{newTestBackend(1, "10.0.0.1", 9060)}
	if err := meta.replaceBackendsCache(backends, "show backends", meta.getBackendsGeneration()); err != nil {
		t.Fatalf("replace backends cache failed: %v", err)
	}

	if err := meta.replaceBackendsCache(nil, "show backends", meta.getBackendsGeneration()); err == nil {
		t.Fatal("expected an empty backend list to be reported as a failed refresh")
	}

	if got := len(meta.Backends); got != 1 {
		t.Fatalf("expected the previous cache to be kept, got %d backends", got)
	}
	if id, ok := meta.lookupBackendId("10.0.0.1:9060"); !ok || id != 1 {
		t.Fatalf("expected the previous host:port index to be kept, got id=%d ok=%v", id, ok)
	}
	if !meta.isBackendsCacheValid() {
		t.Fatal("expected the previous cache to stay usable after a failed refresh")
	}
}

func TestInvalidateBackendsCache(t *testing.T) {
	meta := NewMeta(&base.Spec{})

	if err := meta.replaceBackendsCache([]*base.Backend{newTestBackend(1, "10.0.0.1", 9060)}, "show backends", meta.getBackendsGeneration()); err != nil {
		t.Fatalf("replace backends cache failed: %v", err)
	}

	meta.InvalidateBackendsCache()
	if meta.isBackendsCacheValid() {
		t.Fatal("expected the cache to be invalid after InvalidateBackendsCache")
	}

	// The entries stay readable until the next successful refresh replaces them.
	if id, ok := meta.lookupBackendId("10.0.0.1:9060"); !ok || id != 1 {
		t.Fatalf("expected invalidation to keep the entries readable, got id=%d ok=%v", id, ok)
	}
}

func TestGetBackendMapReturnsSnapshot(t *testing.T) {
	meta := NewMeta(&base.Spec{})

	if err := meta.replaceBackendsCache([]*base.Backend{newTestBackend(1, "10.0.0.1", 9060)}, "show backends", meta.getBackendsGeneration()); err != nil {
		t.Fatalf("replace backends cache failed: %v", err)
	}

	backendMap, err := meta.GetBackendMap()
	if err != nil {
		t.Fatalf("get backend map failed: %v", err)
	}
	delete(backendMap, 1)

	if _, ok := meta.Backends[1]; !ok {
		t.Fatal("expected the cache to be unaffected by mutations of the returned map")
	}
}

// TestBackendsCacheConcurrentAccess is meant to be run under -race: refreshing
// the cache must not be observable as a partially filled map by readers.
func TestBackendsCacheConcurrentAccess(t *testing.T) {
	meta := NewMeta(&base.Spec{})
	if err := meta.replaceBackendsCache([]*base.Backend{newTestBackend(1, "10.0.0.1", 9060)}, "show backends", meta.getBackendsGeneration()); err != nil {
		t.Fatalf("replace backends cache failed: %v", err)
	}

	done := make(chan struct{})
	var wg sync.WaitGroup

	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-done:
				return
			default:
			}
			backends := make([]*base.Backend, 0, 8)
			for id := int64(1); id <= 8; id++ {
				backends = append(backends, newTestBackend(id, "10.0.0.1", uint16(9060+id)))
			}
			if err := meta.replaceBackendsCache(backends, "show backends", meta.getBackendsGeneration()); err != nil {
				t.Errorf("replace backends cache failed: %v", err)
				return
			}
			if i%3 == 0 {
				meta.InvalidateBackendsCache()
			}
		}
	}()

	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-done:
					return
				default:
				}
				meta.lookupBackendId("10.0.0.1:9061")
				meta.isBackendsCacheValid()
			}
		}()
	}

	time.Sleep(100 * time.Millisecond)
	close(done)
	wg.Wait()
}

// withBackendsCacheTTL sets the package level TTL for one test and restores it.
func withBackendsCacheTTL(t *testing.T, ttl time.Duration) {
	t.Helper()
	prev := GetBackendsCacheTTL()
	if err := SetBackendsCacheTTL(ttl); err != nil {
		t.Fatalf("set backends cache ttl %v failed: %v", ttl, err)
	}
	t.Cleanup(func() {
		if err := SetBackendsCacheTTL(prev); err != nil {
			t.Fatalf("restore backends cache ttl %v failed: %v", prev, err)
		}
	})
}

// TestBackendsCacheManualModeNeverExpires covers ttl=0: an old cache stays valid,
// and reads are served from it without querying FE. The empty Spec has no FE to
// connect to, so a refresh attempt would make GetBackends/GetBackendMap fail.
func TestBackendsCacheManualModeNeverExpires(t *testing.T) {
	withBackendsCacheTTL(t, 0)

	meta := NewMeta(&base.Spec{})
	if err := meta.replaceBackendsCache([]*base.Backend{newTestBackend(1, "10.0.0.1", 9060)}, "show backends", meta.getBackendsGeneration()); err != nil {
		t.Fatalf("replace backends cache failed: %v", err)
	}
	meta.backendsLastUpdate = time.Now().Add(-365 * 24 * time.Hour)

	if !meta.isBackendsCacheValid() {
		t.Fatal("expected the cache to stay valid in manual mode (ttl=0)")
	}
	if backends, err := meta.GetBackends(); err != nil || len(backends) != 1 {
		t.Fatalf("expected GetBackends to be served from cache, got %v, err=%v", backends, err)
	}
	if backendMap, err := meta.GetBackendMap(); err != nil || len(backendMap) != 1 {
		t.Fatalf("expected GetBackendMap to be served from cache, got %v, err=%v", backendMap, err)
	}

	meta.InvalidateBackendsCache()
	if meta.isBackendsCacheValid() {
		t.Fatal("expected InvalidateBackendsCache to invalidate the cache in manual mode")
	}
}

func TestBackendsCacheAutoModeExpires(t *testing.T) {
	withBackendsCacheTTL(t, 30*time.Second)

	meta := NewMeta(&base.Spec{})
	if err := meta.replaceBackendsCache([]*base.Backend{newTestBackend(1, "10.0.0.1", 9060)}, "show backends", meta.getBackendsGeneration()); err != nil {
		t.Fatalf("replace backends cache failed: %v", err)
	}
	if !meta.isBackendsCacheValid() {
		t.Fatal("expected a fresh cache to be valid")
	}

	meta.backendsLastUpdate = time.Now().Add(-31 * time.Second)
	if meta.isBackendsCacheValid() {
		t.Fatal("expected the cache to expire after the configured ttl")
	}
}

// TestBackendsCacheEmptyIsInvalid: the first use always loads from FE, in both modes.
func TestBackendsCacheEmptyIsInvalid(t *testing.T) {
	for _, ttl := range []time.Duration{0, time.Hour} {
		withBackendsCacheTTL(t, ttl)
		meta := NewMeta(&base.Spec{})
		meta.backendsLastUpdate = time.Now()
		if meta.isBackendsCacheValid() {
			t.Fatalf("expected an empty cache to be invalid, ttl=%v", ttl)
		}
	}
}

func TestSetBackendsCacheTTL(t *testing.T) {
	withBackendsCacheTTL(t, 0)

	if err := SetBackendsCacheTTL(-time.Second); err == nil {
		t.Fatal("expected a negative ttl to be rejected")
	}
	if got := GetBackendsCacheTTL(); got != 0 {
		t.Fatalf("expected a rejected ttl to leave the setting unchanged, got %v", got)
	}

	if err := SetBackendsCacheTTL(60 * time.Second); err != nil {
		t.Fatalf("set ttl 60s failed: %v", err)
	}
	if got := GetBackendsCacheTTL(); got != 60*time.Second {
		t.Fatalf("expected ttl 60s, got %v", got)
	}
}

// fakeFE simulates `show backends`: the first query blocks until release is
// closed and then returns the old topology, later queries return the new one.
type fakeFE struct {
	calls   atomic.Int32
	started chan struct{}
	release chan struct{}
}

func newFakeFE(meta *Meta) *fakeFE {
	fe := &fakeFE{started: make(chan struct{}), release: make(chan struct{})}
	meta.fetchBackendsFn = func() ([]*base.Backend, string, error) {
		if fe.calls.Add(1) == 1 {
			close(fe.started)
			<-fe.release
			return []*base.Backend{newTestBackend(1, "old-be", 9060)}, "show backends", nil
		}
		return []*base.Backend{newTestBackend(2, "new-be", 9060)}, "show backends", nil
	}
	return fe
}

func requireBackendHosts(t *testing.T, meta *Meta, want string) {
	t.Helper()
	backends, err := meta.GetBackends()
	if err != nil {
		t.Fatalf("get backends failed: %v", err)
	}
	if len(backends) != 1 || backends[0].Host != want {
		t.Fatalf("expected backends [%s], got %v", want, backends)
	}
}

// TestInvalidateDuringRefreshIsNotLost: a query that read the old topology before
// POST /invalidate_backends_cache must not write it back as a valid cache. In
// manual mode such a cache would never expire.
func TestInvalidateDuringRefreshIsNotLost(t *testing.T) {
	withBackendsCacheTTL(t, 0)
	meta := NewMeta(&base.Spec{})
	fe := newFakeFE(meta)

	firstErr := make(chan error, 1)
	go func() {
		backends, err := meta.GetBackends()
		if err == nil && len(backends) == 0 {
			err = errors.New("first load returned an empty backend list")
		}
		firstErr <- err
	}()

	<-fe.started
	meta.InvalidateBackendsCache()
	close(fe.release)
	if err := <-firstErr; err != nil {
		t.Fatalf("first GetBackends failed: %v", err)
	}

	requireBackendHosts(t, meta, "new-be")
	if got := fe.calls.Load(); got < 2 {
		t.Fatalf("expected FE to be queried again after the invalidation, got %d queries", got)
	}

	// Once refreshed after the invalidation, the cache is valid again.
	calls := fe.calls.Load()
	requireBackendHosts(t, meta, "new-be")
	if got := fe.calls.Load(); got != calls {
		t.Fatalf("expected a cache hit after the refresh, FE queries %d -> %d", calls, got)
	}
}

// TestStaleRefreshDoesNotOverwriteNewerOne: a refresh that started before the
// invalidation must not overwrite a refresh that started after it.
func TestStaleRefreshDoesNotOverwriteNewerOne(t *testing.T) {
	withBackendsCacheTTL(t, 0)
	meta := NewMeta(&base.Spec{})
	fe := newFakeFE(meta)

	staleDone := make(chan error, 1)
	go func() { staleDone <- meta.UpdateBackends() }()

	<-fe.started
	meta.InvalidateBackendsCache()
	requireBackendHosts(t, meta, "new-be") // refresh started after the invalidation
	close(fe.release)
	if err := <-staleDone; err != nil {
		t.Fatalf("stale refresh failed: %v", err)
	}

	if id, ok := meta.lookupBackendId("old-be:9060"); ok {
		t.Fatalf("expected the stale topology not to be written back, found old-be id=%d", id)
	}
	requireBackendHosts(t, meta, "new-be")
}

func TestReplaceBackendsCacheRejectsStaleGeneration(t *testing.T) {
	withBackendsCacheTTL(t, 0)
	meta := NewMeta(&base.Spec{})
	if err := meta.replaceBackendsCache([]*base.Backend{newTestBackend(1, "10.0.0.1", 9060)}, "show backends", meta.getBackendsGeneration()); err != nil {
		t.Fatalf("replace backends cache failed: %v", err)
	}

	generation := meta.getBackendsGeneration()
	meta.InvalidateBackendsCache()
	err := meta.replaceBackendsCache([]*base.Backend{newTestBackend(2, "10.0.0.2", 9060)}, "show backends", generation)
	if !errors.Is(err, errBackendsInvalidatedDuringRefresh) {
		t.Fatalf("expected errBackendsInvalidatedDuringRefresh, got %v", err)
	}
	if meta.isBackendsCacheValid() {
		t.Fatal("expected the cache to stay invalid after a stale write back")
	}
	if _, ok := meta.lookupBackendId("10.0.0.2:9060"); ok {
		t.Fatal("expected the stale result not to be written")
	}
	if id, ok := meta.lookupBackendId("10.0.0.1:9060"); !ok || id != 1 {
		t.Fatalf("expected the previous entries to stay readable, got id=%d ok=%v", id, ok)
	}
}

func TestUpdateBackendsGivesUpWhenAlwaysInvalidated(t *testing.T) {
	withBackendsCacheTTL(t, 0)
	meta := NewMeta(&base.Spec{})
	var calls atomic.Int32
	meta.fetchBackendsFn = func() ([]*base.Backend, string, error) {
		calls.Add(1)
		meta.InvalidateBackendsCache() // an invalidation lands during every query
		return []*base.Backend{newTestBackend(1, "10.0.0.1", 9060)}, "show backends", nil
	}

	if err := meta.UpdateBackends(); !errors.Is(err, errBackendsInvalidatedDuringRefresh) {
		t.Fatalf("expected UpdateBackends to give up, got %v", err)
	}
	if got := calls.Load(); got != maxBackendsRefreshAttempts {
		t.Fatalf("expected %d FE queries, got %d", maxBackendsRefreshAttempts, got)
	}
	if meta.isBackendsCacheValid() {
		t.Fatal("expected the cache to stay invalid")
	}
}

type metaTestDbDriver struct {
	queries *atomic.Int32
}

func (d *metaTestDbDriver) Open(string) (driver.Conn, error) {
	return &metaTestDbConn{queries: d.queries}, nil
}

type metaTestDbConn struct {
	queries *atomic.Int32
}

func (c *metaTestDbConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("unused") }
func (c *metaTestDbConn) Close() error                        { return nil }
func (c *metaTestDbConn) Begin() (driver.Tx, error)           { return nil, errors.New("unused") }
func (c *metaTestDbConn) QueryContext(_ context.Context, _ string, _ []driver.NamedValue) (driver.Rows, error) {
	c.queries.Add(1)
	return &metaTestDbRows{}, nil
}

type metaTestDbRows struct {
	returned bool
}

func (r *metaTestDbRows) Columns() []string { return []string{"DbId", "DbName"} }
func (r *metaTestDbRows) Close() error      { return nil }
func (r *metaTestDbRows) Next(dest []driver.Value) error {
	if r.returned {
		return io.EOF
	}
	r.returned = true
	dest[0] = []byte("10116")
	dest[1] = []byte("default_cluster:ccr_db")
	return nil
}

var (
	metaTestDbDriverOnce    sync.Once
	metaTestDbDriverQueries atomic.Int32
)

func TestMetaGetDbIdUsesConsistentCacheKey(t *testing.T) {
	metaTestDbDriverOnce.Do(func() {
		sql.Register("meta_test_get_db_id_driver", &metaTestDbDriver{queries: &metaTestDbDriverQueries})
	})
	metaTestDbDriverQueries.Store(0)

	db, err := sql.Open("meta_test_get_db_id_driver", "")
	if err != nil {
		t.Fatalf("open stub db failed: %v", err)
	}
	defer db.Close()

	meta := NewMeta(&base.Spec{Database: "ccr_db"})
	meta.connectFn = func() (*sql.DB, error) { return db, nil }

	dbId1, err := meta.GetDbId()
	if err != nil {
		t.Fatalf("first GetDbId failed: %v", err)
	}
	if dbId1 != 10116 {
		t.Fatalf("expected dbId 10116, got %d", dbId1)
	}
	if got := metaTestDbDriverQueries.Load(); got != 1 {
		t.Fatalf("expected 1 SQL query on cache miss, got %d", got)
	}

	// Second call must hit DatabaseName2IdMap[dbName] without querying FE again.
	dbId2, err := meta.GetDbId()
	if err != nil {
		t.Fatalf("second GetDbId failed: %v", err)
	}
	if dbId2 != 10116 {
		t.Fatalf("expected cached dbId 10116, got %d", dbId2)
	}
	if got := metaTestDbDriverQueries.Load(); got != 1 {
		t.Fatalf("expected second GetDbId to hit cache (still 1 SQL query), got %d", got)
	}
}

func TestMetaClearTableRemovesFullTableNameEntry(t *testing.T) {
	meta := NewMeta(&base.Spec{Database: "db1"})
	fullName := meta.GetFullTableName("t1")
	meta.Tables[1001] = &TableMeta{Id: 1001, Name: "t1"}
	meta.TableName2IdMap[fullName] = 1001

	// Mismatched db must not clear anything.
	meta.ClearTable("other_db", "t1")
	if _, ok := meta.Tables[1001]; !ok {
		t.Fatal("ClearTable with mismatched dbName should not delete table")
	}

	// Matching db + bare table name must remove both full-name index and Tables entry.
	meta.ClearTable("db1", "t1")
	if _, ok := meta.Tables[1001]; ok {
		t.Fatal("expected ClearTable to remove entry from Tables")
	}
	if _, ok := meta.TableName2IdMap[fullName]; ok {
		t.Fatal("expected ClearTable to remove fullTableName entry from TableName2IdMap")
	}
}

type trackingReadCloser struct {
	reader io.Reader
	closed atomic.Bool
}

func (r *trackingReadCloser) Read(p []byte) (int, error) { return r.reader.Read(p) }
func (r *trackingReadCloser) Close() error {
	r.closed.Store(true)
	return nil
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func TestMetaCheckBEsBinlogFeatureClosesResponseBodies(t *testing.T) {
	if defaultCheckBEHttpClient.Timeout <= 0 {
		t.Fatalf("expected defaultCheckBEHttpClient to configure a positive timeout")
	}

	cases := []struct {
		name      string
		bodies    []string
		wantError bool
	}{
		{
			name:      "all_enabled",
			bodies:    []string{`[["enable_feature_binlog","bool","true","false"]]`, `[["enable_feature_binlog","bool","1","false"]]`},
			wantError: false,
		},
		{
			name:      "decode_error_still_closes_body",
			bodies:    []string{`not-json`},
			wantError: true,
		},
		{
			name:      "short_config_row_returns_error_and_closes_body",
			bodies:    []string{`[["enable_feature_binlog","bool"]]`},
			wantError: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			withBackendsCacheTTL(t, 0)
			meta := NewMeta(&base.Spec{})
			backends := make([]*base.Backend, 0, len(tc.bodies))
			for i := range tc.bodies {
				backends = append(backends, newTestBackend(int64(i+1), "10.0.0.1", uint16(9060+i*10)))
			}
			if err := meta.replaceBackendsCache(backends, "show backends", meta.getBackendsGeneration()); err != nil {
				t.Fatalf("replaceBackendsCache failed: %v", err)
			}

			var trackers []*trackingReadCloser
			var idx atomic.Int32
			meta.httpClient = &http.Client{
				Timeout: 5 * time.Second,
				Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
					i := int(idx.Add(1) - 1)
					rc := &trackingReadCloser{reader: strings.NewReader(tc.bodies[i])}
					trackers = append(trackers, rc)
					return &http.Response{
						StatusCode: http.StatusOK,
						Body:       rc,
						Header:     make(http.Header),
						Request:    req,
					}, nil
				}),
			}

			err := meta.checkBEsBinlogFeature()
			if tc.wantError && err == nil {
				t.Fatalf("expected error for case %s", tc.name)
			}
			if !tc.wantError && err != nil {
				t.Fatalf("unexpected error for case %s: %v", tc.name, err)
			}
			if len(trackers) == 0 {
				t.Fatalf("expected at least one HTTP request")
			}
			for i, rc := range trackers {
				if !rc.closed.Load() {
					t.Fatalf("response body %d was not closed", i)
				}
			}
		})
	}
}

func TestThriftMetaGetBackendMapCopiesAndHandlesHostMapping(t *testing.T) {
	// 1. Empty non-nil HostMapping must succeed and return a deep copy.
	specEmpty := &base.Spec{HostMapping: map[string]string{}}
	mEmpty := NewMeta(specEmpty)
	mEmpty.Backends[1] = &base.Backend{Id: 1, Host: "10.0.0.10", BePort: 9060}
	tmEmpty := &ThriftMeta{meta: mEmpty}

	beMap, err := tmEmpty.GetBackendMap()
	if err != nil {
		t.Fatalf("GetBackendMap with empty non-nil HostMapping failed: %v", err)
	}
	if beMap[1].Host != "10.0.0.10" {
		t.Fatalf("expected host 10.0.0.10, got %s", beMap[1].Host)
	}
	// Mutating returned map and Backend must not affect internal state.
	beMap[1].Host = "mutated"
	delete(beMap, 1)
	if mEmpty.Backends[1] == nil || mEmpty.Backends[1].Host != "10.0.0.10" {
		t.Fatalf("internal Backends was mutated by caller: %+v", mEmpty.Backends[1])
	}

	// 2. Non-empty HostMapping must not mutate internal Backend.Host in place (idempotent & concurrent safe).
	specMap := &base.Spec{HostMapping: map[string]string{"10.0.0.10": "1.2.3.4"}}
	mMap := NewMeta(specMap)
	mMap.Backends[1] = &base.Backend{Id: 1, Host: "10.0.0.10", BePort: 9060}
	tmMap := &ThriftMeta{meta: mMap}

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				got, err := tmMap.GetBackendMap()
				if err != nil {
					t.Errorf("concurrent GetBackendMap failed: %v", err)
					return
				}
				if got[1].Host != "1.2.3.4" {
					t.Errorf("expected mapped host 1.2.3.4, got %s", got[1].Host)
					return
				}
				got[1].Host = "caller-temp"
			}
		}()
	}
	wg.Wait()

	if mMap.Backends[1].Host != "10.0.0.10" {
		t.Fatalf("internal Backend.Host was mutated in place: %s", mMap.Backends[1].Host)
	}
}

type failUpdateJobDB struct {
	storage.DB
	fail atomic.Bool
}

func (d *failUpdateJobDB) UpdateJob(jobName string, jobInfo string) error {
	if d.fail.Load() {
		return errors.New("injected UpdateJob failure")
	}
	return d.DB.UpdateJob(jobName, jobInfo)
}

func TestJobUpdateHostMappingDeepCopyRollbackAndConcurrentRead(t *testing.T) {
	sqlDB, err := storage.NewSQLiteDB(filepath.Join(t.TempDir(), "update_hm.db"))
	if err != nil {
		t.Fatalf("NewSQLiteDB failed: %v", err)
	}
	wrapDB := &failUpdateJobDB{DB: sqlDB}
	wrapDB.fail.Store(true)

	j := &Job{
		Name:  "hm_job",
		Src:   base.Spec{HostMapping: map[string]string{"10.0.0.1": "1.1.1.1"}},
		Dest:  base.Spec{HostMapping: map[string]string{"10.0.1.1": "2.2.2.2"}},
		Extra: JobExtra{InterruptCh: make(chan any, 4)},
		db:    wrapDB,
	}

	// Capture old map reference to verify it is never mutated in place.
	oldSrcRef := j.Src.HostMapping
	oldDestRef := j.Dest.HostMapping

	// Persisting fails -> must roll back both Src and Dest cleanly.
	err = j.UpdateHostMapping(
		map[string]string{"10.0.0.1": "9.9.9.9", "10.0.0.2": "8.8.8.8"},
		map[string]string{"10.0.1.1": ""},
	)
	if err == nil {
		t.Fatal("expected UpdateHostMapping to fail when persistJob fails")
	}
	if j.Src.HostMapping["10.0.0.1"] != "1.1.1.1" || len(j.Src.HostMapping) != 1 {
		t.Fatalf("Src.HostMapping was not rolled back cleanly: %v", j.Src.HostMapping)
	}
	if j.Dest.HostMapping["10.0.1.1"] != "2.2.2.2" || len(j.Dest.HostMapping) != 1 {
		t.Fatalf("Dest.HostMapping was not rolled back cleanly: %v", j.Dest.HostMapping)
	}
	if oldSrcRef["10.0.0.1"] != "1.1.1.1" || oldDestRef["10.0.1.1"] != "2.2.2.2" {
		t.Fatalf("previous HostMapping map was mutated in place")
	}

	// Persist succeeds -> updates and deletes take effect, while old map reference remains immutable for concurrent readers.
	if err := sqlDB.AddJob(j.Name, "{}", "127.0.0.1:9190"); err != nil {
		t.Fatalf("AddJob failed: %v", err)
	}
	wrapDB.fail.Store(false)

	var wg sync.WaitGroup
	stop := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				if oldSrcRef["10.0.0.1"] != "1.1.1.1" {
					t.Errorf("oldSrcRef mutated during concurrent UpdateHostMapping")
					return
				}
			}
		}
	}()

	err = j.UpdateHostMapping(
		map[string]string{"10.0.0.1": "3.3.3.3", "10.0.0.2": "4.4.4.4"},
		map[string]string{"10.0.1.1": ""},
	)
	close(stop)
	wg.Wait()

	if err != nil {
		t.Fatalf("UpdateHostMapping failed unexpectedly: %v", err)
	}
	if j.Src.HostMapping["10.0.0.1"] != "3.3.3.3" || j.Src.HostMapping["10.0.0.2"] != "4.4.4.4" {
		t.Fatalf("unexpected Src.HostMapping after update: %v", j.Src.HostMapping)
	}
	if _, exists := j.Dest.HostMapping["10.0.1.1"]; exists {
		t.Fatalf("expected empty public ip to delete Dest.HostMapping key, got %v", j.Dest.HostMapping)
	}
}
