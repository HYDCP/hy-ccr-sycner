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
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/selectdb/ccr_syncer/pkg/ccr/base"
	"github.com/selectdb/ccr_syncer/pkg/ccr/record"
	"github.com/selectdb/ccr_syncer/pkg/storage"
	"github.com/selectdb/ccr_syncer/pkg/xerror"
	"github.com/stretchr/testify/require"
)

type stubFullSyncDropSpecer struct {
	base.Specer
	mu           sync.Mutex
	droppedTbls  []string
	droppedViews []string
}

func (s *stubFullSyncDropSpecer) DropTable(tableName string, _ bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.droppedTbls = append(s.droppedTbls, tableName)
	return nil
}

func (s *stubFullSyncDropSpecer) DropView(viewName string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.droppedViews = append(s.droppedViews, viewName)
	return nil
}

func newFullSyncPersistTestJob(t *testing.T, destMeta Metaer, destSpecer base.Specer, tableCommitSeqMap map[int64]int64, tableNameMapping map[int64]string) *Job {
	t.Helper()

	db, err := storage.NewSQLiteDB(filepath.Join(t.TempDir(), "fullsync_mapping.db"))
	require.NoError(t, err)

	jobName := "test_fullsync_table_mapping"
	j := &Job{
		Name:     jobName,
		SyncType: DBSync,
		Src:      base.Spec{Database: "src_db"},
		Dest:     base.Spec{Database: "dest_db"},
		IDest:    destSpecer,
		destMeta: destMeta,
		db:       db,
	}
	progress := NewJobProgress(jobName, DBSync, db)
	progress.SyncState = DBFullSync
	progress.SubSyncState = PersistRestoreInfo
	progress.CommitSeq = 500
	progress.TableCommitSeqMap = tableCommitSeqMap
	progress.TableNameMapping = tableNameMapping
	j.progress = progress
	return j
}

// TestFullSyncPersistRestoreInfoSingleDirectoryScan is a regression test for
// Issue #78: rebuilding TableMapping for 200 restored tables/views during
// DB-level full sync PersistRestoreInfo must enumerate the destination table
// directory exactly once instead of once per table.
func TestFullSyncPersistRestoreInfoSingleDirectoryScan(t *testing.T) {
	const tableCount = 200

	destCatalog := make(map[int64]*TableMeta, tableCount+50)
	tableCommitSeqMap := make(map[int64]int64, tableCount)
	tableNameMapping := make(map[int64]string, tableCount)
	wantMapping := make(map[int64]int64, tableCount)

	for i := 1; i <= tableCount; i++ {
		srcId := int64(10000 + i)
		destId := int64(50000 + i)
		name := fmt.Sprintf("tbl_%03d", i)
		tblType := record.TableTypeOlap
		if i%10 == 0 {
			name = fmt.Sprintf("view_%03d", i)
			tblType = record.TableTypeView
		}
		tableCommitSeqMap[srcId] = 500
		tableNameMapping[srcId] = name
		wantMapping[srcId] = destId
		destCatalog[destId] = &TableMeta{
			Id:   destId,
			Name: name,
			Type: tblType,
		}
	}
	// Extra unrelated tables in the destination database.
	for i := 1; i <= 50; i++ {
		id := int64(90000 + i)
		destCatalog[id] = &TableMeta{
			Id:   id,
			Name: fmt.Sprintf("unrelated_%03d", i),
			Type: record.TableTypeOlap,
		}
	}

	destMeta := NewMeta(&base.Spec{Database: "dest_db"})
	destMeta.fetchLowerCaseTableNamesFn = func() (int, error) { return 0, nil }
	var enumCalls atomic.Int32
	destMeta.fetchTablesFn = func() (map[int64]*TableMeta, error) {
		enumCalls.Add(1)
		return destCatalog, nil
	}

	j := newFullSyncPersistTestJob(t, destMeta, &stubFullSyncDropSpecer{}, tableCommitSeqMap, tableNameMapping)
	require.NoError(t, j.fullSync())

	require.Equal(t, int32(1), enumCalls.Load(), "PersistRestoreInfo must enumerate destination table directory exactly once")
	require.Equal(t, DBTablesIncrementalSync, j.progress.SyncState)
	require.Equal(t, Done, j.progress.SubSyncState)
	require.Equal(t, wantMapping, j.progress.TableMapping)

	// Subsequent cache lookups on destMeta must hit the populated directory cache without extra enumerations.
	for srcId, wantDestId := range wantMapping {
		name := tableNameMapping[srcId]
		gotId, err := destMeta.GetTableId(name)
		require.NoError(t, err)
		require.Equal(t, wantDestId, gotId)

		gotTbl, err := destMeta.GetTable(wantDestId)
		require.NoError(t, err)
		require.Equal(t, name, gotTbl.Name)
	}
	require.Equal(t, int32(1), enumCalls.Load(), "post-restore cached lookups must not trigger additional directory scans")
}

func TestFullSyncPersistRestoreInfoCaseSensitivity(t *testing.T) {
	t.Run("case_insensitive_mode_1", func(t *testing.T) {
		destCatalog := map[int64]*TableMeta{
			2001: {Id: 2001, Name: "user_orders", Type: record.TableTypeOlap},
			2002: {Id: 2002, Name: "daily_summary_v", Type: record.TableTypeView},
		}
		destMeta := NewMeta(&base.Spec{Database: "dest_db"})
		destMeta.fetchLowerCaseTableNamesFn = func() (int, error) { return 1, nil }
		var enumCalls atomic.Int32
		destMeta.fetchTablesFn = func() (map[int64]*TableMeta, error) {
			enumCalls.Add(1)
			return destCatalog, nil
		}

		j := newFullSyncPersistTestJob(t, destMeta, &stubFullSyncDropSpecer{},
			map[int64]int64{1001: 500, 1002: 500},
			map[int64]string{1001: "User_Orders", 1002: "Daily_Summary_V"},
		)
		require.NoError(t, j.fullSync())
		require.Equal(t, int32(1), enumCalls.Load())
		require.Equal(t, map[int64]int64{1001: 2001, 1002: 2002}, j.progress.TableMapping)

		// Case-insensitive lookup via GetTableId also hits cache without extra scan.
		id, err := destMeta.GetTableId("User_Orders")
		require.NoError(t, err)
		require.Equal(t, int64(2001), id)
		require.Equal(t, int32(1), enumCalls.Load())
	})

	t.Run("case_sensitive_mode_0_rejects_mismatch", func(t *testing.T) {
		destCatalog := map[int64]*TableMeta{
			2001: {Id: 2001, Name: "user_orders", Type: record.TableTypeOlap},
		}
		destMeta := NewMeta(&base.Spec{Database: "dest_db"})
		destMeta.fetchLowerCaseTableNamesFn = func() (int, error) { return 0, nil }
		var enumCalls atomic.Int32
		destMeta.fetchTablesFn = func() (map[int64]*TableMeta, error) {
			enumCalls.Add(1)
			return destCatalog, nil
		}

		j := newFullSyncPersistTestJob(t, destMeta, &stubFullSyncDropSpecer{},
			map[int64]int64{1001: 500},
			map[int64]string{1001: "User_Orders"},
		)
		err := j.fullSync()
		require.Error(t, err)
		require.True(t, xerror.IsCategory(err, xerror.Meta), "expected xerror.Meta, got %v", err)
		require.Equal(t, int32(1), enumCalls.Load())
		require.Equal(t, PersistRestoreInfo, j.progress.SubSyncState)
	})

	t.Run("case_sensitive_mode_0_distinct_cases", func(t *testing.T) {
		destCatalog := map[int64]*TableMeta{
			2001: {Id: 2001, Name: "Orders", Type: record.TableTypeOlap},
			2002: {Id: 2002, Name: "orders", Type: record.TableTypeOlap},
		}
		destMeta := NewMeta(&base.Spec{Database: "dest_db"})
		destMeta.fetchLowerCaseTableNamesFn = func() (int, error) { return 0, nil }
		var enumCalls atomic.Int32
		destMeta.fetchTablesFn = func() (map[int64]*TableMeta, error) {
			enumCalls.Add(1)
			return destCatalog, nil
		}

		j := newFullSyncPersistTestJob(t, destMeta, &stubFullSyncDropSpecer{},
			map[int64]int64{1001: 500, 1002: 500},
			map[int64]string{1001: "Orders", 1002: "orders"},
		)
		require.NoError(t, j.fullSync())
		require.Equal(t, int32(1), enumCalls.Load())
		require.Equal(t, map[int64]int64{1001: 2001, 1002: 2002}, j.progress.TableMapping)
	})
}

func TestFullSyncPersistRestoreInfoMissingTableRetryAndRename(t *testing.T) {
	var mu sync.Mutex
	destCatalog := map[int64]*TableMeta{
		2001: {Id: 2001, Name: "t1", Type: record.TableTypeOlap},
		// t2 is missing on the first attempt.
	}

	destMeta := NewMeta(&base.Spec{Database: "dest_db"})
	destMeta.fetchLowerCaseTableNamesFn = func() (int, error) { return 0, nil }
	var enumCalls atomic.Int32
	destMeta.fetchTablesFn = func() (map[int64]*TableMeta, error) {
		enumCalls.Add(1)
		mu.Lock()
		defer mu.Unlock()
		out := make(map[int64]*TableMeta, len(destCatalog))
		for id, tbl := range destCatalog {
			cp := *tbl
			out[id] = &cp
		}
		return out, nil
	}

	j := newFullSyncPersistTestJob(t, destMeta, &stubFullSyncDropSpecer{},
		map[int64]int64{1001: 500, 1002: 500},
		map[int64]string{1001: "t1", 1002: "t2"},
	)

	// Attempt 1: t2 missing -> 1 scan, returns xerror.Meta, stays at PersistRestoreInfo.
	err := j.fullSync()
	require.Error(t, err)
	require.True(t, xerror.IsCategory(err, xerror.Meta), "expected xerror.Meta, got %v", err)
	require.Equal(t, int32(1), enumCalls.Load())
	require.Equal(t, PersistRestoreInfo, j.progress.SubSyncState)

	// Attempt 2: t1 was replaced with a new ID and t2 is now present -> retry refreshes directory once.
	mu.Lock()
	destCatalog = map[int64]*TableMeta{
		2101: {Id: 2101, Name: "t1", Type: record.TableTypeOlap},
		2002: {Id: 2002, Name: "t2", Type: record.TableTypeOlap},
	}
	mu.Unlock()

	require.NoError(t, j.fullSync())
	require.Equal(t, int32(2), enumCalls.Load())
	require.Equal(t, DBTablesIncrementalSync, j.progress.SyncState)
	require.Equal(t, map[int64]int64{1001: 2101, 1002: 2002}, j.progress.TableMapping)
}

func TestFullSyncPersistRestoreInfoKeepsLivePendingDropCheck(t *testing.T) {
	const tableCount = 200
	var mu sync.Mutex
	destCatalog := make(map[int64]*TableMeta, tableCount+1)
	tableCommitSeqMap := make(map[int64]int64, tableCount)
	tableNameMapping := make(map[int64]string, tableCount)

	for i := 1; i <= tableCount; i++ {
		srcId := int64(10000 + i)
		destId := int64(50000 + i)
		name := fmt.Sprintf("tbl_%03d", i)
		tableCommitSeqMap[srcId] = 500
		tableNameMapping[srcId] = name
		destCatalog[destId] = &TableMeta{Id: destId, Name: name, Type: record.TableTypeOlap}
	}
	destCatalog[99001] = &TableMeta{Id: 99001, Name: "obsolete_view", Type: record.TableTypeView}

	destMeta := NewMeta(&base.Spec{Database: "dest_db"})
	destMeta.fetchLowerCaseTableNamesFn = func() (int, error) { return 0, nil }
	var enumCalls atomic.Int32
	destMeta.fetchTablesFn = func() (map[int64]*TableMeta, error) {
		enumCalls.Add(1)
		mu.Lock()
		defer mu.Unlock()
		out := make(map[int64]*TableMeta, len(destCatalog))
		for id, tbl := range destCatalog {
			cp := *tbl
			out[id] = &cp
		}
		return out, nil
	}

	specer := &stubFullSyncDropSpecer{}
	j := newFullSyncPersistTestJob(t, destMeta, specer, tableCommitSeqMap, tableNameMapping)
	j.progress.PendingDropDestTables = []PendingDropDestTable{
		{DestTableId: 99001, DestTableName: "obsolete_view"},
	}

	require.NoError(t, j.fullSync())
	// 1 directory scan for mapping all 200 tables + 1 live identity verification for the pending drop.
	require.Equal(t, int32(2), enumCalls.Load())
	require.Equal(t, []string{"obsolete_view"}, specer.droppedViews)
	require.Empty(t, j.progress.PendingDropDestTables)
	require.Len(t, j.progress.TableMapping, tableCount)
}
