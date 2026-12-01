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
	"sync"
	"testing"

	festruct "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/frontendservice"
	ttypes "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/types"
	"github.com/stretchr/testify/require"
)

const (
	testSubTxnCount       = 8
	testTabletsPerSubTxn  = 3
	testSubTxnInfosRounds = 200
	testFirstSubTxnId     = int64(10001)
)

// testSubTxnId returns the dest sub txn id of the i-th statement; the dest FE
// allocates them in ascending order, the first one is the txn id itself.
func testSubTxnId(i int) int64 {
	return testFirstSubTxnId + int64(i)*7
}

func testSubTxnTableId(i int) int64 {
	return 20000 + int64(testSubTxnCount-i)
}

func testSubTxnTabletId(i, k int) int64 {
	return testSubTxnId(i)*100 + int64(k)
}

func testSubTxnCommitInfo(i, k int) *ttypes.TTabletCommitInfo {
	return &ttypes.TTabletCommitInfo{
		TabletId:  testSubTxnTabletId(i, k),
		BackendId: int64(k),
	}
}

// requireSubTxnInfosInStatementOrder checks that SubTxnInfos returns all sub
// txns in ascending sub txn id order, each with its own table id and all the
// tablet commit infos appended for it, on every call.
func requireSubTxnInfosInStatementOrder(t *testing.T, c *subTxnInfosCollector) {
	t.Helper()

	for round := 0; round < testSubTxnInfosRounds; round++ {
		subTxnInfos := c.SubTxnInfos()
		require.Len(t, subTxnInfos, testSubTxnCount)

		gotIds := make([]int64, 0, len(subTxnInfos))
		for _, info := range subTxnInfos {
			gotIds = append(gotIds, info.GetSubTxnId())
		}
		wantIds := make([]int64, 0, testSubTxnCount)
		for i := 0; i < testSubTxnCount; i++ {
			wantIds = append(wantIds, testSubTxnId(i))
		}
		require.Equal(t, wantIds, gotIds, "round %d: sub txns are not in ascending sub txn id order", round)

		for i, info := range subTxnInfos {
			requireSubTxnInfoContent(t, i, info)
		}
	}
}

func requireSubTxnInfoContent(t *testing.T, i int, info *festruct.TSubTxnInfo) {
	t.Helper()

	require.True(t, info.IsSetSubTxnId())
	require.True(t, info.IsSetTableId())
	require.Equal(t, testSubTxnId(i), info.GetSubTxnId())
	require.Equal(t, testSubTxnTableId(i), info.GetTableId())

	gotTablets := make([]int64, 0, len(info.GetTabletCommitInfos()))
	for _, commitInfo := range info.GetTabletCommitInfos() {
		gotTablets = append(gotTablets, commitInfo.GetTabletId())
	}
	wantTablets := make([]int64, 0, testTabletsPerSubTxn)
	for k := 0; k < testTabletsPerSubTxn; k++ {
		wantTablets = append(wantTablets, testSubTxnTabletId(i, k))
	}
	// Tablets of one sub txn may be appended in any order by the concurrent
	// tablet handlers; only the set matters.
	require.ElementsMatch(t, wantTablets, gotTablets, "sub txn %d", info.GetSubTxnId())
}

// The commit infos are appended in descending sub txn id order, one tablet at
// a time, interleaving the sub txns.
func TestSubTxnInfosOrderedBySubTxnIdDescendingAppend(t *testing.T) {
	c := newSubTxnInfosCollector()
	for k := 0; k < testTabletsPerSubTxn; k++ {
		for i := testSubTxnCount - 1; i >= 0; i-- {
			c.appendSubTxnCommitInfos(testSubTxnId(i), testSubTxnTableId(i), testSubTxnCommitInfo(i, k))
		}
	}

	requireSubTxnInfosInStatementOrder(t, c)
}

// The commit infos are appended from concurrent goroutines, as the tablet
// ingest handlers do in the real job when tablets finish.
func TestSubTxnInfosOrderedBySubTxnIdConcurrentAppend(t *testing.T) {
	c := newSubTxnInfosCollector()

	var wg sync.WaitGroup
	for i := testSubTxnCount - 1; i >= 0; i-- {
		for k := 0; k < testTabletsPerSubTxn; k++ {
			wg.Add(1)
			go func(i, k int) {
				defer wg.Done()
				c.appendSubTxnCommitInfos(testSubTxnId(i), testSubTxnTableId(i), testSubTxnCommitInfo(i, k))
			}(i, k)
		}
	}
	wg.Wait()

	requireSubTxnInfosInStatementOrder(t, c)
}
