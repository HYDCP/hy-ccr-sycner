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

//go:build !race

// tabletIngestBinlogHandler.handleReplica calls gls.GoID, whose pointer
// arithmetic aborts under the race detector's checkptr instrumentation, so
// this end-to-end Run() test only runs without -race.

package ccr

import (
	"testing"

	"github.com/selectdb/ccr_syncer/pkg/ccr/record"
	festruct "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/frontendservice"
	"github.com/stretchr/testify/require"
)

func TestIngestBinlogJobRunTargetsFormalBeTabletsWithSameRangeTemp(t *testing.T) {
	const (
		srcDbId     = int64(10)
		destDbId    = int64(20)
		srcTableId  = int64(100)
		destTableId = int64(200)
		srcIndexId  = int64(1000)
		destIndexId = int64(2000)
		srcBeId     = int64(10000)
		destBeId    = int64(20000)
		tableName   = "orders"
		sameRange   = "[types: [INT]; keys: [0]; ..types: [INT]; keys: [100]; )"
	)

	isFormal := false
	isTemp := true

	srcFormalOnly := []*festruct.TGetMetaPartitionMeta{
		makeTestThriftPartition(10, "p", sameRange, &isFormal, srcIndexId, tableName, []int64{1001, 1002}, srcBeId, 10),
	}
	formalRecord := []*record.TableRecord{
		{
			Id:       srcTableId,
			IndexIds: []int64{srcIndexId},
			PartitionRecords: []record.PartitionRecord{
				{
					Id:        10,
					Range:     sameRange,
					Version:   10,
					IsTemp:    false,
					PrevToken: "tok-0",
					Token:     "tok-1",
				},
			},
			DeltaRows: map[int64]int64{1001: 10, 1002: 20},
		},
	}

	for _, tc := range []struct {
		name           string
		destPartitions []*festruct.TGetMetaPartitionMeta
	}{
		{
			name: "formal_first",
			destPartitions: []*festruct.TGetMetaPartitionMeta{
				makeTestThriftPartition(20, "p", sameRange, &isFormal, destIndexId, tableName, []int64{2001, 2002}, destBeId, 9),
				makeTestThriftPartition(30, "tp", sameRange, &isTemp, destIndexId, tableName, []int64{3001, 3002}, destBeId, 9),
			},
		},
		{
			name: "temp_first",
			destPartitions: []*festruct.TGetMetaPartitionMeta{
				makeTestThriftPartition(30, "tp", sameRange, &isTemp, destIndexId, tableName, []int64{3001, 3002}, destBeId, 9),
				makeTestThriftPartition(20, "p", sameRange, &isFormal, destIndexId, tableName, []int64{2001, 2002}, destBeId, 9),
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, srcFe := buildTestThriftMeta(t, "src-fe", srcDbId, srcTableId, tableName, srcBeId, srcFormalOnly)
			_, destFe := buildTestThriftMeta(t, "dest-fe", destDbId, destTableId, tableName, destBeId, tc.destPartitions)
			beRpc := &fakePartitionRoutingBeRpc{}

			job := newRoutingTestIngestJob(t, srcFe, destFe, beRpc, srcTableId, destTableId, tableName, formalRecord)
			job.Run()
			require.NoError(t, job.Error())

			reqs := beRpc.Requests()
			require.Len(t, reqs, 2)
			gotTablets := make([]int64, 0, len(reqs))
			for _, req := range reqs {
				require.Equal(t, int64(20), req.GetPartitionId())
				gotTablets = append(gotTablets, req.GetLocalTabletId())
			}
			require.ElementsMatch(t, []int64{2001, 2002}, gotTablets)
		})
	}
}
