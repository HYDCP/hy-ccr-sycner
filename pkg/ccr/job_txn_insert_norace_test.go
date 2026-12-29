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
// end-to-end Ingest tests only run without -race.

package ccr

import (
	"context"
	"testing"

	"github.com/selectdb/ccr_syncer/pkg/ccr/record"
	"github.com/stretchr/testify/require"
)

func TestPipelineTxnInsertOrderedCommitAndSubTxnIdIngest(t *testing.T) {
	for round := 0; round < 100; round++ {
		stub := &txnInsertStubRpc{}
		job, _ := newTxnInsertTestJob(t, stub)

		ctx := &TxnContext{
			CommitSeq:    101,
			TxnId:        9999,
			IsTxnInsert:  true,
			SourceStids:  []int64{1001, 1002, 1003},
			DestStids:    []int64{2001, 2002, 2003},
			DestTableIds: []int64{21},
			TableRecords: []*record.TableRecord{{
				Id:       11,
				IndexIds: []int64{1001},
				PartitionRecords: []record.PartitionRecord{
					{Id: 111, Range: "[0,10)", Version: 7, Stid: 1003},
					{Id: 111, Range: "[0,10)", Version: 5, Stid: 1001},
					{Id: 111, Range: "[0,10)", Version: 6, Stid: 1002},
				},
			}},
		}

		ingestJob, err := job.prepareIngestJob(ctx)
		require.NoError(t, err)
		ingestJob.Ingest(context.Background())
		require.NoError(t, ingestJob.Error())
		ctx.SubTxnInfos = ingestJob.GetSubTxnInfos()

		resync, err := job.commitTxn(ctx)
		require.NoError(t, err)
		require.Nil(t, resync)

		require.ElementsMatch(t, []int64{2001, 2002, 2003}, stub.ingestedTxnIds)
		require.Equal(t, 1, stub.committedTxns)
		require.Equal(t, []int64{2001, 2002, 2003}, stub.committedSubIds, "round %d", round)
	}
}
