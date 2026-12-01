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
	"encoding/json"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/selectdb/ccr_syncer/pkg/ccr/base"
	"github.com/selectdb/ccr_syncer/pkg/rpc"
	festruct "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/frontendservice"
	tstatus "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/status"
	ttypes "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/types"
	"github.com/selectdb/ccr_syncer/pkg/storage"
	"github.com/selectdb/ccr_syncer/pkg/utils"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
)

func testTxnInsertSubTxnInfo(stid, tableId, tabletId int64) *festruct.TSubTxnInfo {
	return &festruct.TSubTxnInfo{
		SubTxnId:          utils.ThriftValueWrapper(stid),
		TableId:           utils.ThriftValueWrapper(tableId),
		TabletCommitInfos: []*ttypes.TTabletCommitInfo{{TabletId: tabletId, BackendId: 1}},
	}
}

func testSubTxnIds(subTxnInfos []*festruct.TSubTxnInfo) []int64 {
	ids := make([]int64, 0, len(subTxnInfos))
	for _, info := range subTxnInfos {
		ids = append(ids, info.GetSubTxnId())
	}
	return ids
}

// testTxnInsertCommitFeRpc records the txn insert commit request. The other
// methods of rpc.IFeRpc are not expected to be called.
type testTxnInsertCommitFeRpc struct {
	rpc.IFeRpc

	commits   int
	txnId     int64
	subTxnIds []int64
}

func (f *testTxnInsertCommitFeRpc) CommitTransactionForTxnInsert(_ *base.Spec, txnId int64, isTxnInsert bool,
	subTxnInfos []*festruct.TSubTxnInfo) (*festruct.TCommitTxnResult_, error) {
	f.commits++
	f.txnId = txnId
	f.subTxnIds = testSubTxnIds(subTxnInfos)
	if !isTxnInsert {
		return nil, fmt.Errorf("commit of a txn insert with isTxnInsert = false")
	}
	return &festruct.TCommitTxnResult_{Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}}, nil
}

// A syncer without the sub txn order fix may persist the CommitTransaction
// checkpoint of a non-pipeline txn insert with the sub txns out of order, and
// exit before the commit. After the upgrade, the recovery commits the sub txns
// from that checkpoint, so they must be sorted at the commit entry too.
func TestRecoverTxnInsertCommitCheckpointCommitsSubTxnsInOrder(t *testing.T) {
	const (
		jobName = "test_recover_txn_insert_commit"
		txnId   = int64(100)
	)

	ctrl := gomock.NewController(t)
	feRpc := &testTxnInsertCommitFeRpc{}
	rpcFactory := NewMockIRpcFactory(ctrl)
	rpcFactory.EXPECT().NewFeRpc(gomock.Any()).Return(feRpc, nil).Times(1)

	db, err := storage.NewSQLiteDB(filepath.Join(t.TempDir(), "ccr.db"))
	require.NoError(t, err)

	// The checkpoint as the old syncer persisted it: statement order is
	// 100, 103, 107, but the list is in map iteration order.
	oldCheckpoint, err := json.Marshal(map[string]any{
		"commit_seq":     int64(1000),
		"txn_id":         txnId,
		"dest_table_ids": []int64{20001, 20002},
		"is_txn_insert":  true,
		"source_stid":    []int64{500, 503, 507},
		"desc_stid":      []int64{100, 103, 107},
		"sub_txn_infos": []*festruct.TSubTxnInfo{
			testTxnInsertSubTxnInfo(107, 20001, 30007),
			testTxnInsertSubTxnInfo(100, 20001, 30000),
			testTxnInsertSubTxnInfo(103, 20002, 30003),
		},
		"label": "ccrj-test:1000",
	})
	require.NoError(t, err)

	progress := NewJobProgress(jobName, DBSync, db)
	progress.SyncState = DBIncrementalSync
	progress.SubSyncState = CommitTransaction
	progress.CommitSeq = 1000
	progress.PersistData = string(oldCheckpoint)

	job := &Job{
		Name:     jobName,
		SyncType: DBSync,
		factory:  NewFactory(rpcFactory, nil, nil, nil),
		progress: progress,
		db:       db,
		ctx:      context.Background(),
	}

	require.NoError(t, job.recoverIncrementalSync())
	require.Equal(t, 1, feRpc.commits)
	require.Equal(t, txnId, feRpc.txnId)
	require.Equal(t, []int64{100, 103, 107}, feRpc.subTxnIds)
	require.Equal(t, Done, job.progress.SubSyncState)
}
