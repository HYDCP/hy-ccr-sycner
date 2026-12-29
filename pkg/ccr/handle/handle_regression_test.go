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
package handle

import (
	"errors"
	"testing"

	"github.com/selectdb/ccr_syncer/pkg/ccr"
	"github.com/selectdb/ccr_syncer/pkg/ccr/base"
	"github.com/selectdb/ccr_syncer/pkg/ccr/record"
	fe "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/frontendservice"
	"github.com/stretchr/testify/require"
)

type handleTestSpec struct {
	base.Specer
	alterViewErr error
}

func (s *handleTestSpec) AlterViewDef(srcDatabase, viewName string, alterView *record.AlterView) error {
	return s.alterViewErr
}

type handleTestMeta struct {
	ccr.Metaer
	updateCalled bool
}

func (m *handleTestMeta) UpdatePartitions(tableId int64) error {
	m.updateCalled = true
	return errors.New("should not be called when destTableId == 0")
}

type handleTestMetaFactory struct {
	destMeta ccr.Metaer
}

func (f *handleTestMetaFactory) NewMeta(spec *base.Spec) ccr.Metaer {
	if f.destMeta != nil && spec.Database == "dest_db" {
		return f.destMeta
	}
	return ccr.NewMeta(spec)
}

func TestDummyHandle_EmbeddedTypeAndIsBinlogCommittedConsistent(t *testing.T) {
	require.True(t, ccr.IsJobHandleRegistered(fe.TBinlogType_DUMMY))

	// Compile-time assertion that DummyHandle embeds IdempotentJobHandle[*record.Dummy]
	h := &DummyHandle{}
	var _ IdempotentJobHandle[*record.Dummy] = h.IdempotentJobHandle

	require.True(t, h.IsIdempotent())

	directRes, err := h.IsBinlogCommitted(nil, nil)
	require.NoError(t, err)
	require.False(t, directRes, "DummyHandle.IsBinlogCommitted must return false so crashed DUMMY re-triggers full sync")

	seq := int64(501)
	typ := fe.TBinlogType_DUMMY
	data := ""
	binlog := &fe.TBinlog{CommitSeq: &seq, Type: &typ, Data: &data}

	registeredRes, err := ccr.IsBinlogCommitted(nil, binlog)
	require.NoError(t, err)
	require.Equal(t, directRes, registeredRes)
}

func TestAlterViewDefHandle_PropagatesNonUnknownColumnError(t *testing.T) {
	h := &AlterViewDefHandle{}
	j := &ccr.Job{
		SyncType: ccr.TableSync,
		Src:      base.Spec{Database: "src_db", Table: "v1"},
		Dest:     base.Spec{Database: "dest_db", Table: "v1"},
		IDest:    &handleTestSpec{alterViewErr: errors.New("network timeout")},
	}
	err := h.Handle(j, 201, &record.AlterView{TableId: 10, InlineViewDef: "SELECT 1"})
	require.Error(t, err)
	require.Contains(t, err.Error(), "network timeout")
}

func TestRenamePartitionHandle_DestTableIdZeroReturnsFalseNil(t *testing.T) {
	destMeta := &handleTestMeta{}
	factory := ccr.NewFactory(nil, &handleTestMetaFactory{destMeta: destMeta}, base.NewSpecerFactory(), ccr.DefaultThriftMetaFactory)
	jobJson := `{"name":"rp_unit","sync_type":1,"src":{"database":"src_db","table":"t1"},"dest":{"database":"dest_db","table":"t1","table_id":0}}`
	j, err := ccr.NewJobFromJson(jobJson, nil, factory)
	require.NoError(t, err)

	h := &RenamePartitionHandle{}
	committed, err := h.IsBinlogCommitted(j, &record.RenamePartition{
		TableId:          99,
		PartitionId:      501,
		OldPartitionName: "p1",
		NewPartitionName: "p2",
	})
	require.NoError(t, err)
	require.False(t, committed)
	require.False(t, destMeta.updateCalled)
}
