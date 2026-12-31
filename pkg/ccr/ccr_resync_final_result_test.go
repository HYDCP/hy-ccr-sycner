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

// Unit tests of the helpers that decide when a commit waits for the final result of the continuity of its partitions,
// and what is synced again when that result is not known. The state tests of the commit are in
// ccr_resync_state_test.go.

import (
	"reflect"
	"testing"

	"github.com/selectdb/ccr_syncer/pkg/ccr/record"
	festruct "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/frontendservice"
	tstatus "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/status"
)

func TestCcrResyncNeedsFinalResult(t *testing.T) {
	sources := []*festruct.TCcrPartitionSource{ccrSource(1001, 11)}
	tests := []struct {
		name     string
		resyncOn bool
		sources  []*festruct.TCcrPartitionSource
		expect   bool
	}{
		{"resync on, with sources", true, sources, true},
		{"resync on, nil sources", true, nil, false},
		{"resync on, empty sources", true, []*festruct.TCcrPartitionSource{}, false},
		{"resync off, with sources", false, sources, false},
		{"resync off, nil sources", false, nil, false},
	}
	for _, test := range tests {
		withFlag(t, resyncNotContinuousPartitions, test.resyncOn)
		if got := ccrResyncNeedsFinalResult(test.sources); got != test.expect {
			t.Errorf("%s: expect %t, got %t", test.name, test.expect, got)
		}
	}
}

func TestCcrOnlyCommit(t *testing.T) {
	sources := []*festruct.TCcrPartitionSource{ccrSource(1001, 11)}
	for _, resyncOn := range []bool{true, false} {
		for _, skipWaiting := range []bool{true, false} {
			for _, withSources := range []bool{true, false} {
				withFlag(t, resyncNotContinuousPartitions, resyncOn)
				withFlag(t, &featureSkipWaitingTxnPublish, skipWaiting)
				var txnSources []*festruct.TCcrPartitionSource
				if withSources {
					txnSources = sources
				}
				// The final result is waited for whenever the FE can tell it, otherwise the feature decides.
				expect := skipWaiting && !(resyncOn && withSources)
				if got := ccrOnlyCommit(txnSources); got != expect {
					t.Errorf("resync %t, skip waiting %t, sources %t: expect %t, got %t",
						resyncOn, skipWaiting, withSources, expect, got)
				}
			}
		}
	}
}

func TestCcrSourcesToCommit(t *testing.T) {
	sources := []*festruct.TCcrPartitionSource{ccrSource(1001, 11)}
	if got := ccrSourcesToCommit(false, sources); !reflect.DeepEqual(got, sources) {
		t.Errorf("expect the sources, got %v", got)
	}
	// The FE does not track the partitions of a txn insert, so there is nothing to wait for or to sync again.
	if got := ccrSourcesToCommit(true, sources); got != nil {
		t.Errorf("expect no sources for a txn insert, got %v", got)
	}
}

func TestAllCcrSourcePartitions(t *testing.T) {
	sources := []*festruct.TCcrPartitionSource{
		ccrSource(3002, 12), ccrSource(3001, 11), ccrSource(3002, 12), ccrSource(3003, 13),
	}
	if got, expect := allCcrSourcePartitions(sources), []int64{3001, 3002, 3003}; !reflect.DeepEqual(got, expect) {
		t.Errorf("expect %v, got %v", expect, got)
	}
	// The sources are not changed.
	if got := sources[0].GetTargetPartitionId(); got != 3002 || len(sources) != 4 {
		t.Errorf("the sources were changed: %v", sources)
	}
	if got := allCcrSourcePartitions(nil); len(got) != 0 {
		t.Errorf("expect no partitions, got %v", got)
	}
}

func TestMergeCcrResync(t *testing.T) {
	full := &ccrResync{FullSyncInfo: "a reason"}
	tests := []struct {
		name   string
		a, b   *ccrResync
		expect *ccrResync
	}{
		{"nothing", nil, nil, nil},
		{"only the first", partialResync(3001), nil, partialResync(3001)},
		{"only the second", nil, partialResync(3001), partialResync(3001)},
		{"one table, sorted and without duplicates", partialResync(3002, 3001), partialResync(3003, 3001),
			partialResync(3001, 3002, 3003)},
		{"a full sync covers a partial one", full, partialResync(3001), full},
		{"a partial sync is covered by a full one", partialResync(3001), full, full},
	}
	for _, test := range tests {
		if got := mergeCcrResync(test.a, test.b); !reflect.DeepEqual(got, test.expect) {
			t.Errorf("%s: expect %+v, got %+v", test.name, test.expect, got)
		}
	}

	// The partitions of two tables are not one partial sync.
	other := &ccrResync{TableId: resyncSrcTableId + 1, DestPartitionIds: []int64{3101}}
	if got := mergeCcrResync(partialResync(3001), other); got == nil || got.FullSyncInfo == "" {
		t.Errorf("expect a full sync for two tables, got %+v", got)
	}

	// WholeTable resync merges with partition resync of the same table as WholeTable,
	// and falls back to full sync when combined with another table.
	whole := &ccrResync{TableId: resyncSrcTableId, WholeTable: true}
	if got := mergeCcrResync(whole, partialResync(3001)); !reflect.DeepEqual(got, whole) {
		t.Errorf("expect whole table resync %+v, got %+v", whole, got)
	}
	if got := mergeCcrResync(partialResync(3001), whole); !reflect.DeepEqual(got, whole) {
		t.Errorf("expect whole table resync %+v, got %+v", whole, got)
	}
	if got := mergeCcrResync(whole, other); got == nil || got.FullSyncInfo == "" {
		t.Errorf("expect full sync for whole table + other table, got %+v", got)
	}
	params, err := ccrResyncSnapshotParams(whole, "t1", func(int64) (string, error) {
		t.Fatalf("partitionName must not be called for WholeTable resync")
		return "", nil
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if params.TableId != resyncSrcTableId || params.TableName != "t1" || !params.Replace || len(params.Partitions) != 0 {
		t.Errorf("unexpected whole table snapshot params: %+v", params)
	}

	// The merged resyncs are not changed.
	a, b := partialResync(3002, 3001), partialResync(3003)
	mergeCcrResync(a, b)
	if !reflect.DeepEqual(a, partialResync(3002, 3001)) || !reflect.DeepEqual(b, partialResync(3003)) {
		t.Errorf("the merged resyncs were changed: %+v, %+v", a, b)
	}
}

func TestPlanCcrUnknownResultResync(t *testing.T) {
	j := &Job{SyncType: TableSync}
	sources := []*festruct.TCcrPartitionSource{ccrSource(3002, 4002), ccrSource(3001, 4001), ccrSource(3101, 4101)}
	tableRecords := []*record.TableRecord{ccrTableRecord(resyncSrcTableId, 4001, 4002), ccrTableRecord(1002, 4101)}
	plan := func(told []int64, sources []*festruct.TCcrPartitionSource, tableRecords []*record.TableRecord) *ccrResync {
		return j.planCcrUnknownResultResync(1, 2, "a test", told, sources, tableRecords)
	}

	withFlag(t, resyncNotContinuousPartitions, true)
	// All the partitions of the txn, sorted.
	if got, expect := plan(nil, sources[:2], tableRecords), partialResyncWithSrc(3001, 3002); !reflect.DeepEqual(got, expect) {
		t.Errorf("expect %+v, got %+v", expect, got)
	}
	// Together with those the FE told.
	if got, expect := plan([]int64{3002, 3001}, sources[:2], tableRecords), partialResyncWithSrc(3001, 3002); !reflect.DeepEqual(
		got, expect) {
		t.Errorf("expect %+v, got %+v", expect, got)
	}
	// The partitions of two source tables make a full sync.
	if got := plan(nil, sources, tableRecords); got == nil || got.FullSyncInfo == "" {
		t.Errorf("expect a full sync for two tables, got %+v", got)
	}
	// A partition that cannot be located makes a full sync too.
	if got := plan(nil, sources[:2], tableRecords[1:]); got == nil || got.FullSyncInfo == "" {
		t.Errorf("expect a full sync for a source partition not in the table records, got %+v", got)
	}
	// A txn without CCR sources needs no final result.
	if got := plan(nil, nil, tableRecords); got != nil {
		t.Errorf("expect no resync without sources, got %+v", got)
	}

	withFlag(t, resyncNotContinuousPartitions, false)
	if got := plan(nil, sources[:2], tableRecords); got != nil {
		t.Errorf("expect no resync when switched off, got %+v", got)
	}
}

func TestPlanCcrCommitResync(t *testing.T) {
	j := &Job{SyncType: TableSync}
	sources := []*festruct.TCcrPartitionSource{ccrSource(3002, 4002), ccrSource(3001, 4001)}
	tableRecords := []*record.TableRecord{ccrTableRecord(resyncSrcTableId, 4001, 4002)}
	plan := func(code tstatus.TStatusCode, told []int64, sources []*festruct.TCcrPartitionSource) *ccrResync {
		return j.planCcrCommitResync(1, 2, code, told, sources, tableRecords)
	}

	withFlag(t, resyncNotContinuousPartitions, true)
	// OK is the final result: the partitions the FE told, or none if it told none.
	if got := plan(tstatus.TStatusCode_OK, nil, sources); got != nil {
		t.Errorf("expect no resync for a continuous txn, got %+v", got)
	}
	if got, expect := plan(tstatus.TStatusCode_OK, []int64{3001}, sources), partialResyncWithSrc(3001); !reflect.DeepEqual(
		got, expect) {
		t.Errorf("expect %+v, got %+v", expect, got)
	}
	// PUBLISH_TIMEOUT is not, so all the partitions of the txn are synced again.
	for _, told := range [][]int64{nil, {3001}} {
		if got, expect := plan(tstatus.TStatusCode_PUBLISH_TIMEOUT, told, sources), partialResyncWithSrc(3001, 3002); !reflect.DeepEqual(
			got, expect) {
			t.Errorf("told %v: expect %+v, got %+v", told, expect, got)
		}
	}
	// Without CCR sources the FE tracks nothing.
	if got := plan(tstatus.TStatusCode_PUBLISH_TIMEOUT, nil, nil); got != nil {
		t.Errorf("expect no resync without sources, got %+v", got)
	}

	withFlag(t, resyncNotContinuousPartitions, false)
	for _, code := range []tstatus.TStatusCode{tstatus.TStatusCode_OK, tstatus.TStatusCode_PUBLISH_TIMEOUT} {
		if got := plan(code, []int64{3001}, sources); got != nil {
			t.Errorf("expect no resync when switched off, got %+v", got)
		}
	}
}
