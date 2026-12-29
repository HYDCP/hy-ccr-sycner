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

package rpc

import (
	"bytes"
	"context"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/cloudwego/kitex/client/callopt"
	"github.com/selectdb/ccr_syncer/pkg/ccr/base"
	festruct "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/frontendservice"
	feservice "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/frontendservice/frontendservice"
	tstatus "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/status"
	festruct_types "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/types"
	"github.com/selectdb/ccr_syncer/pkg/utils"
)

func hookSnapshotGZIPCounters(t *testing.T) (compressCalls, decompressCalls *atomic.Int64) {
	t.Helper()
	origCompress := snapshotGZIPCompress
	origDecompress := snapshotGZIPDecompress
	compressCalls = &atomic.Int64{}
	decompressCalls = &atomic.Int64{}
	snapshotGZIPCompress = func(data []byte) ([]byte, error) {
		compressCalls.Add(1)
		return origCompress(data)
	}
	snapshotGZIPDecompress = func(data []byte) ([]byte, error) {
		decompressCalls.Add(1)
		return origDecompress(data)
	}
	t.Cleanup(func() {
		snapshotGZIPCompress = origCompress
		snapshotGZIPDecompress = origDecompress
	})
	return compressCalls, decompressCalls
}

func TestValidateCompressedSnapshotData(t *testing.T) {
	gzEmpty, err := utils.GZIPCompress([]byte{})
	if err != nil {
		t.Fatalf("compress empty: %v", err)
	}
	if err := ValidateCompressedSnapshotData(gzEmpty, "meta"); err != nil {
		t.Fatalf("expected valid empty gzip stream, got: %v", err)
	}

	gzData, err := utils.GZIPCompress([]byte("snapshot-meta-payload"))
	if err != nil {
		t.Fatalf("compress data: %v", err)
	}
	if err := ValidateCompressedSnapshotData(gzData, "meta"); err != nil {
		t.Fatalf("expected valid gzip stream, got: %v", err)
	}

	for name, bad := range map[string][]byte{
		"nil":       nil,
		"empty":     {},
		"too_short": {0x1f, 0x8b, 0x08},
		"not_gzip":  bytes.Repeat([]byte("plain-text-meta"), 4),
	} {
		if err := ValidateCompressedSnapshotData(bad, "meta"); err == nil {
			t.Fatalf("case %s: expected validation error, got nil", name)
		}
	}
}

func TestSnapshotPayloadPassThroughCompressedMetaAndRetryReuse(t *testing.T) {
	rawMeta := bytes.Repeat([]byte("table-meta-chunk-0123456789abcdef"), 4096)
	rawJobInfo := []byte(`{"name":"snap_1","backup_objects":{"t1":{"id":1001}}}`)
	modifiedJobInfo := []byte(`{"name":"snap_1","backup_objects":{"t1":{"id":1001}},"extra_info":{"token":"tok"}}`)

	gzMeta, err := utils.GZIPCompress(rawMeta)
	if err != nil {
		t.Fatalf("compress meta: %v", err)
	}
	gzJobInfo, err := utils.GZIPCompress(rawJobInfo)
	if err != nil {
		t.Fatalf("compress jobInfo: %v", err)
	}

	compressCalls, decompressCalls := hookSnapshotGZIPCounters(t)

	payload := NewSnapshotPayload(gzMeta, true, gzJobInfo, true)
	gotJobInfo, err := payload.UncompressedJobInfo()
	if err != nil {
		t.Fatalf("UncompressedJobInfo: %v", err)
	}
	if !bytes.Equal(gotJobInfo, rawJobInfo) {
		t.Fatalf("uncompressed jobInfo mismatch")
	}

	// AddExtraInfo updates only JobInfo; Meta stays in original compressed form.
	payload.SetJobInfo(modifiedJobInfo, false)

	var firstMeta, firstJobInfo []byte
	for attempt := 0; attempt < 5; attempt++ {
		meta, jobInfo, err := payload.Prepare(true)
		if err != nil {
			t.Fatalf("attempt %d Prepare(true): %v", attempt, err)
		}
		if attempt == 0 {
			firstMeta = meta
			firstJobInfo = jobInfo
		} else {
			if &meta[0] != &firstMeta[0] {
				t.Fatalf("attempt %d reallocated Meta slice", attempt)
			}
			if &jobInfo[0] != &firstJobInfo[0] {
				t.Fatalf("attempt %d reallocated JobInfo slice", attempt)
			}
		}
		if &meta[0] != &gzMeta[0] {
			t.Fatalf("attempt %d did not pass through original compressed Meta slice", attempt)
		}
	}

	if compressCalls.Load() != 1 {
		t.Fatalf("expected exactly 1 gzip compress (JobInfo only), got %d", compressCalls.Load())
	}
	if decompressCalls.Load() != 1 {
		t.Fatalf("expected exactly 1 gzip decompress (JobInfo only), got %d", decompressCalls.Load())
	}

	stats := payload.Stats()
	if stats.MetaCompressCount != 0 || stats.MetaDecompressCount != 0 {
		t.Fatalf("expected zero Meta compress/decompress, got %+v", stats)
	}
	if stats.JobInfoDecompressCount != 1 || stats.JobInfoCompressCount != 1 {
		t.Fatalf("expected 1 JobInfo decompress and 1 compress, got %+v", stats)
	}

	// Verify wire bytes decompress to byte-for-byte original Meta and modified JobInfo.
	decMeta, err := utils.GZIPDecompress(firstMeta)
	if err != nil || !bytes.Equal(decMeta, rawMeta) {
		t.Fatalf("decompressed meta mismatch, err=%v", err)
	}
	decJobInfo, err := utils.GZIPDecompress(firstJobInfo)
	if err != nil || !bytes.Equal(decJobInfo, modifiedJobInfo) {
		t.Fatalf("decompressed jobInfo mismatch, err=%v", err)
	}

	payload.Reset()
	if metaLen, metaComp := payload.MetaInfo(); metaLen != 0 || metaComp {
		t.Fatalf("expected cleared Meta after Reset, got len=%d comp=%v", metaLen, metaComp)
	}
	if jobLen, jobComp := payload.JobInfoInfo(); jobLen != 0 || jobComp {
		t.Fatalf("expected cleared JobInfo after Reset, got len=%d comp=%v", jobLen, jobComp)
	}
}

func TestSnapshotPayloadCrossMatrixAndDynamicToggle(t *testing.T) {
	rawMeta := bytes.Repeat([]byte("snapshot-meta-body-"), 1024)
	rawJobInfo := []byte(`{"name":"snap","extra_info":{"v":1}}`)
	updatedJobInfo := []byte(`{"name":"snap","extra_info":{"v":2}}`)

	gzMeta, err := utils.GZIPCompress(rawMeta)
	if err != nil {
		t.Fatalf("compress meta: %v", err)
	}

	cases := []struct {
		name               string
		srcMetaCompressed  bool
		destCompress       bool
		wantMetaCompress   uint64
		wantMetaDecompress uint64
		wantJobCompress    uint64
		wantJobDecompress  uint64
	}{
		{
			name:               "src_compressed_dest_compressed",
			srcMetaCompressed:  true,
			destCompress:       true,
			wantMetaCompress:   0,
			wantMetaDecompress: 0,
			wantJobCompress:    1,
			wantJobDecompress:  0,
		},
		{
			name:               "src_compressed_dest_uncompressed",
			srcMetaCompressed:  true,
			destCompress:       false,
			wantMetaCompress:   0,
			wantMetaDecompress: 1,
			wantJobCompress:    0,
			wantJobDecompress:  0,
		},
		{
			name:               "src_uncompressed_dest_compressed",
			srcMetaCompressed:  false,
			destCompress:       true,
			wantMetaCompress:   1,
			wantMetaDecompress: 0,
			wantJobCompress:    1,
			wantJobDecompress:  0,
		},
		{
			name:               "src_uncompressed_dest_uncompressed",
			srcMetaCompressed:  false,
			destCompress:       false,
			wantMetaCompress:   0,
			wantMetaDecompress: 0,
			wantJobCompress:    0,
			wantJobDecompress:  0,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			initMeta := rawMeta
			if tc.srcMetaCompressed {
				initMeta = gzMeta
			}
			payload := NewSnapshotPayload(initMeta, tc.srcMetaCompressed, rawJobInfo, false)

			var lastMeta, lastJobInfo []byte
			for i := 0; i < 4; i++ {
				meta, jobInfo, err := payload.Prepare(tc.destCompress)
				if err != nil {
					t.Fatalf("Prepare(%v) attempt %d: %v", tc.destCompress, i, err)
				}
				lastMeta, lastJobInfo = meta, jobInfo
			}

			stats := payload.Stats()
			if stats.MetaCompressCount != tc.wantMetaCompress ||
				stats.MetaDecompressCount != tc.wantMetaDecompress ||
				stats.JobInfoCompressCount != tc.wantJobCompress ||
				stats.JobInfoDecompressCount != tc.wantJobDecompress {
				t.Fatalf("unexpected stats: got %+v, want meta(%d,%d) job(%d,%d)",
					stats, tc.wantMetaCompress, tc.wantMetaDecompress, tc.wantJobCompress, tc.wantJobDecompress)
			}

			verifyBytes := func(got []byte, want []byte, compressed bool, label string) {
				t.Helper()
				if compressed {
					var err error
					got, err = utils.GZIPDecompress(got)
					if err != nil {
						t.Fatalf("decompress %s: %v", label, err)
					}
				}
				if !bytes.Equal(got, want) {
					t.Fatalf("%s content mismatch", label)
				}
			}
			verifyBytes(lastMeta, rawMeta, tc.destCompress, "meta")
			verifyBytes(lastJobInfo, rawJobInfo, tc.destCompress, "jobInfo")

			// Dynamically toggle destination compression twice and verify lossless round-trip.
			toggled := !tc.destCompress
			meta1, job1, err := payload.Prepare(toggled)
			if err != nil {
				t.Fatalf("toggle Prepare(%v): %v", toggled, err)
			}
			verifyBytes(meta1, rawMeta, toggled, "toggled meta")
			verifyBytes(job1, rawJobInfo, toggled, "toggled jobInfo")

			// Second call in the toggled mode must hit cache with zero conversions.
			statsBefore := payload.Stats()
			meta2, job2, err := payload.Prepare(toggled)
			if err != nil {
				t.Fatalf("repeat toggled Prepare(%v): %v", toggled, err)
			}
			if payload.Stats() != statsBefore {
				t.Fatalf("repeat toggled Prepare performed unexpected conversion: before=%+v after=%+v", statsBefore, payload.Stats())
			}
			if len(meta1) > 0 && &meta1[0] != &meta2[0] {
				t.Fatalf("repeat toggled Prepare reallocated meta")
			}
			if len(job1) > 0 && &job1[0] != &job2[0] {
				t.Fatalf("repeat toggled Prepare reallocated jobInfo")
			}

			// Updating ExtraInfo replaces only JobInfo; Meta compression count must not change.
			payload.SetJobInfo(updatedJobInfo, false)
			statsBeforeUpdate := payload.Stats()
			metaUpd, jobUpd, err := payload.Prepare(true)
			if err != nil {
				t.Fatalf("Prepare(true) after SetJobInfo: %v", err)
			}
			verifyBytes(metaUpd, rawMeta, true, "updated meta")
			verifyBytes(jobUpd, updatedJobInfo, true, "updated jobInfo")
			statsAfterUpdate := payload.Stats()
			if statsAfterUpdate.JobInfoCompressCount != statsBeforeUpdate.JobInfoCompressCount+1 {
				t.Fatalf("expected 1 JobInfo compression after update, before=%+v after=%+v", statsBeforeUpdate, statsAfterUpdate)
			}
			if toggled && statsAfterUpdate.MetaCompressCount != statsBeforeUpdate.MetaCompressCount {
				t.Fatalf("expected Meta not to re-compress when already compressed, before=%+v after=%+v", statsBeforeUpdate, statsAfterUpdate)
			}
		})
	}
}

type fakeThriftFrontendClient struct {
	feservice.Client
	onRestore func(req *festruct.TRestoreSnapshotRequest) (*festruct.TRestoreSnapshotResult_, error)
}

func (f *fakeThriftFrontendClient) RestoreSnapshot(ctx context.Context, req *festruct.TRestoreSnapshotRequest, opts ...callopt.Option) (*festruct.TRestoreSnapshotResult_, error) {
	return f.onRestore(req)
}

func TestFeRpcRestoreSnapshotReusesPayloadAcrossMasterRedirect(t *testing.T) {
	rawMeta := bytes.Repeat([]byte("redirect-meta-block-"), 2048)
	rawJobInfo := []byte(`{"name":"snap_redirect","extra_info":{"k":"v"}}`)
	gzMeta, err := utils.GZIPCompress(rawMeta)
	if err != nil {
		t.Fatalf("compress meta: %v", err)
	}

	t.Run("with_payload_pass_through_and_redirect", func(t *testing.T) {
		compressCalls, decompressCalls := hookSnapshotGZIPCounters(t)

		var followerReq, masterReq *festruct.TRestoreSnapshotRequest
		follower := &singleFeClient{
			addr: "follower:9020",
			client: &fakeThriftFrontendClient{
				onRestore: func(req *festruct.TRestoreSnapshotRequest) (*festruct.TRestoreSnapshotResult_, error) {
					followerReq = req
					return &festruct.TRestoreSnapshotResult_{
						Status:        &tstatus.TStatus{StatusCode: tstatus.TStatusCode_NOT_MASTER},
						MasterAddress: &festruct_types.TNetworkAddress{Hostname: "master", Port: 9020},
					}, nil
				},
			},
		}
		master := &singleFeClient{
			addr: "master:9020",
			client: &fakeThriftFrontendClient{
				onRestore: func(req *festruct.TRestoreSnapshotRequest) (*festruct.TRestoreSnapshotResult_, error) {
					masterReq = req
					return &festruct.TRestoreSnapshotResult_{
						Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
					}, nil
				},
			},
		}
		feRpc := newTestFeRpc(follower, master)

		payload := NewSnapshotPayload(gzMeta, true, rawJobInfo, false)
		req := &RestoreSnapshotRequest{
			SnapshotName: "restore_1",
			Payload:      payload,
			Compress:     true,
		}
		resp, err := feRpc.RestoreSnapshot(&base.Spec{Database: "db"}, req)
		if err != nil {
			t.Fatalf("RestoreSnapshot: %v", err)
		}
		if resp.GetStatus().GetStatusCode() != tstatus.TStatusCode_OK {
			t.Fatalf("expected OK, got %v", resp.GetStatus())
		}
		if compressCalls.Load() != 1 || decompressCalls.Load() != 0 {
			t.Fatalf("expected 1 compress (JobInfo) and 0 decompress across redirect, got compress=%d decompress=%d",
				compressCalls.Load(), decompressCalls.Load())
		}
		if followerReq == nil || masterReq == nil {
			t.Fatalf("expected both follower and master to be called")
		}
		if !followerReq.GetCompressed() || !masterReq.GetCompressed() {
			t.Fatalf("expected Compressed=true on both RPCs")
		}
		if &followerReq.Meta[0] != &gzMeta[0] || &masterReq.Meta[0] != &gzMeta[0] {
			t.Fatalf("expected original compressed Meta passed through to both follower and master")
		}
		if &followerReq.JobInfo[0] != &masterReq.JobInfo[0] {
			t.Fatalf("expected cached compressed JobInfo reused across master redirect")
		}
	})

	t.Run("legacy_caller_without_payload_caches_across_redirect", func(t *testing.T) {
		compressCalls, decompressCalls := hookSnapshotGZIPCounters(t)

		var followerReq, masterReq *festruct.TRestoreSnapshotRequest
		follower := &singleFeClient{
			addr: "follower:9020",
			client: &fakeThriftFrontendClient{
				onRestore: func(req *festruct.TRestoreSnapshotRequest) (*festruct.TRestoreSnapshotResult_, error) {
					followerReq = req
					return &festruct.TRestoreSnapshotResult_{
						Status:        &tstatus.TStatus{StatusCode: tstatus.TStatusCode_NOT_MASTER},
						MasterAddress: &festruct_types.TNetworkAddress{Hostname: "master", Port: 9020},
					}, nil
				},
			},
		}
		master := &singleFeClient{
			addr: "master:9020",
			client: &fakeThriftFrontendClient{
				onRestore: func(req *festruct.TRestoreSnapshotRequest) (*festruct.TRestoreSnapshotResult_, error) {
					masterReq = req
					return &festruct.TRestoreSnapshotResult_{
						Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
					}, nil
				},
			},
		}
		feRpc := newTestFeRpc(follower, master)

		req := &RestoreSnapshotRequest{
			SnapshotName: "restore_legacy",
			SnapshotResult: &festruct.TGetSnapshotResult_{
				Meta:    rawMeta,
				JobInfo: rawJobInfo,
			},
			Compress: true,
		}
		resp, err := feRpc.RestoreSnapshot(&base.Spec{Database: "db"}, req)
		if err != nil {
			t.Fatalf("RestoreSnapshot legacy: %v", err)
		}
		if resp.GetStatus().GetStatusCode() != tstatus.TStatusCode_OK {
			t.Fatalf("expected OK, got %v", resp.GetStatus())
		}
		// Only 2 compress calls total (1 Meta + 1 JobInfo) across follower + master attempts.
		if compressCalls.Load() != 2 || decompressCalls.Load() != 0 {
			t.Fatalf("expected 2 compress calls total across redirect, got compress=%d decompress=%d",
				compressCalls.Load(), decompressCalls.Load())
		}
		if req.Payload != nil {
			t.Fatalf("expected caller's RestoreSnapshotRequest not to be mutated")
		}
		if &followerReq.Meta[0] != &masterReq.Meta[0] || &followerReq.JobInfo[0] != &masterReq.JobInfo[0] {
			t.Fatalf("expected prepared wire bytes reused across redirect")
		}
		decMeta, err := utils.GZIPDecompress(masterReq.Meta)
		if err != nil || !bytes.Equal(decMeta, rawMeta) {
			t.Fatalf("decompressed meta mismatch, err=%v", err)
		}
		decJobInfo, err := utils.GZIPDecompress(masterReq.JobInfo)
		if err != nil || !bytes.Equal(decJobInfo, rawJobInfo) {
			t.Fatalf("decompressed jobInfo mismatch, err=%v", err)
		}
	})
}

func TestSnapshotPayloadConcurrentPrepareNoRace(t *testing.T) {
	rawMeta := bytes.Repeat([]byte("concurrent-meta-"), 256)
	rawJobInfo := []byte(`{"name":"snap_race"}`)
	gzMeta, err := utils.GZIPCompress(rawMeta)
	if err != nil {
		t.Fatalf("compress meta: %v", err)
	}
	payload := NewSnapshotPayload(gzMeta, true, rawJobInfo, false)

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		compress := g%2 == 0
		wg.Add(1)
		go func(c bool) {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				meta, jobInfo, err := payload.Prepare(c)
				if err != nil {
					t.Errorf("Prepare(%v): %v", c, err)
					return
				}
				if c {
					if dm, err := utils.GZIPDecompress(meta); err != nil || !bytes.Equal(dm, rawMeta) {
						t.Errorf("compressed meta mismatch: %v", err)
						return
					}
					if dj, err := utils.GZIPDecompress(jobInfo); err != nil || !bytes.Equal(dj, rawJobInfo) {
						t.Errorf("compressed jobInfo mismatch: %v", err)
						return
					}
				} else {
					if !bytes.Equal(meta, rawMeta) || !bytes.Equal(jobInfo, rawJobInfo) {
						t.Errorf("uncompressed payload mismatch")
						return
					}
				}
				_, _ = payload.MetaInfo()
				_, _ = payload.JobInfoInfo()
				_ = payload.Stats()
			}
		}(compress)
	}
	wg.Wait()
}
