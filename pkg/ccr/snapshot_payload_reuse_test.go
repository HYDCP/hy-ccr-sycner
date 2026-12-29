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
	"bytes"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/selectdb/ccr_syncer/pkg/ccr/base"
	"github.com/selectdb/ccr_syncer/pkg/ccr/record"
	"github.com/selectdb/ccr_syncer/pkg/rpc"
	festruct "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/frontendservice"
	tstatus "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/status"
	"github.com/selectdb/ccr_syncer/pkg/storage"
	"github.com/selectdb/ccr_syncer/pkg/utils"
	"github.com/selectdb/ccr_syncer/pkg/xerror"
)

type snapReuseDB struct {
	storage.DB
	mu       sync.Mutex
	progress map[string]string
}

func newSnapReuseDB() *snapReuseDB {
	return &snapReuseDB{progress: make(map[string]string)}
}

func (d *snapReuseDB) UpdateProgress(jobName string, progress string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.progress[jobName] = progress
	return nil
}

func (d *snapReuseDB) GetProgress(jobName string) (string, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.progress[jobName], nil
}

type snapReuseSpecer struct {
	base.Specer
	mu                        sync.Mutex
	enableRestoreCompress     bool
	checkRestoreFn            func(label string) (bool, error)
	signatureMismatchTable    string
	cancelRestoreCalls        int
	createSnapshotCalls       int
	checkBackupFinishedResult bool
}

func (s *snapReuseSpecer) GetValidBackupJob(string) (string, error)  { return "", nil }
func (s *snapReuseSpecer) GetValidRestoreJob(string) (string, error) { return "", nil }
func (s *snapReuseSpecer) CheckBackupFinished(string) (bool, error) {
	return s.checkBackupFinishedResult, nil
}
func (s *snapReuseSpecer) CreateSnapshot(string, []string) error {
	s.mu.Lock()
	s.createSnapshotCalls++
	s.mu.Unlock()
	return nil
}
func (s *snapReuseSpecer) IsEnableRestoreSnapshotCompression() (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.enableRestoreCompress, nil
}
func (s *snapReuseSpecer) SetEnableRestoreSnapshotCompression(enable bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.enableRestoreCompress = enable
}
func (s *snapReuseSpecer) CheckRestoreFinished(label string) (bool, error) {
	if s.checkRestoreFn != nil {
		return s.checkRestoreFn(label)
	}
	return true, nil
}
func (s *snapReuseSpecer) CancelRestoreIfExists(string) error {
	s.mu.Lock()
	s.cancelRestoreCalls++
	s.mu.Unlock()
	return nil
}
func (s *snapReuseSpecer) GetRestoreSignatureNotMatchedTableOrView(string) (string, bool, error) {
	return s.signatureMismatchTable, true, nil
}

type snapReuseMeta struct {
	Metaer
	tables   map[int64]*TableMeta
	token    string
	backends []*base.Backend
}

func (m *snapReuseMeta) GetTables() (map[int64]*TableMeta, error) {
	return m.tables, nil
}
func (m *snapReuseMeta) GetMasterToken(rpc.IRpcFactory) (string, error) {
	return m.token, nil
}
func (m *snapReuseMeta) GetBackends() ([]*base.Backend, error) {
	return m.backends, nil
}
func (m *snapReuseMeta) ClearTablesCache() {}
func (m *snapReuseMeta) GetTableId(name string) (int64, error) {
	for id, tbl := range m.tables {
		if tbl.Name == name {
			return id, nil
		}
	}
	return 0, xerror.Errorf(xerror.Meta, "table %s not found", name)
}

type capturedRestoreWire struct {
	meta       []byte
	jobInfo    []byte
	compressed bool
	tableRefs  []*festruct.TTableRef
	payload    *rpc.SnapshotPayload
}

type snapReuseFeRpc struct {
	rpc.IFeRpc
	onGetSnapshot func(snapshotName string, compress bool) (*festruct.TGetSnapshotResult_, error)
	onRestore     func(req *rpc.RestoreSnapshotRequest) (*festruct.TRestoreSnapshotResult_, error)
}

func (f *snapReuseFeRpc) LockBinlog(*base.Spec, string, int64, int64) (*festruct.TLockBinlogResult_, error) {
	return &festruct.TLockBinlogResult_{
		Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
	}, nil
}

func (f *snapReuseFeRpc) GetSnapshot(spec *base.Spec, labelName string, compress bool) (*festruct.TGetSnapshotResult_, error) {
	return f.onGetSnapshot(labelName, compress)
}

func (f *snapReuseFeRpc) RestoreSnapshot(spec *base.Spec, req *rpc.RestoreSnapshotRequest) (*festruct.TRestoreSnapshotResult_, error) {
	return f.onRestore(req)
}

type snapReuseRpcFactory struct {
	fe rpc.IFeRpc
}

func (f *snapReuseRpcFactory) NewFeRpc(*base.Spec) (rpc.IFeRpc, error) { return f.fe, nil }
func (f *snapReuseRpcFactory) NewBeRpc(*base.Backend) (rpc.IBeRpc, error) {
	panic("unexpected NewBeRpc")
}

func buildFullSyncSnapshotResp(t *testing.T, snapName string, commitSeq int64, rawMeta []byte, compressed bool, expiredAt int64) (*festruct.TGetSnapshotResult_, []byte) {
	t.Helper()
	jobInfoObj := map[string]any{
		"name":   snapName,
		"db":     "src_db",
		"db_id":  1,
		"status": "OK",
		"backup_objects": map[string]any{
			"t1": map[string]any{
				"id":         1001,
				"partitions": map[string]any{"p1": map[string]any{"id": 2001}},
			},
		},
		"new_backup_objects": map[string]any{
			"views": []any{},
		},
		"table_commit_seq_map": map[string]int64{
			"1001": commitSeq,
		},
	}
	rawJobInfo, err := json.Marshal(jobInfoObj)
	if err != nil {
		t.Fatalf("marshal jobInfo: %v", err)
	}

	metaWire := rawMeta
	jobInfoWire := rawJobInfo
	if compressed {
		metaWire, err = utils.GZIPCompress(rawMeta)
		if err != nil {
			t.Fatalf("gzip compress meta: %v", err)
		}
		jobInfoWire, err = utils.GZIPCompress(rawJobInfo)
		if err != nil {
			t.Fatalf("gzip compress jobInfo: %v", err)
		}
	}

	resp := festruct.NewTGetSnapshotResult_()
	resp.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}
	resp.Meta = metaWire
	resp.JobInfo = jobInfoWire
	resp.Compressed = &compressed
	resp.CommitSeq = &commitSeq
	if expiredAt > 0 {
		resp.ExpiredAt = &expiredAt
	}
	return resp, rawJobInfo
}

func newFullSyncPayloadTestJob(t *testing.T, fe rpc.IFeRpc, srcSpec, destSpec *snapReuseSpecer) *Job {
	t.Helper()
	db := newSnapReuseDB()
	factory := NewFactory(&snapReuseRpcFactory{fe: fe}, nil, nil, nil)

	srcMeta := &snapReuseMeta{
		tables: map[int64]*TableMeta{
			1001: {Id: 1001, Name: "t1", Type: record.TableTypeOlap},
		},
		token: "test-master-token",
		backends: []*base.Backend{
			{Id: 10, Host: "127.0.0.1", HttpPort: 8040},
		},
	}
	destMeta := &snapReuseMeta{
		tables: map[int64]*TableMeta{
			3001: {Id: 3001, Name: "t1", Type: record.TableTypeOlap},
		},
	}

	job := &Job{
		Name:           "test_snapshot_payload_reuse",
		SyncType:       DBSync,
		Src:            base.Spec{Frontend: base.Frontend{Host: "127.0.0.1", ThriftPort: "9020"}, Database: "src_db", DbId: 1},
		ISrc:           srcSpec,
		srcMeta:        srcMeta,
		Dest:           base.Spec{Frontend: base.Frontend{Host: "127.0.0.2", ThriftPort: "9020"}, Database: "dest_db", DbId: 2},
		IDest:          destSpec,
		destMeta:       destMeta,
		factory:        factory,
		db:             db,
		ReplicationNum: -1,
	}
	job.progress = NewJobProgress(job.Name, job.SyncType, db)
	job.progress.isDeleted = &job.isDeleted
	job.progress.SyncState = DBFullSync
	job.progress.SubSyncState = GetSnapshotInfo
	job.progress.PersistData = "snap_init"
	return job
}

func decodeAndVerifyRestorePayload(t *testing.T, got capturedRestoreWire, wantRawMeta []byte, wantToken string, wantSnapName string) {
	t.Helper()
	metaBytes := got.meta
	jobInfoBytes := got.jobInfo
	if got.compressed {
		var err error
		metaBytes, err = utils.GZIPDecompress(metaBytes)
		if err != nil {
			t.Fatalf("decompress wire meta: %v", err)
		}
		jobInfoBytes, err = utils.GZIPDecompress(jobInfoBytes)
		if err != nil {
			t.Fatalf("decompress wire jobInfo: %v", err)
		}
	}
	if !bytes.Equal(metaBytes, wantRawMeta) {
		t.Fatalf("wire meta mismatch")
	}
	var parsed map[string]any
	if err := json.Unmarshal(jobInfoBytes, &parsed); err != nil {
		t.Fatalf("unmarshal wire jobInfo: %v", err)
	}
	if parsed["name"] != wantSnapName {
		t.Fatalf("wire jobInfo name = %v, want %s", parsed["name"], wantSnapName)
	}
	extra, ok := parsed["extra_info"].(map[string]any)
	if !ok || extra["token"] != wantToken {
		t.Fatalf("wire jobInfo extra_info = %v, want token %s", parsed["extra_info"], wantToken)
	}
}

func TestFullSyncRestoreSnapshotRetryReusesPayloadCrossMatrix(t *testing.T) {
	origEnableSrc := featureEnableSnapshotCompress
	origEnableDest := featureCompressedSnapshot
	origReuse := featureReuseRunningBackupRestoreJob
	t.Cleanup(func() {
		featureEnableSnapshotCompress = origEnableSrc
		featureCompressedSnapshot = origEnableDest
		featureReuseRunningBackupRestoreJob = origReuse
	})
	featureEnableSnapshotCompress = true
	featureCompressedSnapshot = true
	featureReuseRunningBackupRestoreJob = false

	rawMeta := bytes.Repeat([]byte("fullsync-meta-payload-0123456789"), 2048)

	cases := []struct {
		name               string
		srcCompressed      bool
		destCompress       bool
		wantMetaCompress   uint64
		wantMetaDecompress uint64
		wantJobCompress    uint64
		wantJobDecompress  uint64
	}{
		{
			name:               "src_compressed_dest_compressed",
			srcCompressed:      true,
			destCompress:       true,
			wantMetaCompress:   0,
			wantMetaDecompress: 0,
			wantJobCompress:    1,
			wantJobDecompress:  1,
		},
		{
			name:               "src_compressed_dest_uncompressed",
			srcCompressed:      true,
			destCompress:       false,
			wantMetaCompress:   0,
			wantMetaDecompress: 1,
			wantJobCompress:    0,
			wantJobDecompress:  1,
		},
		{
			name:               "src_uncompressed_dest_compressed",
			srcCompressed:      false,
			destCompress:       true,
			wantMetaCompress:   1,
			wantMetaDecompress: 0,
			wantJobCompress:    1,
			wantJobDecompress:  0,
		},
		{
			name:               "src_uncompressed_dest_uncompressed",
			srcCompressed:      false,
			destCompress:       false,
			wantMetaCompress:   0,
			wantMetaDecompress: 0,
			wantJobCompress:    0,
			wantJobDecompress:  0,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var captured []capturedRestoreWire
			restoreAttempt := 0
			waitAttempt := 0

			srcSpec := &snapReuseSpecer{checkBackupFinishedResult: true}
			destSpec := &snapReuseSpecer{
				enableRestoreCompress: tc.destCompress,
				checkRestoreFn: func(string) (bool, error) {
					waitAttempt++
					if waitAttempt == 1 {
						// Force WaitRestoreDone -> RestoreSnapshot retry on the same snapshot.
						return false, xerror.New(xerror.Normal, "transient restore failure")
					}
					return true, nil
				},
			}

			fe := &snapReuseFeRpc{
				onGetSnapshot: func(snapshotName string, compress bool) (*festruct.TGetSnapshotResult_, error) {
					resp, _ := buildFullSyncSnapshotResp(t, "snap_init", 101, rawMeta, tc.srcCompressed, 0)
					return resp, nil
				},
				onRestore: func(req *rpc.RestoreSnapshotRequest) (*festruct.TRestoreSnapshotResult_, error) {
					restoreAttempt++
					meta, jobInfo, err := req.PreparePayload()
					if err != nil {
						return nil, err
					}
					captured = append(captured, capturedRestoreWire{
						meta:       meta,
						jobInfo:    jobInfo,
						compressed: req.Compress,
						tableRefs:  req.TableRefs,
						payload:    req.Payload,
					})
					if restoreAttempt <= 3 {
						// Simulate 3 transient RPC errors on RestoreSnapshot.
						return nil, xerror.Errorf(xerror.RPC, "transient rpc failure #%d", restoreAttempt)
					}
					resp := festruct.NewTRestoreSnapshotResult_()
					resp.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}
					return resp, nil
				},
			}

			job := newFullSyncPayloadTestJob(t, fe, srcSpec, destSpec)

			// Step 1: GetSnapshotInfo -> AddExtraInfo -> RestoreSnapshot (attempt 1 fails).
			if err := job.fullSyncWithPermit(); err == nil {
				t.Fatalf("expected attempt 1 transient error")
			}
			// Attempts 2 & 3 fail in RestoreSnapshot.
			if err := job.fullSyncWithPermit(); err == nil {
				t.Fatalf("expected attempt 2 transient error")
			}
			if err := job.fullSyncWithPermit(); err == nil {
				t.Fatalf("expected attempt 3 transient error")
			}
			// Attempt 4 succeeds in RestoreSnapshot -> WaitRestoreDone.
			if err := job.fullSyncWithPermit(); err != nil {
				t.Fatalf("attempt 4 RestoreSnapshot unexpected error: %v", err)
			}
			if job.progress.SubSyncState != WaitRestoreDone {
				t.Fatalf("expected WaitRestoreDone, got %s", job.progress.SubSyncState)
			}
			// WaitRestoreDone attempt 1 fails -> jumps back to RestoreSnapshot on same inMemoryData.
			if err := job.fullSyncWithPermit(); err == nil {
				t.Fatalf("expected WaitRestoreDone transient error")
			}
			if job.progress.SubSyncState != RestoreSnapshot {
				t.Fatalf("expected fallback to RestoreSnapshot, got %s", job.progress.SubSyncState)
			}
			// Attempt 5 succeeds in RestoreSnapshot -> WaitRestoreDone.
			if err := job.fullSyncWithPermit(); err != nil {
				t.Fatalf("attempt 5 RestoreSnapshot unexpected error: %v", err)
			}
			// WaitRestoreDone attempt 2 finishes -> transitions to PersistRestoreInfo and releases payload.
			// Note: fullSyncWithPermit tail-calls fullSync after break; PersistRestoreInfo completes fullSync.
			if err := job.fullSyncWithPermit(); err != nil {
				t.Fatalf("WaitRestoreDone/PersistRestoreInfo unexpected error: %v", err)
			}

			if len(captured) != 5 {
				t.Fatalf("expected 5 RestoreSnapshot attempts, got %d", len(captured))
			}

			payload := captured[0].payload
			if payload == nil {
				t.Fatalf("expected non-nil SnapshotPayload on RestoreSnapshotRequest")
			}
			for i, wire := range captured {
				if wire.payload != payload {
					t.Fatalf("attempt %d used a different SnapshotPayload instance", i)
				}
				if wire.compressed != tc.destCompress {
					t.Fatalf("attempt %d compressed=%v, want %v", i, wire.compressed, tc.destCompress)
				}
				if &wire.meta[0] != &captured[0].meta[0] {
					t.Fatalf("attempt %d reallocated Meta slice", i)
				}
				if &wire.jobInfo[0] != &captured[0].jobInfo[0] {
					t.Fatalf("attempt %d reallocated JobInfo slice", i)
				}
				decodeAndVerifyRestorePayload(t, wire, rawMeta, "test-master-token", "snap_init")
			}

			stats := payload.Stats()
			if stats.MetaCompressCount != tc.wantMetaCompress ||
				stats.MetaDecompressCount != tc.wantMetaDecompress ||
				stats.JobInfoCompressCount != tc.wantJobCompress ||
				stats.JobInfoDecompressCount != tc.wantJobDecompress {
				t.Fatalf("unexpected payload stats across 5 retries: got %+v, want meta(%d,%d) job(%d,%d)",
					stats, tc.wantMetaCompress, tc.wantMetaDecompress, tc.wantJobCompress, tc.wantJobDecompress)
			}

			// Verify payload memory is released once restore finished.
			if job.progress.InMemoryData != nil {
				t.Fatalf("expected InMemoryData to be nil after restore completion")
			}
			if metaLen, metaComp := payload.MetaInfo(); metaLen != 0 || metaComp {
				t.Fatalf("expected Meta released after restore completion, got len=%d comp=%v", metaLen, metaComp)
			}
			if jobLen, jobComp := payload.JobInfoInfo(); jobLen != 0 || jobComp {
				t.Fatalf("expected JobInfo released after restore completion, got len=%d comp=%v", jobLen, jobComp)
			}
		})
	}
}

func TestFullSyncRestoreSnapshotToggleCompressionAndExpireSwitchSnapshot(t *testing.T) {
	origEnableSrc := featureEnableSnapshotCompress
	origEnableDest := featureCompressedSnapshot
	origReuse := featureReuseRunningBackupRestoreJob
	t.Cleanup(func() {
		featureEnableSnapshotCompress = origEnableSrc
		featureCompressedSnapshot = origEnableDest
		featureReuseRunningBackupRestoreJob = origReuse
	})
	featureEnableSnapshotCompress = true
	featureCompressedSnapshot = true
	featureReuseRunningBackupRestoreJob = false

	rawMeta1 := bytes.Repeat([]byte("snapshot-one-meta-"), 1024)
	rawMeta2 := bytes.Repeat([]byte("snapshot-two-meta-"), 1024)

	var captured []capturedRestoreWire
	snapFetch := 0
	restoreAttempt := 0

	srcSpec := &snapReuseSpecer{checkBackupFinishedResult: true}
	destSpec := &snapReuseSpecer{enableRestoreCompress: true}

	fe := &snapReuseFeRpc{
		onGetSnapshot: func(snapshotName string, compress bool) (*festruct.TGetSnapshotResult_, error) {
			snapFetch++
			if snapFetch == 1 {
				// Snapshot 1 is already expired so WaitRestoreDone will expire it and switch to snapshot 2.
				expiredAt := time.Now().Add(-time.Minute).UnixMilli()
				resp, _ := buildFullSyncSnapshotResp(t, "snap_1", 101, rawMeta1, true, expiredAt)
				return resp, nil
			}
			futureExp := time.Now().Add(time.Hour).UnixMilli()
			resp, _ := buildFullSyncSnapshotResp(t, "snap_2", 102, rawMeta2, true, futureExp)
			return resp, nil
		},
		onRestore: func(req *rpc.RestoreSnapshotRequest) (*festruct.TRestoreSnapshotResult_, error) {
			restoreAttempt++
			meta, jobInfo, err := req.PreparePayload()
			if err != nil {
				return nil, err
			}
			captured = append(captured, capturedRestoreWire{
				meta:       meta,
				jobInfo:    jobInfo,
				compressed: req.Compress,
				payload:    req.Payload,
			})
			if restoreAttempt <= 2 {
				return nil, xerror.Errorf(xerror.RPC, "temporary error #%d", restoreAttempt)
			}
			resp := festruct.NewTRestoreSnapshotResult_()
			resp.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}
			return resp, nil
		},
	}

	job := newFullSyncPayloadTestJob(t, fe, srcSpec, destSpec)

	// Attempt 1 (snap_1, destCompress=true): fails in RestoreSnapshot.
	if err := job.fullSyncWithPermit(); err == nil {
		t.Fatalf("expected attempt 1 failure")
	}
	payload1 := captured[0].payload
	if stats := payload1.Stats(); stats.MetaCompressCount != 0 || stats.MetaDecompressCount != 0 || stats.JobInfoCompressCount != 1 {
		t.Fatalf("unexpected stats after attempt 1: %+v", stats)
	}
	decodeAndVerifyRestorePayload(t, captured[0], rawMeta1, "test-master-token", "snap_1")

	// Toggle dest compression off between retries.
	destSpec.SetEnableRestoreSnapshotCompression(false)

	// Attempt 2 (snap_1, destCompress=false): converts to uncompressed and fails in RestoreSnapshot.
	if err := job.fullSyncWithPermit(); err == nil {
		t.Fatalf("expected attempt 2 failure")
	}
	// Attempt 3 (snap_1, destCompress=false): reuses uncompressed payload and succeeds -> WaitRestoreDone.
	if err := job.fullSyncWithPermit(); err != nil {
		t.Fatalf("attempt 3 unexpected error: %v", err)
	}
	decodeAndVerifyRestorePayload(t, captured[1], rawMeta1, "test-master-token", "snap_1")
	decodeAndVerifyRestorePayload(t, captured[2], rawMeta1, "test-master-token", "snap_1")
	if &captured[1].meta[0] != &captured[2].meta[0] || &captured[1].jobInfo[0] != &captured[2].jobInfo[0] {
		t.Fatalf("expected attempt 3 to reuse uncompressed buffers from attempt 2")
	}
	if stats := payload1.Stats(); stats.MetaDecompressCount != 1 || stats.JobInfoDecompressCount != 2 {
		t.Fatalf("unexpected stats after toggle: %+v", stats)
	}

	// WaitRestoreDone sees snap_1 expired -> resets payload1 and starts NewSnapshot (BeginCreateSnapshot).
	if err := job.fullSyncWithPermit(); err != nil {
		t.Fatalf("WaitRestoreDone expire unexpected error: %v", err)
	}
	if job.progress.SubSyncState != BeginCreateSnapshot {
		t.Fatalf("expected BeginCreateSnapshot after expiry, got %s", job.progress.SubSyncState)
	}
	if metaLen, _ := payload1.MetaInfo(); metaLen != 0 {
		t.Fatalf("expected payload1 Meta released on expiry, got len=%d", metaLen)
	}
	if jobLen, _ := payload1.JobInfoInfo(); jobLen != 0 {
		t.Fatalf("expected payload1 JobInfo released on expiry, got len=%d", jobLen)
	}

	// Re-enable dest compression and drive snapshot 2 through completion.
	destSpec.SetEnableRestoreSnapshotCompression(true)
	for step := 0; step < 10 && job.progress.SyncState == DBFullSync; step++ {
		if err := job.fullSyncWithPermit(); err != nil {
			t.Fatalf("snap_2 step %d unexpected error: %v", step, err)
		}
	}
	if job.progress.SyncState != DBTablesIncrementalSync {
		t.Fatalf("expected DBTablesIncrementalSync after snap_2 completion, got %s", job.progress.SyncState)
	}
	if len(captured) != 4 {
		t.Fatalf("expected 4 total RestoreSnapshot calls (3 for snap_1 + 1 for snap_2), got %d", len(captured))
	}
	payload2 := captured[3].payload
	if payload2 == payload1 {
		t.Fatalf("expected snapshot 2 to allocate a fresh SnapshotPayload")
	}
	decodeAndVerifyRestorePayload(t, captured[3], rawMeta2, "test-master-token", "snap_2")
	if stats2 := payload2.Stats(); stats2.MetaCompressCount != 0 || stats2.MetaDecompressCount != 0 || stats2.JobInfoCompressCount != 1 {
		t.Fatalf("unexpected stats for snap_2: %+v", stats2)
	}
	if metaLen, _ := payload2.MetaInfo(); metaLen != 0 {
		t.Fatalf("expected payload2 Meta released after completion, got len=%d", metaLen)
	}
}

func TestFullSyncRestoreSnapshotTableAliasRetryReusesPayload(t *testing.T) {
	origEnableSrc := featureEnableSnapshotCompress
	origEnableDest := featureCompressedSnapshot
	origReuse := featureReuseRunningBackupRestoreJob
	origAlias := featureReplaceNotMatchedWithAlias
	t.Cleanup(func() {
		featureEnableSnapshotCompress = origEnableSrc
		featureCompressedSnapshot = origEnableDest
		featureReuseRunningBackupRestoreJob = origReuse
		featureReplaceNotMatchedWithAlias = origAlias
	})
	featureEnableSnapshotCompress = true
	featureCompressedSnapshot = true
	featureReuseRunningBackupRestoreJob = false
	featureReplaceNotMatchedWithAlias = true

	rawMeta := bytes.Repeat([]byte("alias-retry-meta-"), 512)
	var captured []capturedRestoreWire
	waitCalls := 0

	srcSpec := &snapReuseSpecer{checkBackupFinishedResult: true}
	destSpec := &snapReuseSpecer{
		enableRestoreCompress:  true,
		signatureMismatchTable: "t1",
		checkRestoreFn: func(string) (bool, error) {
			waitCalls++
			if waitCalls == 1 {
				return false, fmt.Errorf("wrapped: %w", base.ErrRestoreSignatureNotMatched)
			}
			return true, nil
		},
	}

	fe := &snapReuseFeRpc{
		onGetSnapshot: func(string, bool) (*festruct.TGetSnapshotResult_, error) {
			resp, _ := buildFullSyncSnapshotResp(t, "snap_alias", 101, rawMeta, true, 0)
			return resp, nil
		},
		onRestore: func(req *rpc.RestoreSnapshotRequest) (*festruct.TRestoreSnapshotResult_, error) {
			meta, jobInfo, err := req.PreparePayload()
			if err != nil {
				return nil, err
			}
			captured = append(captured, capturedRestoreWire{
				meta:       meta,
				jobInfo:    jobInfo,
				compressed: req.Compress,
				tableRefs:  req.TableRefs,
				payload:    req.Payload,
			})
			resp := festruct.NewTRestoreSnapshotResult_()
			resp.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}
			return resp, nil
		},
	}

	job := newFullSyncPayloadTestJob(t, fe, srcSpec, destSpec)
	// First fullSyncWithPermit: GetSnapshotInfo -> AddExtraInfo -> RestoreSnapshot (1st attempt) -> WaitRestoreDone.
	if err := job.fullSyncWithPermit(); err != nil {
		t.Fatalf("first RestoreSnapshot failed: %v", err)
	}
	// Second fullSyncWithPermit: WaitRestoreDone gets ErrRestoreSignatureNotMatched -> sets TableAliases -> RestoreSnapshot (2nd attempt).
	if err := job.fullSyncWithPermit(); err != nil {
		t.Fatalf("alias retry RestoreSnapshot failed: %v", err)
	}

	if len(captured) != 2 {
		t.Fatalf("expected 2 RestoreSnapshot attempts (initial + alias retry), got %d", len(captured))
	}
	if len(captured[1].tableRefs) != 1 || captured[1].tableRefs[0].GetAliasName() == "" {
		t.Fatalf("expected alias table ref on retry, got %+v", captured[1].tableRefs)
	}
	if captured[0].payload != captured[1].payload {
		t.Fatalf("expected alias retry to reuse the same SnapshotPayload")
	}
	if &captured[0].meta[0] != &captured[1].meta[0] || &captured[0].jobInfo[0] != &captured[1].jobInfo[0] {
		t.Fatalf("expected alias retry to reuse compressed buffers without reallocation")
	}
	if stats := captured[0].payload.Stats(); stats.MetaCompressCount != 0 || stats.MetaDecompressCount != 0 || stats.JobInfoCompressCount != 1 {
		t.Fatalf("unexpected stats after alias retry: %+v", stats)
	}
}

func TestFullSyncGetSnapshotRejectsInvalidCompressedMeta(t *testing.T) {
	origEnableSrc := featureEnableSnapshotCompress
	t.Cleanup(func() { featureEnableSnapshotCompress = origEnableSrc })
	featureEnableSnapshotCompress = true

	srcSpec := &snapReuseSpecer{checkBackupFinishedResult: true}
	destSpec := &snapReuseSpecer{enableRestoreCompress: true}

	fe := &snapReuseFeRpc{
		onGetSnapshot: func(string, bool) (*festruct.TGetSnapshotResult_, error) {
			resp, _ := buildFullSyncSnapshotResp(t, "snap_bad", 101, []byte("ok"), true, 0)
			resp.Meta = []byte("not-a-valid-gzip-stream")
			return resp, nil
		},
	}

	job := newFullSyncPayloadTestJob(t, fe, srcSpec, destSpec)
	err := job.fullSyncWithPermit()
	if err == nil {
		t.Fatalf("expected error for invalid compressed Meta, got nil")
	}
}
