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
	"sync"

	"github.com/selectdb/ccr_syncer/pkg/utils"
	"github.com/selectdb/ccr_syncer/pkg/xerror"
)

const (
	// RFC 1952: 10-byte GZIP header + 8-byte CRC32/ISIZE trailer minimum.
	minGZIPStreamLen = 18
	gzipID1          = 0x1f
	gzipID2          = 0x8b
	gzipDeflate      = 0x08
)

var (
	snapshotGZIPCompress   = utils.GZIPCompress
	snapshotGZIPDecompress = utils.GZIPDecompress
)

// ValidateCompressedSnapshotData validates the GZIP header of compressed snapshot
// bytes in O(1) time without decompressing the stream.
func ValidateCompressedSnapshotData(data []byte, field string) error {
	if len(data) < minGZIPStreamLen || data[0] != gzipID1 || data[1] != gzipID2 || data[2] != gzipDeflate {
		return xerror.Errorf(xerror.Normal, "invalid compressed snapshot %s: length=%d", field, len(data))
	}
	return nil
}

// SnapshotPayloadStats records how many times Meta and JobInfo were compressed or
// decompressed over the lifetime of a SnapshotPayload.
type SnapshotPayloadStats struct {
	MetaCompressCount      uint64
	MetaDecompressCount    uint64
	JobInfoCompressCount   uint64
	JobInfoDecompressCount uint64
}

// SnapshotPayload caches the Meta and JobInfo byte slices of a single snapshot along
// with their current gzip-compression state. It enables:
//  1. Passing through unchanged compressed Meta directly to compressed RestoreSnapshot
//     without decompressing and re-compressing it.
//  2. Reusing prepared Meta and JobInfo wire bytes across RestoreSnapshot retries and
//     FE master redirects without repeated compression or large buffer reallocations.
//  3. Lossless conversion if the destination compression capability changes between
//     retries.
//  4. Explicit release via Reset once restore finishes or switches to a new snapshot.
type SnapshotPayload struct {
	mu                sync.Mutex
	meta              []byte
	metaCompressed    bool
	jobInfo           []byte
	jobInfoCompressed bool
	stats             SnapshotPayloadStats
}

// NewSnapshotPayload creates a SnapshotPayload with explicit compression states for
// Meta and JobInfo.
func NewSnapshotPayload(meta []byte, metaCompressed bool, jobInfo []byte, jobInfoCompressed bool) *SnapshotPayload {
	return &SnapshotPayload{
		meta:              meta,
		metaCompressed:    metaCompressed,
		jobInfo:           jobInfo,
		jobInfoCompressed: jobInfoCompressed,
	}
}

func convertSnapshotBytes(data []byte, fromCompressed, toCompressed bool, field string) ([]byte, error) {
	if fromCompressed == toCompressed {
		return data, nil
	}
	if toCompressed {
		compressed, err := snapshotGZIPCompress(data)
		if err != nil {
			return nil, xerror.Wrapf(err, xerror.Normal, "gzip compress snapshot %s error: %v", field, err)
		}
		return compressed, nil
	}
	decompressed, err := snapshotGZIPDecompress(data)
	if err != nil {
		return nil, xerror.Wrapf(err, xerror.Normal, "gzip decompress snapshot %s error: %v", field, err)
	}
	return decompressed, nil
}

// Prepare returns Meta and JobInfo wire bytes matching the requested compress flag.
// Conversions happen lazily and replace the stored slices so retries reuse them with
// zero extra compression and without retaining the previous format in memory.
func (p *SnapshotPayload) Prepare(compress bool) ([]byte, []byte, error) {
	if p == nil {
		return nil, nil, nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.metaCompressed != compress {
		converted, err := convertSnapshotBytes(p.meta, p.metaCompressed, compress, "meta")
		if err != nil {
			return nil, nil, err
		}
		p.meta = converted
		p.metaCompressed = compress
		if compress {
			p.stats.MetaCompressCount++
		} else {
			p.stats.MetaDecompressCount++
		}
	}

	if p.jobInfoCompressed != compress {
		converted, err := convertSnapshotBytes(p.jobInfo, p.jobInfoCompressed, compress, "job info")
		if err != nil {
			return nil, nil, err
		}
		p.jobInfo = converted
		p.jobInfoCompressed = compress
		if compress {
			p.stats.JobInfoCompressCount++
		} else {
			p.stats.JobInfoDecompressCount++
		}
	}

	return p.meta, p.jobInfo, nil
}

// UncompressedJobInfo returns the uncompressed JobInfo bytes, decompressing and
// updating the cached slice if JobInfo is currently compressed.
func (p *SnapshotPayload) UncompressedJobInfo() ([]byte, error) {
	if p == nil {
		return nil, nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.jobInfoCompressed {
		converted, err := convertSnapshotBytes(p.jobInfo, true, false, "job info")
		if err != nil {
			return nil, err
		}
		p.jobInfo = converted
		p.jobInfoCompressed = false
		p.stats.JobInfoDecompressCount++
	}
	return p.jobInfo, nil
}

// SetJobInfo replaces JobInfo and updates its compression state without touching Meta.
func (p *SnapshotPayload) SetJobInfo(data []byte, compressed bool) {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()

	p.jobInfo = data
	p.jobInfoCompressed = compressed
}

// MetaInfo returns the current byte length and compression state of Meta.
func (p *SnapshotPayload) MetaInfo() (int, bool) {
	if p == nil {
		return 0, false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.meta), p.metaCompressed
}

// JobInfoInfo returns the current byte length and compression state of JobInfo.
func (p *SnapshotPayload) JobInfoInfo() (int, bool) {
	if p == nil {
		return 0, false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.jobInfo), p.jobInfoCompressed
}

// Stats returns a snapshot of the compression/decompression counters.
func (p *SnapshotPayload) Stats() SnapshotPayloadStats {
	if p == nil {
		return SnapshotPayloadStats{}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.stats
}

// Reset drops references to Meta and JobInfo byte slices so memory can be reclaimed
// immediately once restore finishes or switches to a new snapshot.
func (p *SnapshotPayload) Reset() {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.meta = nil
	p.metaCompressed = false
	p.jobInfo = nil
	p.jobInfoCompressed = false
}

// PreparePayload returns the Meta and JobInfo wire bytes matching r.Compress.
// When r.Payload is set, it reuses the cached payload; otherwise it falls back to
// r.SnapshotResult assuming uncompressed Meta and JobInfo for backward compatibility.
func (r *RestoreSnapshotRequest) PreparePayload() ([]byte, []byte, error) {
	if r == nil {
		return nil, nil, xerror.New(xerror.Normal, "restore snapshot request is nil")
	}
	if r.Payload != nil {
		return r.Payload.Prepare(r.Compress)
	}
	var meta, jobInfo []byte
	if r.SnapshotResult != nil {
		meta = r.SnapshotResult.GetMeta()
		jobInfo = r.SnapshotResult.GetJobInfo()
	}
	if !r.Compress {
		return meta, jobInfo, nil
	}
	var err error
	meta, err = convertSnapshotBytes(meta, false, true, "meta")
	if err != nil {
		return nil, nil, err
	}
	jobInfo, err = convertSnapshotBytes(jobInfo, false, true, "job info")
	if err != nil {
		return nil, nil, err
	}
	return meta, jobInfo, nil
}
