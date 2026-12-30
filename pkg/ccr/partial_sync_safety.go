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
	"math"
	"regexp"
	"strings"

	"github.com/selectdb/ccr_syncer/pkg/ccr/record"
	log "github.com/sirupsen/logrus"
)

var (
	truncatePartitionsPattern = regexp.MustCompile(`(?i)\bPARTITIONS?\s*\(([^)]*)\)`)
	dropPartitionNamePattern  = regexp.MustCompile("(?i)\\bDROP\\s+(?:TEMP(?:ORARY)?\\s+)?PARTITION\\s+(?:IF\\s+EXISTS\\s+)?`?([^\\s`(,;]+)`?")
	addPartitionNamePattern   = regexp.MustCompile("(?i)\\bADD\\s+(?:TEMP(?:ORARY)?\\s+)?PARTITION\\s+(?:IF\\s+NOT\\s+EXISTS\\s+)?`?([^\\s`(,;]+)`?")
)

func normalizePartitionName(name string) string {
	return strings.Trim(strings.TrimSpace(name), "`")
}

// extractTruncatePartitions parses partition names from TruncateTable.RawSql
// (e.g. "PARTITIONS (p1, p2)" or "PARTITION (`p1`)").
func extractTruncatePartitions(rawSql string) ([]string, bool) {
	matches := truncatePartitionsPattern.FindStringSubmatch(rawSql)
	if len(matches) < 2 {
		return nil, false
	}
	parts := strings.Split(matches[1], ",")
	result := make([]string, 0, len(parts))
	for _, p := range parts {
		clean := normalizePartitionName(p)
		if clean != "" {
			result = append(result, clean)
		}
	}
	return result, len(result) > 0
}

func replaceTruncatePartitionsRawSql(rawSql string, partitions []string) string {
	loc := truncatePartitionsPattern.FindStringSubmatchIndex(rawSql)
	if len(loc) < 4 {
		return rawSql
	}
	return rawSql[:loc[2]] + strings.Join(partitions, ", ") + rawSql[loc[3]:]
}

func extractDropPartitionName(dp *record.DropPartition) string {
	if dp == nil {
		return ""
	}
	if name := normalizePartitionName(dp.PartitionName); name != "" {
		return name
	}
	if matches := dropPartitionNamePattern.FindStringSubmatch(dp.Sql); len(matches) >= 2 {
		return normalizePartitionName(matches[1])
	}
	return ""
}

func extractAddPartitionName(ap *record.AddPartition) string {
	if ap == nil {
		return ""
	}
	if matches := addPartitionNamePattern.FindStringSubmatch(ap.Sql); len(matches) >= 2 {
		return normalizePartitionName(matches[1])
	}
	return ""
}

func mergeTablePartitionCommitSeqMap(dst, src map[int64]map[string]int64) map[int64]map[string]int64 {
	if len(src) == 0 {
		return dst
	}
	if dst == nil {
		dst = make(map[int64]map[string]int64, len(src))
	}
	for tableId, partMap := range src {
		if len(partMap) == 0 {
			continue
		}
		if dst[tableId] == nil {
			dst[tableId] = make(map[string]int64, len(partMap))
		}
		for partName, seq := range partMap {
			if existing, ok := dst[tableId][partName]; !ok || existing < seq {
				dst[tableId][partName] = seq
			}
		}
	}
	return dst
}

// IsPartitionIdCommitted reports whether the source partition ID has already been restored
// by a partition-level partial snapshot at or after binlogCommitSeq.
func (j *Job) IsPartitionIdCommitted(partitionId int64, binlogCommitSeq int64) bool {
	if partitionId <= 0 || len(j.progress.PartitionCommitSeqMap) == 0 {
		return false
	}
	if partCommitSeq, ok := j.progress.PartitionCommitSeqMap[partitionId]; ok && binlogCommitSeq <= partCommitSeq {
		log.Infof("filter the already committed partition binlog %d, partition commit seq: %d, partition: %d",
			binlogCommitSeq, partCommitSeq, partitionId)
		return true
	}
	return false
}

// lookupSrcPartitionsSafe queries source partition metadata when available without panicking
// on minimal test stubs that embed a nil Metaer.
func (j *Job) lookupSrcPartitionsSafe(tableId int64) (partMap map[int64]*PartitionMeta, ok bool) {
	if j.srcMeta == nil || tableId <= 0 {
		return nil, false
	}
	defer func() {
		if recover() != nil {
			partMap = nil
			ok = false
		}
	}()
	parts, err := j.srcMeta.GetPartitionIdMap(tableId)
	if err != nil || len(parts) == 0 {
		return nil, false
	}
	return parts, true
}

func (j *Job) hasAnyPartitionCommitSeqAtOrAbove(binlogCommitSeq int64) bool {
	for _, partSeq := range j.progress.PartitionCommitSeqMap {
		if binlogCommitSeq <= partSeq {
			return true
		}
	}
	return false
}

// isPartitionNameCovered checks whether a partition-scoped DDL on (tableId, partitionName)
// at binlogCommitSeq is already covered by a partition-level partial snapshot.
func (j *Job) isPartitionNameCovered(tableId int64, partitionName string, binlogCommitSeq int64) bool {
	cleanName := normalizePartitionName(partitionName)
	if len(j.progress.TablePartitionCommitSeqMap) > 0 {
		partMap := j.progress.TablePartitionCommitSeqMap[tableId]
		if len(partMap) == 0 || cleanName == "" {
			return false
		}
		if partSeq, ok := partMap[cleanName]; ok && binlogCommitSeq <= partSeq {
			return true
		}
		return false
	}

	if !j.hasAnyPartitionCommitSeqAtOrAbove(binlogCommitSeq) {
		return false
	}
	if j.SyncType == TableSync && j.Src.TableId > 0 && tableId != j.Src.TableId {
		return false
	}

	// Backward compatibility for checkpoints that only persisted PartitionCommitSeqMap
	// without TablePartitionCommitSeqMap: resolve via source partition metadata when available.
	if srcParts, ok := j.lookupSrcPartitionsSafe(tableId); ok {
		tableHasTrackedPartition := false
		for partId, pm := range srcParts {
			partSeq, tracked := j.progress.PartitionCommitSeqMap[partId]
			if !tracked {
				continue
			}
			tableHasTrackedPartition = true
			if pm != nil && cleanName != "" && normalizePartitionName(pm.Name) == cleanName {
				return binlogCommitSeq <= partSeq
			}
		}
		if !tableHasTrackedPartition {
			return false
		}
		// If cleanName exists in srcParts and wasn't matched above, it is an untracked partition.
		if cleanName != "" {
			for _, pm := range srcParts {
				if pm != nil && normalizePartitionName(pm.Name) == cleanName {
					return false
				}
			}
		}
	}

	// Conservative fallback when partition ownership cannot be resolved from legacy checkpoint:
	// protect restored partitions from destructive replay.
	return true
}

// hasCoveredPartitionForTable reports whether tableId has any partition restored at or after binlogCommitSeq.
func (j *Job) hasCoveredPartitionForTable(tableId int64, binlogCommitSeq int64) bool {
	if len(j.progress.TablePartitionCommitSeqMap) > 0 {
		for _, partSeq := range j.progress.TablePartitionCommitSeqMap[tableId] {
			if binlogCommitSeq <= partSeq {
				return true
			}
		}
		return false
	}

	if !j.hasAnyPartitionCommitSeqAtOrAbove(binlogCommitSeq) {
		return false
	}
	if j.SyncType == TableSync && j.Src.TableId > 0 && tableId != j.Src.TableId {
		return false
	}
	if srcParts, ok := j.lookupSrcPartitionsSafe(tableId); ok {
		for partId := range srcParts {
			if partSeq, tracked := j.progress.PartitionCommitSeqMap[partId]; tracked && binlogCommitSeq <= partSeq {
				return true
			}
		}
		return false
	}
	return true
}

func (j *Job) IsDropPartitionCommitted(dp *record.DropPartition, binlogCommitSeq int64) bool {
	if dp == nil {
		return false
	}
	if j.IsBinlogCommitted(dp.TableId, binlogCommitSeq) {
		return true
	}
	partName := extractDropPartitionName(dp)
	if partName != "" && j.isPartitionNameCovered(dp.TableId, partName, binlogCommitSeq) {
		log.Infof("filter drop partition %s of table %d at commit seq %d covered by partition partial sync",
			partName, dp.TableId, binlogCommitSeq)
		return true
	}
	return false
}

func (j *Job) IsAddPartitionCommitted(ap *record.AddPartition, binlogCommitSeq int64) bool {
	if ap == nil {
		return false
	}
	if j.IsBinlogCommitted(ap.TableId, binlogCommitSeq) {
		return true
	}
	partName := extractAddPartitionName(ap)
	if partName != "" && j.isPartitionNameCovered(ap.TableId, partName, binlogCommitSeq) {
		log.Infof("filter add partition %s of table %d at commit seq %d covered by partition partial sync",
			partName, ap.TableId, binlogCommitSeq)
		return true
	}
	return false
}

func (j *Job) IsRenamePartitionCommitted(rp *record.RenamePartition, binlogCommitSeq int64) bool {
	if rp == nil {
		return false
	}
	if j.IsBinlogCommitted(rp.TableId, binlogCommitSeq) {
		return true
	}
	if j.IsPartitionIdCommitted(rp.PartitionId, binlogCommitSeq) {
		return true
	}
	if rp.OldPartitionName != "" && j.isPartitionNameCovered(rp.TableId, rp.OldPartitionName, binlogCommitSeq) {
		return true
	}
	return false
}

// IsRecoverInfoCommitted checks whether a RECOVER_INFO binlog is already covered.
// Unlike generic IsBinlogCommitted, a dropped-table sentinel (DroppedPartialSyncTables or legacy
// math.MaxInt64 in TableCommitSeqMap) must NEVER swallow RECOVER TABLE.
func (j *Job) IsRecoverInfoCommitted(ri *record.RecoverInfo, binlogCommitSeq int64) bool {
	if ri == nil {
		return false
	}
	if ri.IsRecoverTable() {
		return j.isDropTableBinlogCommitted(ri.TableId, binlogCommitSeq)
	}
	if j.IsBinlogCommitted(ri.TableId, binlogCommitSeq) {
		return true
	}
	if ri.PartitionId > 0 && j.IsPartitionIdCommitted(ri.PartitionId, binlogCommitSeq) {
		return true
	}
	partName := ri.PartitionName
	if ri.NewPartitionName != "" {
		partName = ri.NewPartitionName
	}
	if partName != "" && j.isPartitionNameCovered(ri.TableId, partName, binlogCommitSeq) {
		return true
	}
	return false
}

// ClearDroppedTableSentinelForRecover removes any dropped-table placeholder when a table
// is recovered from the recycle bin so subsequent partial sync and binlogs proceed cleanly.
func (j *Job) ClearDroppedTableSentinelForRecover(tableId int64) {
	delete(j.progress.DroppedPartialSyncTables, tableId)
	if seq, ok := j.progress.TableCommitSeqMap[tableId]; ok && seq == math.MaxInt64 {
		delete(j.progress.TableCommitSeqMap, tableId)
	}
}

// findOtherManagedSrcTableByDestId returns another source table ID in TableMapping that maps
// to the same destTableId, excluding srcTableId itself.
func (j *Job) findOtherManagedSrcTableByDestId(srcTableId, destTableId int64) (int64, bool) {
	if destTableId <= 0 {
		return 0, false
	}
	for otherSrcId, mappedDestId := range j.progress.TableMapping {
		if otherSrcId != srcTableId && mappedDestId == destTableId {
			return otherSrcId, true
		}
	}
	return 0, false
}

// cleanupConflictingMappingsForTable removes stale source table mappings that conflict with
// a newly restored table (same destTableId, or same name whose old destTableId no longer exists).
func (j *Job) cleanupConflictingMappingsForTable(srcTableId, destTableId int64, targetName string) {
	for otherSrcId, otherDestId := range j.progress.TableMapping {
		if otherSrcId == srcTableId {
			continue
		}
		if otherDestId == destTableId {
			log.Warnf("clean conflicting stale mapping for src table %d sharing dest table id %d with newly restored src table %d (%s)",
				otherSrcId, destTableId, srcTableId, targetName)
			delete(j.progress.TableMapping, otherSrcId)
			delete(j.progress.TableNameMapping, otherSrcId)
			delete(j.progress.TableCommitSeqMap, otherSrcId)
			delete(j.progress.TablePartitionCommitSeqMap, otherSrcId)
			delete(j.progress.DroppedPartialSyncTables, otherSrcId)
			continue
		}
		otherName := j.progress.TableNameMapping[otherSrcId]
		if otherName == "" || targetName == "" {
			continue
		}
		matches, err := j.destTableNameMatches(otherName, targetName)
		if err != nil || !matches {
			continue
		}
		if j.destMeta == nil {
			continue
		}
		actualOtherName, err := j.destMeta.GetTableNameById(otherDestId)
		if err != nil {
			continue
		}
		if actualOtherName == "" {
			log.Infof("clean stale same-name mapping for dropped src table %d (gone dest id %d, name %s) replaced by src table %d (dest id %d)",
				otherSrcId, otherDestId, otherName, srcTableId, destTableId)
			delete(j.progress.TableMapping, otherSrcId)
			delete(j.progress.TableNameMapping, otherSrcId)
			delete(j.progress.TablePartitionCommitSeqMap, otherSrcId)
		} else if actualOtherName != otherName {
			j.progress.TableNameMapping[otherSrcId] = actualOtherName
		}
	}
	for otherSrcId, otherName := range j.progress.TableNameMapping {
		if otherSrcId == srcTableId || otherName == "" || targetName == "" {
			continue
		}
		if _, exists := j.progress.TableMapping[otherSrcId]; exists {
			continue
		}
		if matches, err := j.destTableNameMatches(otherName, targetName); err == nil && matches {
			delete(j.progress.TableNameMapping, otherSrcId)
		}
	}
}

// ResolveDestTruncateTableName verifies the target table identity for a DBSync TRUNCATE_TABLE
// binlog against TableMapping[srcTableId] and live destination table metadata so an old table's
// TRUNCATE cannot wipe a recreated same-name table.
func (j *Job) ResolveDestTruncateTableName(truncateTable *record.TruncateTable) (string, bool, error) {
	destTableId, ok := j.progress.TableMapping[truncateTable.TableId]
	if !ok || destTableId <= 0 {
		log.Warnf("the dest table is not found in TableMapping, skip truncate table binlog, src table id: %d, table: %s",
			truncateTable.TableId, truncateTable.TableName)
		return "", true, nil
	}
	if otherSrcId, shared := j.findOtherManagedSrcTableByDestId(truncateTable.TableId, destTableId); shared {
		log.Warnf("dest table id %d mapped from src table %d (truncate table %s) is also mapped to active src table %d, skip TruncateTable",
			destTableId, truncateTable.TableId, truncateTable.TableName, otherSrcId)
		delete(j.progress.TableMapping, truncateTable.TableId)
		delete(j.progress.TableNameMapping, truncateTable.TableId)
		return "", true, nil
	}
	actualName, err := j.destMeta.GetTableNameById(destTableId)
	if err != nil {
		return "", false, err
	}
	if actualName == "" {
		log.Warnf("mapped dest table id %d for src table %d (truncate table %s) no longer exists on target, skip TruncateTable",
			destTableId, truncateTable.TableId, truncateTable.TableName)
		delete(j.progress.TableMapping, truncateTable.TableId)
		delete(j.progress.TableNameMapping, truncateTable.TableId)
		return "", true, nil
	}
	expectedName := j.progress.TableNameMapping[truncateTable.TableId]
	matchBinlog, err := j.destTableNameMatches(actualName, truncateTable.TableName)
	if err != nil {
		return "", false, err
	}
	matchMapped := false
	if !matchBinlog && expectedName != "" {
		matchMapped, err = j.destTableNameMatches(actualName, expectedName)
		if err != nil {
			return "", false, err
		}
	}
	if !matchBinlog && !matchMapped {
		return "", false, j.ownershipConflict("TRUNCATE", truncateTable.TableId, destTableId, destTableId, actualName,
			"dest table id %d has unexpected name %q for truncate table binlog (src table id %d, binlog name %q, mapped name %q)",
			destTableId, actualName, truncateTable.TableId, truncateTable.TableName, expectedName)
	}
	return actualName, false, nil
}
