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
	"flag"
	"fmt"
	"sort"

	"github.com/selectdb/ccr_syncer/pkg/ccr/record"
	festruct "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/frontendservice"
	tstatus "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/status"
	"github.com/selectdb/ccr_syncer/pkg/xerror"

	log "github.com/sirupsen/logrus"
)

// restore reuse: the target FE tells, in the result of a commit, the target partitions whose state token before the
// write was not the one the source had, so the increment did not continue them (the target partition is not the
// content the source wrote on). The transaction is committed already, so the partitions are synced again from the
// source: the partial snapshot is taken after the commit, and the restore keeps the partitions whose token matches.
//
// The FE decides it when the transaction is made visible. If the commit returns before that (the commit with
// only_commit, or a publish timeout), it tells only the partitions that no transaction before this one is still to
// change, and skips the others, so an empty list does not tell that the increment continued. With the switch on, the
// commit of a transaction that carries CCR sources is therefore not sent with only_commit, whatever
// feature_skip_waiting_txn_publish says: the FE waits for the transaction to be visible, and the list it tells is the
// final result. Every such commit waits for the publish, so the throughput of the sync goes down.
//
// When the final result of a commit is not known, all the partitions of the transaction that have a CCR source are
// synced again, as if the FE had told them: the commit returned PUBLISH_TIMEOUT (the transaction is waited visible,
// but the list is the one before it); or the result was lost (the rpc fails or times out, or the syncer restarts
// after the commit and before it persisted the result, and the rollback of the transaction then finds it committed).
// The restore keeps the partitions whose token matches without downloading them, so the cost for the continuous
// ones is the backup and the restore of the meta. The plan is persisted in the same write as the transaction it is for
// is applied (the commit, or the rollback that finds the transaction committed), as the one the FE told is.
//
// Off by default: a target partition whose token was never aligned with the source (the tracking of the tokens was
// just switched on, or the source wrote it in a transaction of sub transactions) is told as not continuous too, and
// is downloaded as a whole by the resync. Switch it on after a full sync has aligned the tokens.
var resyncNotContinuousPartitions = flag.Bool("resync_not_continuous_partitions", false,
	"sync again the partitions the target FE reports as not continuing their CCR source after a commit. "+
		"Every commit with CCR sources then waits for its txn to be visible (the throughput goes down), and all the "+
		"partitions of a commit whose final result is not known (publish timeout, lost response, restart) are synced again")

// ccrResyncNeedsFinalResult tells whether the commit of a transaction with the given CCR sources must wait for the
// transaction to be visible. The list the FE tells before that skips the partitions with an earlier transaction not
// visible yet, so only the list it tells after the transaction is visible is the final result. That is needed only
// with the resync switched on, and for a commit that carries CCR sources, as the FE tracks nothing for the others.
func ccrResyncNeedsFinalResult(sources []*festruct.TCcrPartitionSource) bool {
	return *resyncNotContinuousPartitions && len(sources) > 0
}

// ccrOnlyCommit returns the only_commit of the commit of a transaction with the given CCR sources: the commit waits
// for the publish when the final result is needed, else as feature_skip_waiting_txn_publish says.
func ccrOnlyCommit(sources []*festruct.TCcrPartitionSource) bool {
	return featureSkipWaitingTxnPublish && !ccrResyncNeedsFinalResult(sources)
}

// ccrSourcesToCommit returns the CCR sources to send with the commit of a transaction, and to plan its resync by.
// A transaction of sub transactions sends none, the FE does not track its partitions.
func ccrSourcesToCommit(isTxnInsert bool, sources []*festruct.TCcrPartitionSource) []*festruct.TCcrPartitionSource {
	if isTxnInsert {
		return nil
	}
	return sources
}

// allCcrSourcePartitions returns the target partitions of the CCR sources, sorted and without duplicates.
func allCcrSourcePartitions(sources []*festruct.TCcrPartitionSource) []int64 {
	ids := make([]int64, 0, len(sources))
	for _, src := range sources {
		ids = append(ids, src.GetTargetPartitionId())
	}
	return sortedDistinctIds(ids)
}

// sortedDistinctIds sorts the ids in place and returns them without duplicates.
func sortedDistinctIds(ids []int64) []int64 {
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	distinct := ids[:0]
	for _, id := range ids {
		if len(distinct) == 0 || distinct[len(distinct)-1] != id {
			distinct = append(distinct, id)
		}
	}
	return distinct
}

// ccrResync is what to sync again for the not continuous partitions of a commit: the target partitions of one source
// table, or the full sync (FullSyncInfo set) when the partitions are not of one source table or cannot be located.
// It is persisted in the progress with the commit and until it is started, the names are resolved when it is started.
type ccrResync struct {
	TableId          int64           `json:"table_id,omitempty"`
	DestPartitionIds []int64         `json:"dest_partition_ids,omitempty"`
	SrcPartitionIds  map[int64]int64 `json:"src_partition_ids,omitempty"`
	WholeTable       bool            `json:"whole_table,omitempty"`
	FullSyncInfo     string          `json:"full_sync_info,omitempty"`
}

// planCcrResync maps the target partitions to sync again (the not continuous ones, or all of the transaction when the
// result is not known) back to the source table, by the CCR sources sent with the commit (target partition id ->
// source partition id) and the table records of the upsert (source partition id -> source table id).
func planCcrResync(notContinuous []int64, sources []*festruct.TCcrPartitionSource,
	tableRecords []*record.TableRecord) *ccrResync {
	srcPartitionOf := make(map[int64]int64, len(sources))
	for _, src := range sources {
		srcPartitionOf[src.GetTargetPartitionId()] = src.GetSrcPartitionId()
	}
	srcTableOf := make(map[int64]int64)
	for _, tableRecord := range tableRecords {
		for _, partitionRecord := range tableRecord.PartitionRecords {
			srcTableOf[partitionRecord.Id] = tableRecord.Id
		}
	}

	srcTableId := int64(-1)
	srcPartitionIds := make(map[int64]int64, len(notContinuous))
	for _, targetId := range notContinuous {
		srcPartitionId, ok := srcPartitionOf[targetId]
		if !ok {
			return &ccrResync{FullSyncInfo: fmt.Sprintf(
				"the target partition %d to sync again is not one of the ccr partition sources", targetId)}
		}
		tableId, ok := srcTableOf[srcPartitionId]
		if !ok {
			return &ccrResync{FullSyncInfo: fmt.Sprintf(
				"the source partition %d of the target partition %d to sync again is not in the table records",
				srcPartitionId, targetId)}
		}
		if srcTableId != -1 && srcTableId != tableId {
			return &ccrResync{FullSyncInfo: fmt.Sprintf(
				"the target partitions %v to sync again are of more than one source table", notContinuous)}
		}
		srcTableId = tableId
		srcPartitionIds[targetId] = srcPartitionId
	}
	return &ccrResync{TableId: srcTableId, DestPartitionIds: notContinuous, SrcPartitionIds: srcPartitionIds}
}

// ccrResyncSnapshotParams names the partitions of a partial resync of the table. The names are those of the target,
// which has the names of the source as of the committed binlog: the source may have renamed the table or a partition
// since, and the partial sync handles a name the source no longer has. It returns the error of a name that cannot be
// got now, the resync is retried on the next tick.
func ccrResyncSnapshotParams(resync *ccrResync, table string,
	partitionName func(int64) (string, error)) (*PartialSnapshotParams, error) {
	if resync.WholeTable {
		return &PartialSnapshotParams{TableId: resync.TableId, TableName: table, Replace: true}, nil
	}
	names := make([]string, 0, len(resync.DestPartitionIds))
	seen := make(map[string]bool, len(resync.DestPartitionIds))
	var expectedPartitionIds map[string]int64
	for _, partitionId := range resync.DestPartitionIds {
		name, err := partitionName(partitionId)
		if xerror.IsCategory(err, xerror.Meta) {
			// the target partition is gone since the commit, sync the whole table
			log.Warnf("get the name of the target partition %d of table %s: %v, sync the whole table",
				partitionId, table, err)
			return &PartialSnapshotParams{TableId: resync.TableId, TableName: table, Replace: true}, nil
		} else if err != nil {
			return nil, err
		}
		if srcPartId := resync.SrcPartitionIds[partitionId]; srcPartId > 0 {
			if expectedPartitionIds == nil {
				expectedPartitionIds = make(map[string]int64, len(resync.DestPartitionIds))
			}
			if prev, exists := expectedPartitionIds[name]; exists && prev != srcPartId {
				log.Warnf("partition name %s of table %s maps to multiple expected source partition ids (%d, %d), sync the whole table",
					name, table, prev, srcPartId)
				return &PartialSnapshotParams{TableId: resync.TableId, TableName: table, Replace: true}, nil
			}
			expectedPartitionIds[name] = srcPartId
		}
		if !seen[name] {
			seen[name] = true
			names = append(names, name)
		}
	}
	sort.Strings(names)
	return &PartialSnapshotParams{
		TableId:              resync.TableId,
		TableName:            table,
		Partitions:           names,
		ExpectedPartitionIds: expectedPartitionIds,
	}, nil
}

// mergeCcrResync returns the resync that covers both of the given ones, where nil means no resync. A resync is not
// replaced by another one, e.g. when more than one committed transaction of the pipeline is found with an unknown
// result. The given resyncs are not changed.
func mergeCcrResync(a, b *ccrResync) *ccrResync {
	switch {
	case a == nil:
		return b
	case b == nil:
		return a
	case a.FullSyncInfo != "":
		return a
	case b.FullSyncInfo != "":
		return b
	case a.TableId != b.TableId:
		return &ccrResync{FullSyncInfo: fmt.Sprintf(
			"the partitions to sync again are of more than one source table, %d and %d", a.TableId, b.TableId)}
	case a.WholeTable || b.WholeTable:
		return &ccrResync{TableId: a.TableId, WholeTable: true}
	}
	ids := append(append([]int64(nil), a.DestPartitionIds...), b.DestPartitionIds...)
	var srcPartitionIds map[int64]int64
	if len(a.SrcPartitionIds) > 0 || len(b.SrcPartitionIds) > 0 {
		srcPartitionIds = make(map[int64]int64, len(a.SrcPartitionIds)+len(b.SrcPartitionIds))
		for k, v := range a.SrcPartitionIds {
			srcPartitionIds[k] = v
		}
		for k, v := range b.SrcPartitionIds {
			if prev, ok := srcPartitionIds[k]; ok && prev != v {
				return &ccrResync{FullSyncInfo: fmt.Sprintf(
					"target partition %d maps to different source partition ids (%d and %d)", k, prev, v)}
			}
			srcPartitionIds[k] = v
		}
	}
	return &ccrResync{TableId: a.TableId, DestPartitionIds: sortedDistinctIds(ids), SrcPartitionIds: srcPartitionIds}
}

// planCcrNotContinuousResync plans to sync again the not continuous partitions the target FE told for a committed
// transaction, it returns nil if there are none (an older FE never tells) or the resync is switched off.
func (j *Job) planCcrNotContinuousResync(commitSeq, txnId int64, notContinuous []int64,
	sources []*festruct.TCcrPartitionSource, tableRecords []*record.TableRecord) *ccrResync {
	if len(notContinuous) == 0 {
		return nil
	}
	if !*resyncNotContinuousPartitions {
		log.Debugf("the target FE reported that txn %d of commit seq %d did not continue the ccr sources of target "+
			"partitions %v, the resync is switched off", txnId, commitSeq, notContinuous)
		return nil
	}

	resync := planCcrResync(notContinuous, sources, tableRecords)
	if resync.FullSyncInfo == "" {
		log.Warnf("the target FE reported that txn %d of commit seq %d did not continue the ccr sources of target "+
			"partitions %v, planned to sync them again, source table %d", txnId, commitSeq, notContinuous, resync.TableId)
	} else {
		log.Warnf("the target FE reported that txn %d of commit seq %d did not continue the ccr sources of target "+
			"partitions %v, planned to full sync because %s", txnId, commitSeq, notContinuous, resync.FullSyncInfo)
	}
	return resync
}

// planCcrUnknownResultResync plans to sync again all the target partitions with a CCR source of a committed
// transaction the final result of the continuity of which is not known, together with the partitions the FE told
// before the transaction was visible, if any. The result is not known when the commit returned before the
// transaction was visible, or the result of the commit was lost. It returns nil if the transaction needs no final
// result: the resync is switched off, or it has no CCR source. The restore keeps the partitions whose token matches,
// so only the ones that do not continue their source are downloaded.
func (j *Job) planCcrUnknownResultResync(commitSeq, txnId int64, why string, told []int64,
	sources []*festruct.TCcrPartitionSource, tableRecords []*record.TableRecord) *ccrResync {
	if !ccrResyncNeedsFinalResult(sources) {
		return nil
	}

	partitions := sortedDistinctIds(append(allCcrSourcePartitions(sources), told...))
	resync := planCcrResync(partitions, sources, tableRecords)
	if resync.FullSyncInfo == "" {
		log.Warnf("the final result of the continuity of txn %d of commit seq %d is not known, %s, planned to sync "+
			"again all its target partitions %v, source table %d", txnId, commitSeq, why, partitions, resync.TableId)
	} else {
		log.Warnf("the final result of the continuity of txn %d of commit seq %d is not known, %s, planned to full "+
			"sync because %s", txnId, commitSeq, why, resync.FullSyncInfo)
	}
	return resync
}

// planCcrUnknownResultResyncFromTableRecords plans a conservative resync when a transaction is
// discovered already COMMITTED/VISIBLE during BeginTransaction (before ingestBinlog builds
// CcrSources). Only non-txn-insert partitions that carry source state tokens (matching
// addCcrPartitionSource) trigger a resync when -resync_not_continuous_partitions is enabled.
func (j *Job) planCcrUnknownResultResyncFromTableRecords(commitSeq, txnId int64, why string,
	isTxnInsert bool, tableRecords []*record.TableRecord) *ccrResync {
	if !*resyncNotContinuousPartitions || isTxnInsert {
		return nil
	}

	var srcTableIds []int64
	for _, tableRecord := range tableRecords {
		if tableRecord == nil {
			continue
		}
		hasToken := false
		for _, partitionRecord := range tableRecord.PartitionRecords {
			if partitionRecord.Stid == 0 && partitionRecord.Token != "" && partitionRecord.PrevToken != "" {
				hasToken = true
				break
			}
		}
		if hasToken {
			srcTableIds = append(srcTableIds, tableRecord.Id)
		}
	}
	srcTableIds = sortedDistinctIds(srcTableIds)
	if len(srcTableIds) == 0 {
		return nil
	}
	if len(srcTableIds) == 1 {
		log.Warnf("the final result of the continuity of txn %d of commit seq %d is not known, %s, planned to sync "+
			"again whole source table %d", txnId, commitSeq, why, srcTableIds[0])
		return &ccrResync{TableId: srcTableIds[0], WholeTable: true}
	}
	info := fmt.Sprintf("the partitions with ccr state tokens to sync again are of more than one source table %v", srcTableIds)
	log.Warnf("the final result of the continuity of txn %d of commit seq %d is not known, %s, planned to full "+
		"sync because %s", txnId, commitSeq, why, info)
	return &ccrResync{FullSyncInfo: info}
}

// planCcrCommitResync plans the resync of a transaction the commit of which was answered, and it is visible now: the
// commit returned OK, or PUBLISH_TIMEOUT and the wait of the transaction succeeded. With the final result needed
// (see ccrResyncNeedsFinalResult), OK is the final result, and the list of PUBLISH_TIMEOUT is not: all the target
// partitions with a CCR source are synced again. Otherwise only the partitions the FE told are.
func (j *Job) planCcrCommitResync(commitSeq, txnId int64, statusCode tstatus.TStatusCode, told []int64,
	sources []*festruct.TCcrPartitionSource, tableRecords []*record.TableRecord) *ccrResync {
	if statusCode == tstatus.TStatusCode_PUBLISH_TIMEOUT && ccrResyncNeedsFinalResult(sources) {
		return j.planCcrUnknownResultResync(commitSeq, txnId,
			"the commit returned before the txn was visible", told, sources, tableRecords)
	}
	return j.planCcrNotContinuousResync(commitSeq, txnId, told, sources, tableRecords)
}

// startCcrResync starts the resync persisted in the progress, from the commit seq of the committed transaction: the
// snapshot is taken after it, and the binlogs it contains are filtered as for any partial or full sync.
func (j *Job) startCcrResync() error {
	resync := j.progress.CcrResync
	if err := j.startCcrResyncInternal(resync); err != nil {
		log.Warnf("start the resync of the not continuous partitions %+v failed, retry on the next tick: %v",
			*resync, err)
		return err
	}
	return nil
}

func (j *Job) startCcrResyncInternal(resync *ccrResync) error {

	// the txn may be only committed (the commit with only_commit, or found committed by its rollback), the restore of
	// its partitions waits it visible
	if prevTxnId := j.progress.PrevTxnId; prevTxnId != -1 {
		dest := &j.Dest
		log.Infof("wait prev txn id: %d published", prevTxnId)
		if err := dest.WaitTransactionDoneWithContext(j.ctx, prevTxnId); err != nil {
			return err
		}
		j.progress.PrevTxnId = -1
	}

	if resync.FullSyncInfo != "" {
		log.Warnf("start the full sync of the not continuous partitions, because %s", resync.FullSyncInfo)
		// a partial snapshot the ingest of a later txn triggered is covered by the full sync
		j.Extra.PartialSnapshotParams = nil
		return j.NewSnapshot(j.progress.CommitSeq, resync.FullSyncInfo)
	}

	destTableId, err := j.GetDestTableIdBySrc(resync.TableId)
	if err != nil {
		return err
	}
	if destTableId == 0 {
		// the drop table binlog after the commit drops the target table
		log.Warnf("the source table %d of the not continuous partitions %v is dropped, skip the resync",
			resync.TableId, resync.DestPartitionIds)
		j.progress.CcrResync = nil
		j.progress.Persist()
		return nil
	}
	table, err := j.GetDestNameBySrcId(resync.TableId)
	if err != nil {
		return err
	}
	if j.IsTableSyncWithAlias() {
		table = j.Src.Table
	}
	partitionName := func(partitionId int64) (string, error) {
		return j.destMeta.GetPartitionName(destTableId, partitionId)
	}
	params, err := ccrResyncSnapshotParams(resync, table, partitionName)
	if err != nil {
		return err
	}
	j.progress.CcrResync = nil
	log.Warnf("start to sync table %s partitions %v again (replace: %t), they did not continue the ccr sources",
		params.TableName, params.Partitions, params.Replace)
	if err := j.newPartialSnapshotWithMeta(params.TableId, params.TableName, params.Partitions, params.Replace, params.IsView,
		false, 0, "", params.ExpectedPartitionIds); err != nil {
		j.progress.CcrResync = resync
		return err
	}
	return nil
}
