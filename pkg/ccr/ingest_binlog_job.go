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
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/modern-go/gls"
	"github.com/selectdb/ccr_syncer/pkg/ccr/base"
	"github.com/selectdb/ccr_syncer/pkg/ccr/record"
	"github.com/selectdb/ccr_syncer/pkg/rpc"
	utils "github.com/selectdb/ccr_syncer/pkg/utils"
	"github.com/selectdb/ccr_syncer/pkg/xerror"

	bestruct "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/backendservice"
	festruct "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/frontendservice"
	tstatus "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/status"
	ttypes "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/types"

	log "github.com/sirupsen/logrus"
)

var errNotFoundDestMappingTableId = xerror.NewWithoutStack(xerror.Meta, "not found dest mapping table id")
var errTriggerPartialSnapshot = xerror.NewWithoutStack(xerror.Normal, "trigger new partial snapshot")

type commitInfosCollector struct {
	commitInfos     []*ttypes.TTabletCommitInfo
	commitInfosLock sync.Mutex
}

type subTxnInfosCollector struct {
	subTxnDestTableId     map[int64]int64
	subTxnIdToCommitInfos map[int64]([]*ttypes.TTabletCommitInfo)
	subTxnInfosLock       sync.Mutex
}

func newCommitInfosCollector() *commitInfosCollector {
	return &commitInfosCollector{
		commitInfos: make([]*ttypes.TTabletCommitInfo, 0),
	}
}

func newSubTxnInfosCollector() *subTxnInfosCollector {
	return &subTxnInfosCollector{
		subTxnDestTableId:     make(map[int64]int64),
		subTxnIdToCommitInfos: make(map[int64]([]*ttypes.TTabletCommitInfo)),
	}
}

func (cic *commitInfosCollector) appendCommitInfos(commitInfo ...*ttypes.TTabletCommitInfo) {
	cic.commitInfosLock.Lock()
	defer cic.commitInfosLock.Unlock()

	cic.commitInfos = append(cic.commitInfos, commitInfo...)
}

func (c *subTxnInfosCollector) appendSubTxnCommitInfos(stid, destTableId int64, commitInfo ...*ttypes.TTabletCommitInfo) {
	c.subTxnInfosLock.Lock()
	defer c.subTxnInfosLock.Unlock()

	if c.subTxnIdToCommitInfos == nil {
		c.subTxnIdToCommitInfos = make(map[int64]([]*ttypes.TTabletCommitInfo))
	}
	if c.subTxnDestTableId == nil {
		c.subTxnDestTableId = make(map[int64]int64)
	}
	c.subTxnDestTableId[stid] = destTableId

	tabletCommitInfos := c.subTxnIdToCommitInfos[stid]
	if tabletCommitInfos == nil {
		tabletCommitInfos = make([]*ttypes.TTabletCommitInfo, 0)
	}

	tabletCommitInfos = append(tabletCommitInfos, commitInfo...)
	c.subTxnIdToCommitInfos[stid] = tabletCommitInfos
}

func (cic *commitInfosCollector) CommitInfos() []*ttypes.TTabletCommitInfo {
	cic.commitInfosLock.Lock()
	defer cic.commitInfosLock.Unlock()

	return cic.commitInfos
}

func (c *subTxnInfosCollector) SubTxnToCommitInfos() map[int64]([]*ttypes.TTabletCommitInfo) {
	c.subTxnInfosLock.Lock()
	defer c.subTxnInfosLock.Unlock()

	return c.subTxnIdToCommitInfos
}

func (c *subTxnInfosCollector) SubTxnInfos() []*festruct.TSubTxnInfo {
	c.subTxnInfosLock.Lock()
	defer c.subTxnInfosLock.Unlock()

	subTxnInfos := make([]*festruct.TSubTxnInfo, 0, len(c.subTxnDestTableId))
	for stid, destTableId := range c.subTxnDestTableId {
		txnInfo := &festruct.TSubTxnInfo{
			SubTxnId:          utils.ThriftValueWrapper(stid),
			TableId:           utils.ThriftValueWrapper(destTableId),
			TabletCommitInfos: c.subTxnIdToCommitInfos[stid],
		}
		subTxnInfos = append(subTxnInfos, txnInfo)
	}

	// Map iteration order is random.
	sortSubTxnInfos(subTxnInfos)
	return subTxnInfos
}

// sortSubTxnInfos sorts the sub txns of a txn insert into the source statement
// order.
//
// The dest FE assigns partition versions to the sub txns in the order they
// appear in the commit request, without sorting. The dest sub txn ids are
// allocated in ascending order at begin and mapped by index to the source sub
// txn ids, so ascending dest sub txn id is the source statement order.
// Otherwise statements writing the same key may be applied out of order.
func sortSubTxnInfos(subTxnInfos []*festruct.TSubTxnInfo) {
	sort.Slice(subTxnInfos, func(i, j int) bool {
		return subTxnInfos[i].GetSubTxnId() < subTxnInfos[j].GetSubTxnId()
	})
}

// commitSortedTxnInsert is the commit entry of a txn insert shared by
// the pipeline and the non-pipeline sync. It sorts the sub txns again because
// the non-pipeline sync may commit the list from a CommitTransaction checkpoint
// persisted by an older syncer that did not sort it. The pipeline sync never
// commits a persisted list, so the sort does nothing there.
func commitSortedTxnInsert(destRpc rpc.IFeRpc, dest *base.Spec, txnId int64,
	subTxnInfos []*festruct.TSubTxnInfo) (*festruct.TCommitTxnResult_, error) {
	sortSubTxnInfos(subTxnInfos)
	return destRpc.CommitTransactionForTxnInsert(dest, txnId, true, subTxnInfos)
}

type tabletIngestBinlogHandler struct {
	ingestJob       *IngestBinlogJob
	binlogVersion   int64
	stid            int64
	srcTablet       *TabletMeta
	destTablet      *TabletMeta
	destPartitionId int64
	destTableId     int64

	deltaRows int64

	*commitInfosCollector
	*subTxnInfosCollector

	cancel atomic.Bool
	wg     sync.WaitGroup
}

// handle Replica
func (h *tabletIngestBinlogHandler) handleReplica(ctx context.Context, srcReplica, destReplica *ReplicaMeta) bool {
	destReplicaId := destReplica.Id
	log.Tracef("txn %d tablet ingest binlog: handle dest replica id: %d, dest tablet id %d",
		h.ingestJob.txnId, destReplicaId, h.destTablet.Id)

	if h.cancel.Load() {
		log.Infof("txn %d job canceled, replica id: %d", h.ingestJob.txnId, destReplicaId)
		return true
	}

	j := h.ingestJob
	destStid := h.stid
	binlogVersion := h.binlogVersion
	srcTablet := h.srcTablet
	destPartitionId := h.destPartitionId

	destBackend := j.GetDestBackend(destReplica.BackendId)
	if destBackend == nil {
		j.setError(xerror.XWrapf(errBackendNotFound, "backend id: %d", destReplica.BackendId))
		return false
	}
	destTabletId := destReplica.TabletId

	destRpc, err := h.ingestJob.ccrJob.factory.NewBeRpc(destBackend)
	if err != nil {
		j.setError(err)
		return false
	}
	srcBackendId := srcReplica.BackendId
	srcBackend := j.GetSrcBackend(srcBackendId)
	if srcBackend == nil {
		j.setError(xerror.XWrapf(errBackendNotFound, "backend id: %d", srcBackendId))
		return false
	}
	loadId := ttypes.NewTUniqueId()
	loadId.SetHi(-1)
	loadId.SetLo(-1)

	// for txn insert
	txnId := j.txnId
	if destStid != 0 {
		txnId = destStid
	}
	req := &bestruct.TIngestBinlogRequest{
		TxnId:          utils.ThriftValueWrapper(txnId),
		RemoteTabletId: utils.ThriftValueWrapper[int64](srcTablet.Id),
		BinlogVersion:  utils.ThriftValueWrapper(binlogVersion),
		RemoteHost:     utils.ThriftValueWrapper(srcBackend.Host),
		RemotePort:     utils.ThriftValueWrapper(srcBackend.GetHttpPortStr()),
		PartitionId:    utils.ThriftValueWrapper[int64](destPartitionId),
		LocalTabletId:  utils.ThriftValueWrapper[int64](destTabletId),
		LoadId:         loadId,
	}
	commitInfo := &ttypes.TTabletCommitInfo{
		TabletId:  destTabletId,
		BackendId: destBackend.Id,
	}
	cwind := h.ingestJob.ccrJob.concurrencyManager.GetWindow(destBackend.Id)

	h.wg.Add(1)
	go func() {
		defer h.wg.Done()

		gls.ResetGls(gls.GoID(), map[any]any{"job": j.ccrJob.Name})
		defer gls.DeleteGls(gls.GoID())

		cwind.Acquire()
		defer cwind.Release()

		var options []rpc.BeRpcOption
		if h.deltaRows > 0 {
			// estimate downloading time according to delta rows
			estimatedBytes := h.deltaRows * 1024         // each row 1KB
			estimatedDownloadSpeed := int64(1024 * 1024) // a slow download speed 1MB/s
			estimatedElapsed := estimatedBytes / estimatedDownloadSpeed
			estimatedDuration := time.Duration(estimatedElapsed) * time.Second
			if estimatedDuration > time.Hour {
				estimatedDuration = time.Hour
			}
			if estimatedDuration > rpc.RpcTimeout {
				options = append(options, rpc.WithBeRpcTimeout(estimatedDuration))
			}
		}

		resp, err := destRpc.IngestBinlog(ctx, req, options...)
		if err != nil {
			j.setError(err)
			return
		}

		log.Tracef("txn %d tablet ingest binlog resp: %v", j.txnId, resp)
		if !resp.IsSetStatus() {
			err = xerror.Errorf(xerror.BE, "ingest resp status not set, req: %+v", req)
			j.setError(err)
			return
		} else if resp.Status.StatusCode != tstatus.TStatusCode_OK {
			err = xerror.Errorf(xerror.BE, "ingest error, req %v, resp status code: %v, msg: %v", req, resp.Status.StatusCode, resp.Status.ErrorMsgs)
			j.setError(err)
			return
		} else {
			h.appendCommitInfos(commitInfo)

			// for txn insert
			if destStid != 0 {
				h.appendSubTxnCommitInfos(destStid, h.destTableId, commitInfo)
			}
		}
	}()

	return true
}

func (h *tabletIngestBinlogHandler) handle(ctx context.Context) {
	log.Tracef("txn %d, tablet ingest binlog, src tablet id: %d, dest tablet id: %d, total %d replicas",
		h.ingestJob.txnId, h.srcTablet.Id, h.destTablet.Id, h.srcTablet.ReplicaMetas.Len())

	// all src replicas version > binlogVersion
	srcReplicas := make([]*ReplicaMeta, 0, h.srcTablet.ReplicaMetas.Len())
	h.srcTablet.ReplicaMetas.Scan(func(srcReplicaId int64, srcReplica *ReplicaMeta) bool {
		if srcReplica.Version >= h.binlogVersion {
			srcReplicas = append(srcReplicas, srcReplica)
		}
		return true
	})

	if len(srcReplicas) == 0 {
		h.ingestJob.setError(xerror.Errorf(xerror.Meta, "no src replica version > %d", h.binlogVersion))
		return
	}

	srcReplicaIndex := 0
	h.destTablet.ReplicaMetas.Scan(func(destReplicaId int64, destReplica *ReplicaMeta) bool {
		// round robbin
		srcReplica := srcReplicas[srcReplicaIndex%len(srcReplicas)]
		srcReplicaIndex++
		return h.handleReplica(ctx, srcReplica, destReplica)
	})
	h.wg.Wait()

	h.ingestJob.appendCommitInfos(h.CommitInfos()...)
	// for txn insert
	if h.stid != 0 {
		commitInfos := h.SubTxnToCommitInfos()[h.stid]
		h.ingestJob.appendSubTxnCommitInfos(h.stid, h.destTableId, commitInfos...)
	}
}

type IngestContext struct {
	context.Context
	commitSeq    int64
	txnId        int64
	tableRecords []*record.TableRecord
	tableMapping map[int64]int64
	stidMapping  map[int64]int64
}

func NewIngestContext(commitSeq, txnId int64, tableRecords []*record.TableRecord,
	tableMapping map[int64]int64, stidMapping map[int64]int64) *IngestContext {
	return &IngestContext{
		Context:      context.Background(),
		commitSeq:    commitSeq,
		txnId:        txnId,
		tableRecords: tableRecords,
		tableMapping: tableMapping,
		stidMapping:  stidMapping,
	}
}

type IngestBinlogJob struct {
	ccrJob  *Job // ccr job
	factory *Factory

	tableMapping map[int64]int64
	srcMeta      IngestBinlogMetaer
	destMeta     IngestBinlogMetaer
	stidMap      map[int64]int64

	commitSeq    int64
	txnId        int64
	tableRecords []*record.TableRecord

	srcBackendMap  map[int64]*base.Backend
	destBackendMap map[int64]*base.Backend

	tabletIngestJobs []*tabletIngestBinlogHandler

	*commitInfosCollector
	*subTxnInfosCollector

	// restore reuse: the source state tokens of the target partitions ingested
	ccrSources     []*festruct.TCcrPartitionSource
	ccrSourcesLock sync.Mutex

	err     error
	errLock sync.RWMutex

	wg sync.WaitGroup
}

func NewIngestBinlogJob(ctx context.Context, ccrJob *Job) (*IngestBinlogJob, error) {
	// convert ctx to IngestContext
	ingestCtx, ok := ctx.(*IngestContext)
	if !ok {
		return nil, xerror.Errorf(xerror.Normal, "invalid context type: %T", ctx)
	}

	return &IngestBinlogJob{
		ccrJob:  ccrJob,
		factory: ccrJob.factory,

		tableMapping: ingestCtx.tableMapping,
		commitSeq:    ingestCtx.commitSeq,
		txnId:        ingestCtx.txnId,
		tableRecords: ingestCtx.tableRecords,
		stidMap:      ingestCtx.stidMapping,

		commitInfosCollector: newCommitInfosCollector(),
		subTxnInfosCollector: newSubTxnInfosCollector(),
	}, nil
}

func (j *IngestBinlogJob) GetSrcBackend(srcBackendId int64) *base.Backend {
	srcBackend, ok := j.srcBackendMap[srcBackendId]
	if !ok {
		return nil
	}
	return srcBackend
}

func (j *IngestBinlogJob) GetDestBackend(destBackendId int64) *base.Backend {
	destBackend, ok := j.destBackendMap[destBackendId]
	if !ok {
		return nil
	}
	return destBackend
}

func (j *IngestBinlogJob) GetTabletCommitInfos() []*ttypes.TTabletCommitInfo {
	return j.commitInfos
}

// CcrPartitionSources returns the source state tokens of the target partitions this job ingests into.
func (j *IngestBinlogJob) CcrPartitionSources() []*festruct.TCcrPartitionSource {
	j.ccrSourcesLock.Lock()
	defer j.ccrSourcesLock.Unlock()
	return j.ccrSources
}

func (j *IngestBinlogJob) addCcrPartitionSource(destPartitionId int64, partitionRecord record.PartitionRecord) {
	// a transaction of sub transactions gets no token on the target, see DatabaseTransactionMgr#assignStateTokens
	if partitionRecord.Stid > 0 || partitionRecord.Token == "" || partitionRecord.PrevToken == "" {
		return
	}
	src := festruct.NewTCcrPartitionSource()
	targetId := destPartitionId
	srcId := partitionRecord.Id
	srcVersion := partitionRecord.Version
	prevToken := partitionRecord.PrevToken
	token := partitionRecord.Token
	src.TargetPartitionId = &targetId
	src.SrcPartitionId = &srcId
	src.SrcVersion = &srcVersion
	src.PrevToken = &prevToken
	src.Token = &token
	j.ccrSourcesLock.Lock()
	defer j.ccrSourcesLock.Unlock()
	j.ccrSources = append(j.ccrSources, src)
}

func (j *IngestBinlogJob) GetSubTxnInfos() []*festruct.TSubTxnInfo {
	return j.SubTxnInfos()
}

func (j *IngestBinlogJob) setError(err error) {
	j.errLock.Lock()
	defer j.errLock.Unlock()

	j.err = err
}

func (j *IngestBinlogJob) Error() error {
	j.errLock.RLock()
	defer j.errLock.RUnlock()

	return j.err
}

type prepareIndexArg struct {
	binlogVersion   int64
	srcTableId      int64
	stid            int64
	srcPartitionId  int64
	destTableId     int64
	destPartitionId int64
	srcIndexMeta    *IndexMeta
	destIndexMeta   *IndexMeta
	deltaRows       map[int64]int64
}

func (j *IngestBinlogJob) prepareIndex(arg *prepareIndexArg) {
	log.Tracef("txn %d ingest binlog: prepare index %s, src %d, dest %d",
		j.txnId, arg.srcIndexMeta.Name, arg.srcIndexMeta.Id, arg.destIndexMeta.Id)

	// Step 1: check tablets
	srcTablets, err := j.srcMeta.GetTablets(arg.srcTableId, arg.srcPartitionId, arg.srcIndexMeta.Id)
	if err != nil {
		j.setError(err)
		return
	}

	destTablets, err := j.destMeta.GetTablets(arg.destTableId, arg.destPartitionId, arg.destIndexMeta.Id)
	if err != nil {
		j.setError(err)
		return
	}

	if srcTablets.Len() != destTablets.Len() {
		j.setError(xerror.Errorf(xerror.Meta, "src tablets length: %v not equal to dest tablets length: %v", srcTablets.Len(), destTablets.Len()))
		return
	}

	if srcTablets.Len() == 0 {
		log.Warnf("txn %d ingest binlog: src tablets length: 0, skip", j.txnId)
		return
	}

	srcIter := srcTablets.Iter()
	if !srcIter.First() {
		j.setError(xerror.Errorf(xerror.Meta, "src tablets First() failed"))
		return
	}

	destIter := destTablets.Iter()
	if !destIter.First() {
		j.setError(xerror.Errorf(xerror.Meta, "dest tablets First() failed"))
		return
	}

	// Step 2: add tablet ingest jobs
	for {
		srcTablet := srcIter.Value()
		destTablet := destIter.Value()
		tabletIngestBinlogHandler := &tabletIngestBinlogHandler{
			ingestJob:       j,
			stid:            arg.stid,
			binlogVersion:   arg.binlogVersion,
			srcTablet:       srcTablet,
			destTablet:      destTablet,
			destPartitionId: arg.destPartitionId,
			destTableId:     arg.destTableId,
			deltaRows:       arg.deltaRows[srcTablet.Id],

			commitInfosCollector: newCommitInfosCollector(),
			subTxnInfosCollector: newSubTxnInfosCollector(),
		}
		j.tabletIngestJobs = append(j.tabletIngestJobs, tabletIngestBinlogHandler)

		if !srcIter.Next() {
			break
		} else {
			destIter.Next()
		}
	}
}

func (j *IngestBinlogJob) preparePartition(srcTableId, destTableId int64,
	partitionRecord record.PartitionRecord, indexIds []int64, deltaRows map[int64]int64) {
	log.Tracef("txn %d ingest binlog: prepare partition: %v", j.txnId, partitionRecord)
	// 废弃 preparePartition， 上面index的那部分是这里的实现
	// 还是要求一下和下游对齐的index length，这个是不可以recover的
	// 思考那些是recover用的，主要就是tablet那块的

	if len(indexIds) == 0 {
		j.setError(xerror.Errorf(xerror.Meta, "index ids is empty"))
		return
	}

	job := j.ccrJob

	srcPartitionId := partitionRecord.Id
	srcPartitionRange := partitionRecord.Range
	sourceStid := partitionRecord.Stid
	stidMap := j.stidMap
	destPartitionId, err := j.destMeta.GetPartitionIdByRange(destTableId, srcPartitionRange)
	if err != nil {
		j.setError(err)
		return
	}
	j.addCcrPartitionSource(destPartitionId, partitionRecord)

	// Step 1: check index id
	srcIndexIdMap, err := j.srcMeta.GetIndexIdMap(srcTableId, srcPartitionId)
	if err != nil {
		j.setError(err)
		return
	}
	destIndexNameMap, destBaseIndex, err := j.destMeta.GetIndexNameMap(destTableId, destPartitionId)
	if err != nil {
		j.setError(err)
		return
	}

	getSrcIndexName := func(ccrJob *Job, srcIndexMeta *IndexMeta) string {
		srcIndexName := srcIndexMeta.Name
		if ccrJob.SyncType == TableSync && srcIndexName == ccrJob.Src.Table {
			return ccrJob.Dest.Table
		} else if srcIndexMeta.IsBaseIndex {
			return destBaseIndex.Name
		} else {
			return srcIndexName
		}
	}

	for _, indexId := range indexIds {
		if _, ok := j.ccrJob.Extra.DroppedIndexes[indexId]; ok || j.srcMeta.IsIndexDropped(indexId) {
			continue
		}
		if featureFilterShadowIndexesUpsert {
			if _, ok := j.ccrJob.progress.ShadowIndexes[indexId]; ok {
				continue
			}
		}
		srcIndexMeta, ok := srcIndexIdMap[indexId]
		if !ok {
			log.Warnf("index id %d not found in src meta, dropped indexes %v, shadow indexes %v, src meta dropped indexes: %v",
				indexId, j.ccrJob.Extra.DroppedIndexes, j.ccrJob.progress.ShadowIndexes, j.srcMeta.GetDroppedIndexMap())
			j.setError(xerror.Errorf(xerror.Meta, "index id %v not found in src meta", indexId))
			return
		}

		srcIndexName := getSrcIndexName(job, srcIndexMeta)
		if _, ok := destIndexNameMap[srcIndexName]; !ok {
			j.setError(xerror.Errorf(xerror.Meta,
				"index name %v not found in dest meta, is base index: %t, src index id: %d, shadow indexes %v",
				srcIndexName, srcIndexMeta.IsBaseIndex, indexId, j.ccrJob.progress.ShadowIndexes))
			return
		}
	}

	// Step 2: prepare indexes
	prepareIndexArg := prepareIndexArg{
		binlogVersion:   partitionRecord.Version,
		srcTableId:      srcTableId,
		stid:            stidMap[sourceStid],
		srcPartitionId:  srcPartitionId,
		destTableId:     destTableId,
		destPartitionId: destPartitionId,
		deltaRows:       deltaRows,
	}
	droppedIndexes := []int64{}
	for _, indexId := range indexIds {
		if _, ok := j.ccrJob.Extra.DroppedIndexes[indexId]; ok || j.srcMeta.IsIndexDropped(indexId) {
			log.Infof("txn %d ingest binlog: skip the dropped index %d", j.txnId, indexId)
			droppedIndexes = append(droppedIndexes, indexId)
			continue
		}
		if featureFilterShadowIndexesUpsert {
			if _, ok := j.ccrJob.progress.ShadowIndexes[indexId]; ok {
				log.Infof("txn %d ingest binlog: skip the shadow index %d", j.txnId, indexId)
				continue
			}
		}

		srcIndexMeta := srcIndexIdMap[indexId]
		destIndexMeta := destIndexNameMap[getSrcIndexName(job, srcIndexMeta)]
		prepareIndexArg.srcIndexMeta = srcIndexMeta
		prepareIndexArg.destIndexMeta = destIndexMeta
		j.prepareIndex(&prepareIndexArg)
		if j.Error() != nil {
			return
		}
	}

	if len(droppedIndexes) > 0 && len(droppedIndexes) != len(indexIds) {
		var sb strings.Builder
		for indexId, commitSeq := range j.srcMeta.GetDroppedIndexMap() {
			sb.WriteString(fmt.Sprintf("%d=%d", indexId, commitSeq))
			if sb.Len() != 0 {
				sb.WriteString(", ")
			}
		}
		log.Warnf("txn %d ingest binlog: not all indexes are dropped, skip indexes: %v, total indexes: %v, src dropped indexes: [%s]",
			j.txnId, droppedIndexes, indexIds, sb.String())
	}
}

func (j *IngestBinlogJob) prepareTable(tableRecord *record.TableRecord) {
	log.Tracef("txn %d ingest binlog: prepare table: %d", j.txnId, tableRecord.Id)
	if j.srcMeta.IsTableDropped(tableRecord.Id) {
		log.Infof("txn %d ingest binlog: skip the dropped table %d", j.txnId, tableRecord.Id)
		return
	}

	if len(tableRecord.PartitionRecords) == 0 {
		j.setError(xerror.Errorf(xerror.Meta, "partition records is empty"))
		return
	}

	job := j.ccrJob
	// TODO: check it before ingestBinlog
	var srcTableId int64
	var destTableId int64

	// TODO: maybe use defer to setError
	var err error
	switch job.SyncType {
	case TableSync:
		srcTableId = job.Src.TableId
		destTableId = job.Dest.TableId
	case DBSync:
		srcTableId = tableRecord.Id
		destTableId, err = job.GetDestTableIdBySrc(tableRecord.Id)
		if err != nil {
			break
		}
	default:
		err = xerror.Panicf(xerror.Normal, "invalid sync type: %s", job.SyncType)
	}
	if err != nil {
		j.setError(err)
		return
	}

	// Step 1: check all partitions in partition records are in src/dest cluster
	srcPartitionMap, err := j.srcMeta.GetPartitionRangeMap(srcTableId)
	if err != nil {
		j.setError(err)
		return
	}
	destPartitionMap, err := j.destMeta.GetPartitionRangeMap(destTableId)
	if err != nil {
		j.setError(err)
		return
	}
	for _, partitionRecord := range tableRecord.PartitionRecords {
		if partitionRecord.IsTemp || j.srcMeta.IsPartitionDropped(partitionRecord.Id) {
			continue
		}
		rangeKey := partitionRecord.Range
		if _, ok := srcPartitionMap[rangeKey]; !ok {
			log.Debugf("the expected partition range: '%s', the source partition map: %v", rangeKey, srcPartitionMap)
			err = xerror.Errorf(xerror.Meta, "partition range: %s not in src cluster", rangeKey)
			j.setError(err)
			return
		}
		if _, ok := destPartitionMap[rangeKey]; !ok {
			log.Debugf("the expected partition range: '%s', the dest partition map: %v", rangeKey, destPartitionMap)
			err = xerror.Errorf(xerror.Meta, "partition range: %s not in dest cluster", rangeKey)
			j.setError(err)
			return
		}
	}

	// Step 2: prepare partitions
	for _, partitionRecord := range tableRecord.PartitionRecords {
		if partitionRecord.IsTemp {
			log.Debugf("skip ingest binlog to an temp partition, id: %d range: %s, version: %d",
				partitionRecord.Id, partitionRecord.Range, partitionRecord.Version)
			continue
		}
		if j.srcMeta.IsPartitionDropped(partitionRecord.Id) {
			log.Infof("txn %d skip the dropped partition %d, range: %s, version: %d",
				j.txnId, partitionRecord.Id, partitionRecord.Range, partitionRecord.Version)
			continue
		}
		j.preparePartition(srcTableId, destTableId, partitionRecord, tableRecord.IndexIds, tableRecord.DeltaRows)
		if j.Error() != nil {
			return
		}
	}
}

func (j *IngestBinlogJob) prepareBackendMap() {
	log.Tracef("txn %d ingest binlog: prepare backend map", j.txnId)

	var err error
	j.srcBackendMap, err = j.srcMeta.GetBackendMap()
	if err != nil {
		j.setError(err)
		return
	}

	j.destBackendMap, err = j.destMeta.GetBackendMap()
	if err != nil {
		j.setError(err)
		return
	}
}

func (j *IngestBinlogJob) prepareTabletIngestJobs() {
	log.Tracef("txn %d ingest binlog: prepare tablet ingest jobs, table length: %d", j.txnId, len(j.tableRecords))

	j.tabletIngestJobs = make([]*tabletIngestBinlogHandler, 0)
	for _, tableRecord := range j.tableRecords {
		j.prepareTable(tableRecord)
		err := j.Error()
		if err != nil {
			if xerror.IsCategory(err, xerror.Meta) {
				log.Warnf("txn %d ingest binlog: prepare table %d failed, err: %v, dropped tables %v, dropped partitions %v, dropped indexes %v",
					j.txnId, tableRecord.Id, err, j.srcMeta.GetDroppedTableMap(), j.srcMeta.GetDroppedPartitionMap(), j.srcMeta.GetDroppedIndexMap())
			}
			return
		}
	}
}

func (j *IngestBinlogJob) runTabletIngestJobs(ctx context.Context) {
	log.Infof("txn %d ingest binlog: run %d tablet ingest jobs", j.txnId, len(j.tabletIngestJobs))
	for _, tabletIngestJob := range j.tabletIngestJobs {
		j.wg.Add(1)
		go func(tabletIngestJob *tabletIngestBinlogHandler) {
			tabletIngestJob.handle(ctx)
			j.wg.Done()
		}(tabletIngestJob)
	}
	j.wg.Wait()
}

// isCachedSrcMetaUsable validates that a cached src ThriftMeta still covers all
// hot tables/partitions/indexes in j.tableRecords and that every source tablet
// has at least one replica whose version >= partitionRecord.Version.
//
// structuralMismatch is true when a table/partition/index is missing from the
// cached snapshot (indicating topology drift rather than just a newer binlog
// version on the same hot partition).
func (j *IngestBinlogJob) isCachedSrcMetaUsable(srcMeta *ThriftMeta) (usable bool, structuralMismatch bool) {
	if srcMeta == nil {
		return false, false
	}

	job := j.ccrJob
	for _, tableRecord := range j.tableRecords {
		if srcMeta.IsTableDropped(tableRecord.Id) {
			continue
		}
		if len(tableRecord.PartitionRecords) == 0 || len(tableRecord.IndexIds) == 0 {
			return false, true
		}

		var srcTableId int64
		switch job.SyncType {
		case TableSync:
			srcTableId = job.Src.TableId
		case DBSync:
			srcTableId = tableRecord.Id
		default:
			return false, true
		}

		srcPartitionMap, err := srcMeta.GetPartitionRangeMap(srcTableId)
		if err != nil {
			return false, true
		}

		for _, partitionRecord := range tableRecord.PartitionRecords {
			if partitionRecord.IsTemp || srcMeta.IsPartitionDropped(partitionRecord.Id) {
				continue
			}
			if _, ok := srcPartitionMap[partitionRecord.Range]; !ok {
				return false, true
			}

			srcIndexIdMap, err := srcMeta.GetIndexIdMap(srcTableId, partitionRecord.Id)
			if err != nil {
				return false, true
			}

			for _, indexId := range tableRecord.IndexIds {
				if _, ok := job.Extra.DroppedIndexes[indexId]; ok || srcMeta.IsIndexDropped(indexId) {
					continue
				}
				if featureFilterShadowIndexesUpsert && job.progress != nil {
					if _, ok := job.progress.ShadowIndexes[indexId]; ok {
						continue
					}
				}
				if _, ok := srcIndexIdMap[indexId]; !ok {
					return false, true
				}

				srcTablets, err := srcMeta.GetTablets(srcTableId, partitionRecord.Id, indexId)
				if err != nil {
					return false, true
				}
				iter := srcTablets.Iter()
				for ok := iter.First(); ok; ok = iter.Next() {
					srcTablet := iter.Value()
					hasFreshReplica := false
					srcTablet.ReplicaMetas.Scan(func(_ int64, srcReplica *ReplicaMeta) bool {
						if srcReplica.Version >= partitionRecord.Version {
							hasFreshReplica = true
							return false
						}
						return true
					})
					if !hasFreshReplica {
						return false, false
					}
				}
			}
		}
	}

	return true, false
}

// isCachedDestMetaUsable validates that a cached dest ThriftMeta still covers
// all hot partitions (and, when srcMeta is available, matching indexes/tablets)
// required by j.tableRecords.
func (j *IngestBinlogJob) isCachedDestMetaUsable(srcMeta, destMeta *ThriftMeta) bool {
	if destMeta == nil {
		return false
	}

	job := j.ccrJob
	for _, tableRecord := range j.tableRecords {
		if srcMeta != nil && srcMeta.IsTableDropped(tableRecord.Id) {
			continue
		}

		var srcTableId, destTableId int64
		switch job.SyncType {
		case TableSync:
			srcTableId = job.Src.TableId
			destTableId = job.Dest.TableId
		case DBSync:
			srcTableId = tableRecord.Id
			var ok bool
			destTableId, ok = j.tableMapping[tableRecord.Id]
			if !ok {
				return false
			}
		default:
			return false
		}

		destPartitionMap, err := destMeta.GetPartitionRangeMap(destTableId)
		if err != nil {
			return false
		}

		for _, partitionRecord := range tableRecord.PartitionRecords {
			if partitionRecord.IsTemp {
				continue
			}
			if srcMeta != nil && srcMeta.IsPartitionDropped(partitionRecord.Id) {
				continue
			}

			destPart, ok := destPartitionMap[partitionRecord.Range]
			if !ok {
				return false
			}
			destIndexNameMap, destBaseIndex, err := destMeta.GetIndexNameMap(destTableId, destPart.Id)
			if err != nil {
				return false
			}

			if srcMeta != nil {
				srcIndexIdMap, err := srcMeta.GetIndexIdMap(srcTableId, partitionRecord.Id)
				if err != nil {
					return false
				}
				for _, indexId := range tableRecord.IndexIds {
					if _, ok := job.Extra.DroppedIndexes[indexId]; ok || srcMeta.IsIndexDropped(indexId) {
						continue
					}
					if featureFilterShadowIndexesUpsert && job.progress != nil {
						if _, ok := job.progress.ShadowIndexes[indexId]; ok {
							continue
						}
					}
					srcIndexMeta, ok := srcIndexIdMap[indexId]
					if !ok {
						return false
					}
					destIndexName := srcIndexMeta.Name
					if job.SyncType == TableSync && destIndexName == job.Src.Table {
						destIndexName = job.Dest.Table
					} else if srcIndexMeta.IsBaseIndex {
						destIndexName = destBaseIndex.Name
					}
					destIndexMeta, ok := destIndexNameMap[destIndexName]
					if !ok {
						return false
					}
					if srcIndexMeta.TabletMetas.Len() != destIndexMeta.TabletMetas.Len() {
						return false
					}
				}
			}
		}
	}

	return true
}

func (j *IngestBinlogJob) prepareMeta() {
	log.Tracef("txn %d ingest binlog: prepare meta with %d table records", j.txnId, len(j.tableRecords))
	job := j.ccrJob
	factory := j.factory

	srcTableIds := make([]int64, 0, len(j.tableRecords))
	destTableIds := make([]int64, 0, len(j.tableRecords))

	switch job.SyncType {
	case DBSync:
		for _, tableRecord := range j.tableRecords {
			srcTableId := tableRecord.Id
			destTableId, ok := j.tableMapping[srcTableId]
			if !ok {
				err := xerror.XWrapf(errNotFoundDestMappingTableId, "src table id: %d", srcTableId)
				j.setError(err)
				return
			}
			srcTableIds = append(srcTableIds, srcTableId)
			destTableIds = append(destTableIds, destTableId)
		}
	case TableSync:
		srcTableIds = append(srcTableIds, job.Src.TableId)
		destTableIds = append(destTableIds, job.Dest.TableId)
	default:
		err := xerror.Panicf(xerror.Normal, "invalid sync type: %s", job.SyncType)
		j.setError(err)
		return
	}

	srcTableIds = normalizeTableIds(srcTableIds)
	destTableIds = normalizeTableIds(destTableIds)

	srcKey := thriftMetaCacheKey(job.Src.DbId, srcTableIds)
	destKey := thriftMetaCacheKey(job.Dest.DbId, destTableIds)

	srcMeta, srcGen, srcHit := job.thriftMetaCache.get(true, srcKey)
	destMeta, destGen, destHit := job.thriftMetaCache.get(false, destKey)

	if srcHit {
		usable, structuralMismatch := j.isCachedSrcMetaUsable(srcMeta)
		if !usable {
			srcMeta = nil
			srcHit = false
			if structuralMismatch {
				job.invalidateThriftMetaCache()
				destMeta = nil
				destHit = false
				srcGen = job.thriftMetaCache.currentGeneration()
				destGen = srcGen
			}
		}
	}

	if destHit && !j.isCachedDestMetaUsable(srcMeta, destMeta) {
		destMeta = nil
		destHit = false
	}

	if !srcHit && !destHit {
		var (
			srcErr  error
			destErr error
			wg      sync.WaitGroup
		)
		wg.Add(2)
		go func() {
			defer wg.Done()
			srcMeta, srcErr = factory.NewThriftMeta(&job.Src, job.factory, srcTableIds)
		}()
		go func() {
			defer wg.Done()
			destMeta, destErr = factory.NewThriftMeta(&job.Dest, job.factory, destTableIds)
		}()
		wg.Wait()

		if srcErr != nil {
			j.setError(srcErr)
			return
		}
		if destErr != nil {
			j.setError(destErr)
			return
		}
		job.thriftMetaCache.put(true, srcKey, srcMeta, srcGen)
		job.thriftMetaCache.put(false, destKey, destMeta, destGen)
	} else if !srcHit {
		var err error
		srcMeta, err = factory.NewThriftMeta(&job.Src, job.factory, srcTableIds)
		if err != nil {
			j.setError(err)
			return
		}
		job.thriftMetaCache.put(true, srcKey, srcMeta, srcGen)
	} else if !destHit {
		var err error
		destMeta, err = factory.NewThriftMeta(&job.Dest, job.factory, destTableIds)
		if err != nil {
			j.setError(err)
			return
		}
		job.thriftMetaCache.put(false, destKey, destMeta, destGen)
	}

	j.srcMeta = srcMeta
	j.destMeta = destMeta
}

// Apply the dropped binlogs to the dest cluster, to avoid blocking the ingest binlog.
func (j *IngestBinlogJob) applyDroppedBinlogs() {
	droppedIndexMap := j.srcMeta.GetDroppedIndexMap()
	for indexId, commitSeq := range droppedIndexMap {
		if j.ccrJob.Extra.DroppedIndexes == nil {
			j.ccrJob.Extra.DroppedIndexes = make(map[int64]any)
		}
		j.ccrJob.Extra.DroppedIndexes[indexId] = struct{}{}
		if commitSeq < j.commitSeq {
			// ignore the binlog that has been committed
			continue
		}

		if _, ok := j.ccrJob.Extra.AppliedBinlogs[commitSeq]; ok {
			continue
		}

		binlog, err := j.ccrJob.GetSpecifiedBinlog(commitSeq)
		if err != nil {
			j.setError(err)
			return
		}

		if binlog.GetType() == festruct.TBinlogType_BARRIER {
			barrierLog, err := record.NewBarrierLogFromJson(binlog.GetData())
			if err != nil {
				j.setError(err)
				return
			}

			if barrierLog.Binlog != "" {
				// keep compatible with old version
				binlogType := festruct.TBinlogType(barrierLog.BinlogType)
				newBinlog := festruct.NewTBinlog()
				newBinlog.SetCommitSeq(utils.ThriftValueWrapper(binlog.GetCommitSeq()))
				newBinlog.SetTimestamp(utils.ThriftValueWrapper(binlog.GetTimestamp()))
				newBinlog.SetType(&binlogType)
				newBinlog.SetDbId(utils.ThriftValueWrapper(binlog.GetDbId()))
				newBinlog.SetData(&barrierLog.Binlog)
				newBinlog.SetTableIds(binlog.GetTableIds())
				binlog = newBinlog
			}
		}

		if binlog.GetType() == festruct.TBinlogType_ALTER_JOB {
			log.Infof("txn %d ingest binlog: trigger new partial snapshot by alter job binlog, commitSeq: %d", j.txnId, commitSeq)
			alterJobRecord, err := record.NewAlterJobV2FromJson(binlog.GetData())
			if err != nil {
				j.setError(err)
				return
			}

			if !isMatchTableId(j.tableRecords, alterJobRecord.TableId) {
				log.Tracef("txn %d ingest binlog: skip alter job binlog, table id %d not in table records", j.txnId, alterJobRecord.TableId)
				continue
			}

			j.ccrJob.invalidateThriftMetaCache()
			j.ccrJob.Extra.PartialSnapshotParams = &PartialSnapshotParams{
				TableId:    alterJobRecord.TableId,
				TableName:  alterJobRecord.TableName,
				Partitions: nil,
				Replace:    true,
				IsView:     false,
			}
			j.setError(errTriggerPartialSnapshot)
			return
		}

		if binlog.GetType() != festruct.TBinlogType_DROP_ROLLUP {
			log.Tracef("txn %d ingest binlog: skip drop binlog %s data %s", j.txnId, binlog.GetType(), binlog.GetData())
			continue
		} else {
			dropRollupRecord, err := record.NewDropRollupFromJson(binlog.GetData())
			if err != nil {
				j.setError(err)
				return
			}
			if !isMatchTableId(j.tableRecords, dropRollupRecord.TableId) {
				log.Tracef("txn %d ingest binlog: skip drop rollup binlog, table id %d not in table records", j.txnId, dropRollupRecord.TableId)
				continue
			}
		}

		// Apply the drop rollup binlog to the dest cluster
		log.Infof("txn %d ingest binlog: apply drop rollup binlog, commitSeq: %d", j.txnId, commitSeq)
		j.ccrJob.invalidateThriftMetaCache()
		allowNotExists := true
		err = j.ccrJob.handleDropRollup(binlog, allowNotExists)
		if err != nil {
			j.setError(err)
			return
		}

		if j.ccrJob.Extra.AppliedBinlogs == nil {
			j.ccrJob.Extra.AppliedBinlogs = make(map[int64]any)
		}
		j.ccrJob.Extra.AppliedBinlogs[commitSeq] = struct{}{}
	}
}

func (j *IngestBinlogJob) Run() {
	j.Prepare()
	if err := j.Error(); err != nil {
		return
	}
	j.Ingest(context.Background())
}

func (j *IngestBinlogJob) Prepare() {
	steps := []func(){
		j.prepareMeta,
		j.applyDroppedBinlogs,
		j.prepareBackendMap,
		j.prepareTabletIngestJobs,
	}
	for _, step := range steps {
		step()
		if err := j.Error(); err != nil {
			j.ccrJob.invalidateThriftMetaCache()
			return
		}
	}
}

func isMatchTableId(tableRecords []*record.TableRecord, tableId int64) bool {
	for _, tableRecord := range tableRecords {
		if tableRecord.Id == tableId {
			return true
		}
	}
	return false
}

func (j *IngestBinlogJob) Ingest(ctx context.Context) {
	j.runTabletIngestJobs(ctx)
	if j.Error() != nil {
		j.ccrJob.invalidateThriftMetaCache()
	}
}
