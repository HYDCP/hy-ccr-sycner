package ccr

import (
	"reflect"

	"github.com/selectdb/ccr_syncer/pkg/ccr/record"
	festruct "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/frontendservice"
	"github.com/selectdb/ccr_syncer/pkg/xerror"
	log "github.com/sirupsen/logrus"
)

var (
	// A map to save all the job handles
	jobHandles = make(map[festruct.TBinlogType]JobHandleMethodTable)
)

type HandleFn func(*Job, *festruct.TBinlog) error
type CommittedFn func(*Job, *festruct.TBinlog) (bool, error)
type JobHandleMethodTable struct {
	handle    HandleFn
	committed CommittedFn
}

// A handle interface for job, to handle different binlog types
type JobHandle[T record.Record] interface {
	// Handle the binlog with the record
	Handle(job *Job, commitSeq int64, record T) error

	// Whether the binlog is idempotent
	IsIdempotent() bool

	// Check if the binlog is committed in the dest cluster
	IsBinlogCommitted(job *Job, record T) (bool, error)
}

// A function to instance a new generic record
func newGenericRecord[T record.Record]() T {
	var record T
	recordType := reflect.TypeOf(record)
	if recordType.Kind() == reflect.Ptr {
		record = reflect.New(recordType.Elem()).Interface().(T)
	} else {
		record = reflect.New(recordType).Elem().Interface().(T)
	}
	return record
}

func buildGenericHandleMethod[T record.Record](handle JobHandle[T]) HandleFn {
	return func(job *Job, binlog *festruct.TBinlog) error {
		progress := job.progress

		log.Infof("handle %s, progress prev commit seq: %d, commit seq: %d",
			binlog.GetType(), progress.PrevCommitSeq, progress.CommitSeq)

		data := binlog.GetData()
		value := newGenericRecord[T]()
		if err := value.Deserialize(data); err != nil {
			return err
		}

		tableId := value.GetTableId()
		var committed bool
		switch binlog.GetType() {
		case festruct.TBinlogType_DROP_TABLE:
			committed = job.isDropTableBinlogCommitted(tableId, progress.CommitSeq)
		case festruct.TBinlogType_REPLACE_TABLE:
			// REPLACE_TABLE involves two tables and handles its own per-table sync check inside Handle.
			_, committed = job.Extra.AppliedBinlogs[progress.CommitSeq]
		case festruct.TBinlogType_RECOVER_INFO:
			if ri, ok := any(value).(*record.RecoverInfo); ok {
				committed = job.IsRecoverInfoCommitted(ri, progress.CommitSeq)
			} else {
				committed = job.IsBinlogCommitted(tableId, progress.CommitSeq)
			}
		case festruct.TBinlogType_DROP_PARTITION:
			if dp, ok := any(value).(*record.DropPartition); ok {
				committed = job.IsDropPartitionCommitted(dp, progress.CommitSeq)
			} else {
				committed = job.IsBinlogCommitted(tableId, progress.CommitSeq)
			}
		case festruct.TBinlogType_ADD_PARTITION:
			if ap, ok := any(value).(*record.AddPartition); ok {
				committed = job.IsAddPartitionCommitted(ap, progress.CommitSeq)
			} else {
				committed = job.IsBinlogCommitted(tableId, progress.CommitSeq)
			}
		case festruct.TBinlogType_RENAME_PARTITION:
			if rp, ok := any(value).(*record.RenamePartition); ok {
				committed = job.IsRenamePartitionCommitted(rp, progress.CommitSeq)
			} else {
				committed = job.IsBinlogCommitted(tableId, progress.CommitSeq)
			}
		default:
			committed = job.IsBinlogCommitted(tableId, progress.CommitSeq)
		}
		if committed {
			// HACK: for alter job, should save the shadow indexes
			if alterJob, ok := any(value).(*record.AlterJobV2); ok {
				if !FeatureSkipRollupBinlogs && alterJob.Type == record.ALTER_JOB_ROLLUP {
					job.SaveAlterRollupShadowIndex(alterJob)
				} else if alterJob.Type == record.ALTER_JOB_SCHEMA_CHANGE {
					job.SaveSchemaChangeShadowIndexes(alterJob)
				}
			}
			return nil
		}

		commitSeq := binlog.GetCommitSeq()
		return handle.Handle(job, commitSeq, value)
	}
}

func buildGenericCommittedMethod[T record.Record](handle JobHandle[T]) CommittedFn {
	return func(job *Job, binlog *festruct.TBinlog) (bool, error) {
		if handle.IsIdempotent() {
			return false, nil
		}

		data := binlog.GetData()
		record := newGenericRecord[T]()
		if err := record.Deserialize(data); err != nil {
			return false, err
		}

		return handle.IsBinlogCommitted(job, record)
	}
}

func buildGenericHandleMethodTable[T record.Record](handle JobHandle[T]) JobHandleMethodTable {
	return JobHandleMethodTable{
		handle:    buildGenericHandleMethod(handle),
		committed: buildGenericCommittedMethod(handle),
	}
}

// Register a handle for a specific binlog type, if there is already a handle for the binlog
// type, it will be replaced
func RegisterJobHandle[T record.Record](binlogType festruct.TBinlogType, handle JobHandle[T]) {
	methodTable := buildGenericHandleMethodTable(handle)
	RegisterJobHandleMethodTable(binlogType, methodTable)
}

// Register a handle method table for a specific binlog type, if there is already a handle for
// the binlog type, it will be replaced
func RegisterJobHandleMethodTable(binlogType festruct.TBinlogType, methodTable JobHandleMethodTable) {
	jobHandles[binlogType] = methodTable
}

// Handle the binlog with the job
func HandleBinlog(job *Job, binlog *festruct.TBinlog) error {
	binlogType := binlog.GetType()
	table, ok := jobHandles[binlogType]
	if !ok {
		return xerror.Errorf(xerror.Normal, "no handle for binlog type %s", binlogType)
	}
	return table.handle(job, binlog)
}

// Check if the binlog is committed in the dest cluster
func IsBinlogCommitted(job *Job, binlog *festruct.TBinlog) (bool, error) {
	binlogType := binlog.GetType()
	handle, ok := jobHandles[binlogType]
	if !ok {
		return false, xerror.Errorf(xerror.Normal, "no handle for binlog type %s", binlogType)
	}
	return handle.committed(job, binlog)
}

// Check if the binlog type is registered
func IsJobHandleRegistered(binlogType festruct.TBinlogType) bool {
	_, ok := jobHandles[binlogType]
	return ok
}
