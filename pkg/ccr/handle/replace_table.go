package handle

import (
	"github.com/selectdb/ccr_syncer/pkg/ccr"
	"github.com/selectdb/ccr_syncer/pkg/ccr/record"
	festruct "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/frontendservice"
)

func init() {
	ccr.RegisterJobHandle[*record.ReplaceTableRecord](festruct.TBinlogType_REPLACE_TABLE, &ReplaceTableHandle{})
}

type ReplaceTableHandle struct {
}

func (h *ReplaceTableHandle) IsBinlogCommitted(j *ccr.Job, r *record.ReplaceTableRecord) (bool, error) {
	return j.IsReplaceTableBinlogCommitted(j.GetJobProgress().UnknownCommitSeq, r)
}

func (h *ReplaceTableHandle) IsIdempotent() bool {
	return false
}

func (h *ReplaceTableHandle) Handle(j *ccr.Job, commitSeq int64, record *record.ReplaceTableRecord) error {
	return j.HandleReplaceTableRecord(commitSeq, record)
}
