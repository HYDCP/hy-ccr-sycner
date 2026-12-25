package handle

import (
	"github.com/selectdb/ccr_syncer/pkg/ccr"
	"github.com/selectdb/ccr_syncer/pkg/ccr/record"
	festruct "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/frontendservice"
)

func init() {
	ccr.RegisterJobHandle[*record.CreateTable](festruct.TBinlogType_CREATE_TABLE, &CreateTableHandle{})
}

type CreateTableHandle struct {
	IdempotentJobHandle[*record.CreateTable]
}

func (h *CreateTableHandle) Handle(j *ccr.Job, commitSeq int64, createTable *record.CreateTable) error {
	return j.ApplyCreateTable(commitSeq, createTable)
}
