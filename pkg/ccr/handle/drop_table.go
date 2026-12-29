package handle

import (
	"github.com/selectdb/ccr_syncer/pkg/ccr"
	"github.com/selectdb/ccr_syncer/pkg/ccr/record"
	festruct "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/frontendservice"
)

func init() {
	ccr.RegisterJobHandle[*record.DropTable](festruct.TBinlogType_DROP_TABLE, &DropTableHandle{})
}

type DropTableHandle struct {
	// The drop table binlog is idempotent
	IdempotentJobHandle[*record.DropTable]
}

func (h *DropTableHandle) Handle(j *ccr.Job, commitSeq int64, dropTable *record.DropTable) error {
	return j.HandleDropTableRecord(commitSeq, dropTable)
}
