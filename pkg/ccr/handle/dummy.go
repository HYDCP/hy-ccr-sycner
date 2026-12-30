package handle

import (
	"fmt"

	"github.com/selectdb/ccr_syncer/pkg/ccr"
	"github.com/selectdb/ccr_syncer/pkg/ccr/record"
	festruct "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/frontendservice"
	log "github.com/sirupsen/logrus"
)

func init() {
	ccr.RegisterJobHandle[*record.Dummy](festruct.TBinlogType_DUMMY, &DummyHandle{})
}

type DummyHandle struct {
	// DUMMY triggers a full sync snapshot; if crashed before NewSnapshot persisted,
	// it must be re-executed instead of being skipped as committed.
	IdempotentJobHandle[*record.Dummy]
}

func (h *DummyHandle) Handle(j *ccr.Job, commitSeq int64, dummy *record.Dummy) error {
	info := fmt.Sprintf("handle dummy binlog, need full sync. SyncType: %v, seq: %v", j.SyncType, commitSeq)
	log.Infof("%s", info)

	return j.NewSnapshot(commitSeq, info)
}
