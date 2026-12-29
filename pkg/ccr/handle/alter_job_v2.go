package handle

import (
	"github.com/selectdb/ccr_syncer/pkg/ccr"
	"github.com/selectdb/ccr_syncer/pkg/ccr/record"
	festruct "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/frontendservice"
	"github.com/selectdb/ccr_syncer/pkg/xerror"
	log "github.com/sirupsen/logrus"
)

func init() {
	ccr.RegisterJobHandle[*record.AlterJobV2](festruct.TBinlogType_ALTER_JOB, &AlterJobV2Handle{})
}

type AlterJobV2Handle struct {
	IdempotentJobHandle[*record.AlterJobV2]
}

func (*AlterJobV2Handle) Handle(j *ccr.Job, commitSeq int64, alterJob *record.AlterJobV2) error {
	if ccr.FeatureSkipRollupBinlogs && alterJob.Type == record.ALTER_JOB_ROLLUP {
		log.Warnf("skip rollup alter job: %s", alterJob)
		return nil
	}

	if isAsyncMv, err := j.IsMaterializedViewTable(alterJob.TableId); err != nil {
		return err
	} else if isAsyncMv {
		log.Warnf("skip alter job for materialized view table %d", alterJob.TableId)
		return nil
	}

	if alterJob.Type == record.ALTER_JOB_SCHEMA_CHANGE {
		return handleSchemaChange(j, alterJob)
	} else if alterJob.Type == record.ALTER_JOB_ROLLUP {
		return handleAlterRollup(j, alterJob)
	} else {
		return xerror.Errorf(xerror.Normal, "unsupported alter job type: %s", alterJob.Type)
	}
}

func handleAlterRollup(j *ccr.Job, alterJob *record.AlterJobV2) error {
	j.SaveAlterRollupShadowIndex(alterJob)
	if !alterJob.IsFinished() {
		return nil
	}

	return j.NewPartialSnapshot(alterJob.TableId, alterJob.TableName, nil, true, false)
}

func handleSchemaChange(j *ccr.Job, alterJob *record.AlterJobV2) error {
	return j.HandleSchemaChange(alterJob)
}
