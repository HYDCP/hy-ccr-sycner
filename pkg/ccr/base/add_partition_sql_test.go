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
package base

import (
	"testing"

	"github.com/selectdb/ccr_syncer/pkg/ccr/record"
	"github.com/stretchr/testify/require"
)

func TestCorrectAddPartitionSql_NoDuplicateIfNotExists(t *testing.T) {
	testCases := []struct {
		name      string
		sql       string
		isTemp    bool
		wantEqual string
	}{
		{
			name:      "add_partition_without_if_not_exists",
			sql:       `ALTER TABLE ` + "`dest_db`.`t1`" + ` ADD PARTITION p1 VALUES LESS THAN ("2025-01-01") DISTRIBUTED BY RANDOM BUCKETS 8`,
			isTemp:    false,
			wantEqual: `ALTER TABLE ` + "`dest_db`.`t1`" + ` ADD PARTITION IF NOT EXISTS p1 VALUES LESS THAN ("2025-01-01") DISTRIBUTED BY RANDOM BUCKETS 8`,
		},
		{
			name:      "add_partition_already_has_if_not_exists",
			sql:       `ALTER TABLE ` + "`dest_db`.`t1`" + ` ADD PARTITION IF NOT EXISTS p1 VALUES LESS THAN ("2025-01-01") DISTRIBUTED BY RANDOM BUCKETS 8`,
			isTemp:    false,
			wantEqual: `ALTER TABLE ` + "`dest_db`.`t1`" + ` ADD PARTITION IF NOT EXISTS p1 VALUES LESS THAN ("2025-01-01") DISTRIBUTED BY RANDOM BUCKETS 8`,
		},
		{
			name:      "add_partition_lowercase_if_not_exists",
			sql:       `ALTER TABLE ` + "`dest_db`.`t1`" + ` add partition if not exists p1 VALUES LESS THAN ("2025-01-01")`,
			isTemp:    false,
			wantEqual: `ALTER TABLE ` + "`dest_db`.`t1`" + ` add partition if not exists p1 VALUES LESS THAN ("2025-01-01")`,
		},
		{
			name:      "temp_partition_without_temp_or_if_not_exists",
			sql:       `ALTER TABLE ` + "`dest_db`.`t1`" + ` ADD PARTITION p1 VALUES LESS THAN ("2025-01-01")`,
			isTemp:    true,
			wantEqual: `ALTER TABLE ` + "`dest_db`.`t1`" + ` ADD TEMPORARY PARTITION IF NOT EXISTS p1 VALUES LESS THAN ("2025-01-01")`,
		},
		{
			name:      "temp_partition_with_existing_if_not_exists",
			sql:       `ALTER TABLE ` + "`dest_db`.`t1`" + ` ADD PARTITION IF NOT EXISTS p1 VALUES LESS THAN ("2025-01-01")`,
			isTemp:    true,
			wantEqual: `ALTER TABLE ` + "`dest_db`.`t1`" + ` ADD TEMPORARY PARTITION IF NOT EXISTS p1 VALUES LESS THAN ("2025-01-01")`,
		},
		{
			name:      "temp_partition_already_has_temp_and_if_not_exists",
			sql:       `ALTER TABLE ` + "`dest_db`.`t1`" + ` ADD TEMPORARY PARTITION IF NOT EXISTS p1 VALUES LESS THAN ("2025-01-01")`,
			isTemp:    true,
			wantEqual: `ALTER TABLE ` + "`dest_db`.`t1`" + ` ADD TEMPORARY PARTITION IF NOT EXISTS p1 VALUES LESS THAN ("2025-01-01")`,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ap := &record.AddPartition{
				TableId: 100,
				IsTemp:  tc.isTemp,
			}
			got := correctAddPartitionSql(tc.sql, ap)
			require.Equal(t, tc.wantEqual, got)
			require.NotContains(t, got, "IF NOT EXISTS IF NOT EXISTS")
		})
	}
}

func TestAddPartitionSqlEndToEndWithGetSqlAndCorrect(t *testing.T) {
	ap := &record.AddPartition{
		TableId: 100,
		Sql:     `ADD PARTITION IF NOT EXISTS p_buckets_2025 VALUES LESS THAN ("2025-01-01") PROPERTIES("storage_medium"="SSD")`,
		IsTemp:  false,
	}
	ap.Partition.DistributionInfoNew = &record.DistributionInfo{
		BucketNum: 16,
		Type:      "RANDOM",
	}

	sql := ap.GetSql("dest_db", "t1")
	corrected := correctAddPartitionSql(sql, ap)
	require.Equal(t,
		`ALTER TABLE `+"`dest_db`.`t1`"+` ADD PARTITION IF NOT EXISTS p_buckets_2025 VALUES LESS THAN ("2025-01-01") DISTRIBUTED BY RANDOM BUCKETS 16 PROPERTIES("storage_medium"="SSD")`,
		corrected,
	)
}
