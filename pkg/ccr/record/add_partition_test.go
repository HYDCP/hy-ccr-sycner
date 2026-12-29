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
package record

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestAddPartitionGetSql(t *testing.T) {
	t.Run("preserves_PROPERTIES_after_BUCKETS_AUTO", func(t *testing.T) {
		ap := &AddPartition{
			TableId: 100,
			Sql:     `ADD PARTITION p1 VALUES LESS THAN ("2025-01-01") DISTRIBUTED BY RANDOM BUCKETS AUTO PROPERTIES("storage_medium"="SSD")`,
		}
		ap.Partition.DistributionInfoNew = &DistributionInfo{
			BucketNum: 10,
			Type:      "RANDOM",
		}
		got := ap.GetSql("dest_db", "t1")
		require.Equal(t,
			`ALTER TABLE `+"`dest_db`.`t1`"+` ADD PARTITION p1 VALUES LESS THAN ("2025-01-01") DISTRIBUTED BY RANDOM BUCKETS 10 PROPERTIES("storage_medium"="SSD")`,
			got,
		)
	})

	t.Run("partition_name_containing_buckets_still_appends_buckets", func(t *testing.T) {
		ap := &AddPartition{
			TableId: 100,
			Sql:     `ADD PARTITION p_buckets_2025 VALUES LESS THAN ("2025-01-01")`,
		}
		ap.Partition.DistributionInfoNew = &DistributionInfo{
			BucketNum: 16,
			Type:      "RANDOM",
		}
		got := ap.GetSql("dest_db", "t1")
		require.Equal(t,
			`ALTER TABLE `+"`dest_db`.`t1`"+` ADD PARTITION p_buckets_2025 VALUES LESS THAN ("2025-01-01") DISTRIBUTED BY RANDOM BUCKETS 16`,
			got,
		)
	})

	t.Run("quoted_identifier_or_literal_containing_buckets_still_appends_buckets", func(t *testing.T) {
		ap := &AddPartition{
			TableId: 100,
			Sql:     "ADD PARTITION `buckets` VALUES IN (\"BUCKETS 5\")",
		}
		ap.Partition.DistributionInfoNew = &DistributionInfo{
			BucketNum: 12,
			Type:      "HASH",
			DistributionColumns: []struct {
				Name string `json:"name"`
			}{{Name: "k1"}, {Name: "k2"}},
		}
		got := ap.GetSql("dest_db", "t1")
		require.Equal(t,
			"ALTER TABLE `dest_db`.`t1` ADD PARTITION `buckets` VALUES IN (\"BUCKETS 5\") DISTRIBUTED BY HASH(`k1`,`k2`) BUCKETS 12",
			got,
		)
	})

	t.Run("explicit_numeric_buckets_preserved", func(t *testing.T) {
		ap := &AddPartition{
			TableId: 100,
			Sql:     `ADD PARTITION p1 VALUES LESS THAN ("2025-01-01") DISTRIBUTED BY HASH(k1) BUCKETS 24 PROPERTIES("storage_medium"="HDD");`,
		}
		ap.Partition.DistributionInfoNew = &DistributionInfo{
			BucketNum: 8,
			Type:      "RANDOM",
		}
		got := ap.GetSql("dest_db", "t1")
		require.Equal(t,
			`ALTER TABLE `+"`dest_db`.`t1`"+` ADD PARTITION p1 VALUES LESS THAN ("2025-01-01") DISTRIBUTED BY HASH(k1) BUCKETS 24 PROPERTIES("storage_medium"="HDD")`,
			got,
		)
	})

	t.Run("inserts_distribution_before_PROPERTIES_when_no_buckets", func(t *testing.T) {
		ap := &AddPartition{
			TableId: 100,
			Sql:     `ADD PARTITION p1 VALUES LESS THAN ("2025-01-01") PROPERTIES("storage_medium"="SSD")`,
		}
		ap.Partition.DistributionInfoNew = &DistributionInfo{
			BucketNum: 8,
			Type:      "RANDOM",
		}
		got := ap.GetSql("dest_db", "t1")
		require.Equal(t,
			`ALTER TABLE `+"`dest_db`.`t1`"+` ADD PARTITION p1 VALUES LESS THAN ("2025-01-01") DISTRIBUTED BY RANDOM BUCKETS 8 PROPERTIES("storage_medium"="SSD")`,
			got,
		)
	})

	t.Run("nil_distribution_info_does_not_panic", func(t *testing.T) {
		ap1 := &AddPartition{
			TableId: 100,
			Sql:     `ADD PARTITION p1 VALUES LESS THAN ("2025-01-01")`,
		}
		require.NotPanics(t, func() {
			got := ap1.GetSql("dest_db", "t1")
			require.Equal(t, `ALTER TABLE `+"`dest_db`.`t1`"+` ADD PARTITION p1 VALUES LESS THAN ("2025-01-01")`, got)
		})

		ap2 := &AddPartition{
			TableId: 100,
			Sql:     `ADD PARTITION p1 VALUES LESS THAN ("2025-01-01") DISTRIBUTED BY RANDOM BUCKETS AUTO`,
		}
		require.NotPanics(t, func() {
			got := ap2.GetSql("dest_db", "t1")
			require.Equal(t, `ALTER TABLE `+"`dest_db`.`t1`"+` ADD PARTITION p1 VALUES LESS THAN ("2025-01-01") DISTRIBUTED BY RANDOM BUCKETS AUTO`, got)
		})
	})
}
