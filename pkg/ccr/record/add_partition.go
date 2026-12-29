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
	"encoding/json"
	"fmt"
	"regexp"
	"strings"

	"github.com/selectdb/ccr_syncer/pkg/utils"
	"github.com/selectdb/ccr_syncer/pkg/xerror"

	log "github.com/sirupsen/logrus"
)

var (
	bucketsNumRe       = regexp.MustCompile(`(?i)\bBUCKETS\s+\d+\b`)
	bucketsAutoRe      = regexp.MustCompile(`(?i)\bBUCKETS\s+AUTO\b`)
	distributedByRe    = regexp.MustCompile(`(?i)\bDISTRIBUTED\s+BY\b`)
	propertiesClauseRe = regexp.MustCompile(`(?i)\bPROPERTIES\s*\(`)
)

type DistributionInfo struct {
	BucketNum           int    `json:"bucketNum"`
	Type                string `json:"type"`
	DistributionColumns []struct {
		Name string `json:"name"`
	} `json:"distributionColumns"`
}

type AddPartition struct {
	DbId      int64  `json:"dbId"`
	TableId   int64  `json:"tableId"`
	Sql       string `json:"sql"`
	IsTemp    bool   `json:"isTempPartition"`
	Partition struct {
		DistributionInfoOld *DistributionInfo `json:"distributionInfo"`
		DistributionInfoNew *DistributionInfo `json:"di"`
	} `json:"partition"`
}

func NewAddPartitionFromJson(data string) (*AddPartition, error) {
	var addPartition AddPartition
	if err := addPartition.Deserialize(data); err != nil {
		return nil, err
	}
	return &addPartition, nil
}

func (addPartition *AddPartition) Deserialize(data string) error {
	err := json.Unmarshal([]byte(data), &addPartition)
	if err != nil {
		return xerror.Wrap(err, xerror.Normal, "unmarshal add partition error")
	}

	if addPartition.Sql == "" {
		return xerror.Errorf(xerror.Normal, "add partition sql is empty")
	}

	if addPartition.TableId == 0 {
		return xerror.Errorf(xerror.Normal, "table id not found")
	}

	return nil
}

func (addPartition *AddPartition) GetTableId() int64 {
	return addPartition.TableId
}

func (addPartition *AddPartition) getDistributionInfo() *DistributionInfo {
	if addPartition.Partition.DistributionInfoOld != nil {
		return addPartition.Partition.DistributionInfoOld
	}
	return addPartition.Partition.DistributionInfoNew
}

func (addPartition *AddPartition) getDistributionColumns() []string {
	di := addPartition.getDistributionInfo()
	if di == nil {
		return nil
	}
	var distributionColumns []string
	for _, column := range di.DistributionColumns {
		distributionColumns = append(distributionColumns, column.Name)
	}
	return distributionColumns
}

// maskQuotedSegments replaces characters inside single-quoted, double-quoted, or backtick-quoted
// segments with spaces while preserving byte length, so regex keyword matching ignores literals
// and quoted identifiers.
func maskQuotedSegments(sql string) string {
	buf := []byte(sql)
	var quote byte
	for i := 0; i < len(buf); i++ {
		ch := buf[i]
		if quote == 0 {
			if ch == '\'' || ch == '"' || ch == '`' {
				quote = ch
			}
			continue
		}
		if ch == '\\' && quote != '`' && i+1 < len(buf) {
			buf[i] = ' '
			buf[i+1] = ' '
			i++
			continue
		}
		if ch == quote {
			if i+1 < len(buf) && buf[i+1] == quote {
				buf[i] = ' '
				buf[i+1] = ' '
				i++
				continue
			}
			quote = 0
			continue
		}
		buf[i] = ' '
	}
	return string(buf)
}

func (addPartition *AddPartition) formatDistributionClause(di *DistributionInfo) string {
	if di.Type == "HASH" {
		return fmt.Sprintf("DISTRIBUTED BY HASH(%s)",
			"`"+strings.Join(addPartition.getDistributionColumns(), "`,`")+"`")
	}
	return "DISTRIBUTED BY RANDOM"
}

func (addPartition *AddPartition) GetSql(destDbName, destTableName string) string {
	destDbName = utils.FormatKeywordName(destDbName)
	destTableName = utils.FormatKeywordName(destTableName)
	rawSql := strings.TrimSpace(strings.TrimRight(strings.TrimSpace(addPartition.Sql), ";"))
	masked := maskQuotedSegments(rawSql)

	// If SQL already specifies an explicit numeric BUCKETS clause, return as-is.
	if bucketsNumRe.MatchString(masked) {
		addPartitionSql := fmt.Sprintf("ALTER TABLE %s.%s %s", destDbName, destTableName, rawSql)
		log.Infof("addPartitionSql contains BUCKETS declaration, sql: %s", addPartitionSql)
		return addPartitionSql
	}

	distributionInfo := addPartition.getDistributionInfo()
	if distributionInfo == nil {
		log.Warnf("addPartition distribution info is nil, tableId: %d, sql: %s", addPartition.TableId, rawSql)
		return fmt.Sprintf("ALTER TABLE %s.%s %s", destDbName, destTableName, rawSql)
	}

	bucketClause := fmt.Sprintf("BUCKETS %d", distributionInfo.BucketNum)
	hasDistributedBy := distributedByRe.MatchString(masked)

	// If SQL contains BUCKETS AUTO, replace it in-place so trailing PROPERTIES(...) are preserved.
	if loc := bucketsAutoRe.FindStringIndex(masked); loc != nil {
		log.Info("addPartitionSql contains BUCKETS AUTO, replace with concrete bucket num")
		replacement := bucketClause
		if !hasDistributedBy {
			replacement = fmt.Sprintf("%s %s", addPartition.formatDistributionClause(distributionInfo), bucketClause)
		}
		rawSql = rawSql[:loc[0]] + replacement + rawSql[loc[1]:]
		return fmt.Sprintf("ALTER TABLE %s.%s %s", destDbName, destTableName, rawSql)
	}

	// Build missing DISTRIBUTED BY / BUCKETS clause.
	insertClause := bucketClause
	if !hasDistributedBy {
		insertClause = fmt.Sprintf("%s %s", addPartition.formatDistributionClause(distributionInfo), bucketClause)
	}

	// Insert before PROPERTIES(...) if present, otherwise append to the end.
	if loc := propertiesClauseRe.FindStringIndex(masked); loc != nil {
		prefix := strings.TrimRight(rawSql[:loc[0]], " \t")
		rawSql = fmt.Sprintf("%s %s %s", prefix, insertClause, rawSql[loc[0]:])
	} else {
		rawSql = fmt.Sprintf("%s %s", rawSql, insertClause)
	}

	return fmt.Sprintf("ALTER TABLE %s.%s %s", destDbName, destTableName, rawSql)
}
