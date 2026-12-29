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
	"crypto/rand"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	log "github.com/sirupsen/logrus"

	"github.com/selectdb/ccr_syncer/pkg/ccr/record"
	"github.com/selectdb/ccr_syncer/pkg/xerror"
)

// Keep the marker and IDs at the front: /job_lags only exports 200 characters.
// An ID of zero means there is no verified mapping for that side.
var errManualIntervention = errors.New("[CCR_MANUAL_INTERVENTION]")

func (j *Job) ownershipConflict(op string, srcID, expectedID, actualID int64, name, format string, args ...any) error {
	return xerror.Errorf(xerror.Normal, "%w op=%s seq=%d src_id=%d expected_id=%d actual_id=%d table=%q job=%q: %s",
		errManualIntervention, op, j.progress.CommitSeq, srcID, expectedID, actualID, name, j.Name, fmt.Sprintf(format, args...))
}

// SQL CREATE requires a leading letter on Doris clusters with strict names.
// Older checkpoints used the restore-only convention with leading underscores.
const createAliasPrefix = "ccr_create_"

var createAliasPattern = regexp.MustCompile("^(?:__)?" + createAliasPrefix + "[0-9a-f]{32}$")

var createHeader = regexp.MustCompile("(?i)^\\s*CREATE\\s+TABLE\\s+(?:IF\\s+NOT\\s+EXISTS\\s+)?`([^`]+)`\\s*")

func (j *Job) matchesRetainedDestTable(id int64, name string) (bool, error) {
	recorded := j.progress.RetainedManagedDestTables[id]
	if id <= 0 || recorded == "" {
		return false, nil
	}
	return j.destTableNameMatches(name, recorded)
}

// A manual partial sync can run before CREATE replay after a lost RENAME reply.
// Only the ID persisted before publication proves ownership at the public name.
func (j *Job) matchesPublishedCreate(srcID, destID int64, name string) (bool, error) {
	p := j.progress.PendingCreate
	if p == nil || p.SrcID != srcID || p.DestID <= 0 || p.DestID != destID || p.Name == "" {
		return false, nil
	}
	return j.destTableNameMatches(name, p.Name)
}

// A lost CREATE reply leaves no reliable identity at the public name.
// Use an unguessable per-operation name, then checkpoint its FE ID before
// publishing it with a non-overwriting RENAME. Never adopt a public name alone.
func (j *Job) createOwnedTable(seq int64, table *record.CreateTable) (int64, error) {
	header := createHeader.FindStringSubmatch(table.Sql)
	if len(header) != 2 || header[1] != table.TableName {
		return 0, xerror.Errorf(xerror.Normal, "CREATE header does not match table %s", table.TableName)
	}
	var id int64
	var exists bool
	var err error
	p := j.progress.PendingCreate
	if p == nil {
		var token [16]byte
		if _, err := rand.Read(token[:]); err != nil {
			return 0, err
		}
		p = &PendingCreate{CommitSeq: seq, SrcID: table.TableId, Name: table.TableName, Alias: fmt.Sprintf("%s%x", createAliasPrefix, token)}
		j.progress.PendingCreate = p
		j.progress.Persist()
	} else {
		targetID, _, found, lookupErr := j.findLiveDestTableByName(p.Name)
		if lookupErr != nil {
			return 0, xerror.Wrap(lookupErr, xerror.Normal, "check CREATE target")
		}
		if found {
			if targetID > 0 && targetID == p.DestID {
				return targetID, nil
			}
			return 0, j.ownershipConflict("CREATE", p.SrcID, p.DestID, targetID, p.Name,
				"refuse to adopt unmanaged target table %s (id %d) during CREATE", p.Name, targetID)
		}
		id, _, exists, err = j.findLiveDestTableByName(p.Alias)
		if err != nil {
			return 0, xerror.Wrap(err, xerror.Normal, "check CREATE alias")
		}
	}
	if !exists && p.DestID == 0 {
		if strings.HasPrefix(p.Alias, "__"+createAliasPrefix) {
			// The previous FE may have rejected the old name before creating anything.
			p.Alias = strings.TrimPrefix(p.Alias, "__")
			j.progress.Persist()
		}
		staged := *table
		staged.TableName = p.Alias
		staged.Sql = "CREATE TABLE `" + p.Alias + "` " + table.Sql[len(header[0]):]
		if err := j.IDest.CreateTableOrView(&staged, j.Src.Database); err != nil {
			return 0, err
		}
		j.destMeta.ClearTablesCache()
		id, err = j.destMeta.GetTableId(p.Alias)
		if err != nil {
			return 0, xerror.Wrap(err, xerror.Normal, "resolve CREATE alias")
		}
	}
	if id <= 0 || (p.DestID != 0 && p.DestID != id) {
		return 0, j.ownershipConflict("CREATE", p.SrcID, p.DestID, id, p.Alias,
			"CREATE alias %s changed identity: expected %d, got %d", p.Alias, p.DestID, id)
	}
	if p.DestID == 0 {
		p.DestID = id
		j.progress.Persist()
	}
	if err := j.IDest.RenameTableWithName(p.Alias, p.Name); err != nil {
		return 0, xerror.Wrap(err, xerror.Normal, "publish CREATE alias")
	}
	return id, nil
}

// A later snapshot can contain names absent from the REPLACE binlog.
// Read live target IDs once, using the FE's name comparison rules.
func (j *Job) checkReplaceSnapshotTargets(names map[int64]string, aliases map[string]string) error {
	insensitive, err := j.isDestTableNameCaseInsensitive()
	if err != nil {
		return err
	}
	tables, err := j.destMeta.GetTables()
	if err != nil {
		return err
	}
	key := func(s string) string {
		if insensitive {
			return strings.ToLower(s)
		}
		return s
	}
	targets := make(map[string]int64, len(names))
	for srcID, name := range names {
		targets[key(name)] = srcID
	}
	for name, alias := range aliases {
		if _, known := targets[key(name)]; !known {
			targets[key(name)] = 0
		}
		targets[key(alias)] = targets[key(name)]
	}
	managed := make(map[int64]bool, len(j.progress.TableMapping))
	for _, id := range j.progress.TableMapping {
		if id > 0 {
			managed[id] = true
		}
	}
	for id, t := range tables {
		if t == nil || managed[id] {
			continue
		}
		srcID, targeted := targets[key(t.Name)]
		if !targeted {
			continue
		}
		if retained := j.progress.RetainedManagedDestTables[id]; id > 0 && retained != "" && key(retained) == key(t.Name) {
			continue
		}
		return j.ownershipConflict("RESTORE", srcID, j.progress.TableMapping[srcID], id, t.Name,
			"refuse REPLACE full restore over unmanaged target table %s (id %d)", t.Name, id)
	}
	return nil
}

// Persist the handoff together with the replacement mapping before any DROP.
func (p *JobProgress) queuePendingCreateCleanup() {
	if p.PendingCreate != nil {
		p.PendingCreateCleanup = append(p.PendingCreateCleanup, *p.PendingCreate)
		p.PendingCreate = nil
	}
}

func (j *Job) retryCreateCleanup() {
	if len(j.progress.PendingCreateCleanup) > 0 && !time.Now().Before(j.nextCreateCleanup) {
		j.cleanupCreateAliases()
	}
}

// Retry independently of binlog replay. A failed DROP may have taken effect,
// so always read the current identity again, including after a restart.
func (j *Job) cleanupCreateAliases() {
	pending := j.progress.PendingCreateCleanup
	if len(pending) == 0 {
		return
	}
	j.nextCreateCleanup = time.Now().Add(time.Minute)
	remaining := make([]PendingCreate, 0, len(pending))
	for _, p := range pending {
		if err := j.cleanupCreateAlias(p); err != nil {
			log.Warnf("job %s retaining CREATE cleanup for %q (target %q, source %d, commit %d, expected id %d): %v",
				j.Name, p.Alias, p.Name, p.SrcID, p.CommitSeq, p.DestID, err)
			remaining = append(remaining, p)
		}
	}
	if len(remaining) != len(pending) {
		j.progress.PendingCreateCleanup = remaining
		j.progress.Persist()
	}
}

func findLiveTableByName(tables map[int64]*TableMeta, tableName string, caseInsensitive bool) (int64, *TableMeta, bool) {
	var ciID int64
	var ciTable *TableMeta
	for id, tbl := range tables {
		if tbl == nil {
			continue
		}
		if tbl.Name == tableName {
			return id, tbl, true
		}
		if caseInsensitive && ciTable == nil && strings.EqualFold(tbl.Name, tableName) {
			ciID = id
			ciTable = tbl
		}
	}
	if ciTable != nil {
		return ciID, ciTable, true
	}
	return 0, nil, false
}

func (j *Job) cleanupCreateAlias(p PendingCreate) error {
	if !createAliasPattern.MatchString(p.Alias) || p.Alias == p.Name {
		return fmt.Errorf("invalid CREATE alias")
	}
	caseInsensitive, err := j.isDestTableNameCaseInsensitive()
	if err != nil {
		return err
	}
	tables, err := j.destMeta.GetTables()
	if err != nil {
		return err
	}
	if id, aliasTable, found := findLiveTableByName(tables, p.Alias, caseInsensitive); found {
		// A lost CREATE reply can leave only the random name. Never infer a
		// destructive operation's authorization from a name observed after the fact.
		if p.DestID <= 0 || id != p.DestID || aliasTable.Id != p.DestID || aliasTable.Name != p.Alias {
			return fmt.Errorf("cannot verify ownership of %q (live id %d); manual review required", aliasTable.Name, id)
		}
		if aliasTable.Type != record.TableTypeOlap {
			return fmt.Errorf("refuse to drop CREATE alias %q (live id %d) of unexpected type %q; manual review required", aliasTable.Name, id, aliasTable.Type)
		}
		if _, active := j.findManagedSrcTableByDestId(id); active {
			return fmt.Errorf("table %d is in the active mapping", id)
		}
		if err := j.IDest.DropTable(aliasTable.Name, false); err != nil {
			return err
		}
		j.destMeta.ClearTablesCache()
		return nil
	}
	// Alias is absent. Without a persisted DestID, CREATE never reached RENAME
	// to publish the public name, so no published table can belong to this record.
	if p.DestID <= 0 {
		return nil
	}
	// A lost RENAME reply before snapshot takeover can leave the published table
	// at its recorded public name with the persisted DestID.
	actual, exists := tables[p.DestID]
	if !exists {
		return nil
	}
	if actual == nil || actual.Id != p.DestID || actual.Name == "" {
		return fmt.Errorf("invalid metadata for published CREATE cleanup of dest id %d; manual review required", p.DestID)
	}
	if _, active := j.findManagedSrcTableByDestId(p.DestID); active {
		return nil
	}
	if actual.Type != record.TableTypeOlap {
		return fmt.Errorf("refuse to drop published CREATE object %q (live id %d) of unexpected type %q; manual review required", actual.Name, actual.Id, actual.Type)
	}
	if p.Name == "" {
		return fmt.Errorf("cannot verify ownership of published CREATE object %q (live id %d): missing recorded name; manual review required", actual.Name, actual.Id)
	}
	nameMatches := actual.Name == p.Name || (caseInsensitive && strings.EqualFold(actual.Name, p.Name))
	if !nameMatches {
		return fmt.Errorf("cannot verify ownership of published CREATE object %q (live id %d, expected name %q); manual review required", actual.Name, actual.Id, p.Name)
	}
	if err := j.IDest.DropTable(actual.Name, false); err != nil {
		return err
	}
	j.destMeta.ClearTablesCache()
	return nil
}
