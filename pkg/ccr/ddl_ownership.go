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
	"fmt"
	"regexp"
	"strings"

	"github.com/selectdb/ccr_syncer/pkg/ccr/record"
	"github.com/selectdb/ccr_syncer/pkg/xerror"
)

var createHeader = regexp.MustCompile("(?i)^\\s*CREATE\\s+TABLE\\s+(?:IF\\s+NOT\\s+EXISTS\\s+)?`([^`]+)`\\s*")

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
		p = &PendingCreate{CommitSeq: seq, SrcID: table.TableId, Name: table.TableName, Alias: fmt.Sprintf("__ccr_create_%x", token)}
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
			return 0, xerror.Errorf(xerror.Normal, "refuse to adopt unmanaged target table %s (id %d) during CREATE", p.Name, targetID)
		}
		id, _, exists, err = j.findLiveDestTableByName(p.Alias)
		if err != nil {
			return 0, xerror.Wrap(err, xerror.Normal, "check CREATE alias")
		}
	}
	if !exists && p.DestID == 0 {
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
		return 0, xerror.Errorf(xerror.Normal, "CREATE alias %s changed identity: expected %d, got %d", p.Alias, p.DestID, id)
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
	targets := make(map[string]bool, len(names))
	for _, name := range names {
		targets[key(name)] = true
	}
	for name, alias := range aliases {
		targets[key(name)] = true
		targets[key(alias)] = true
	}
	managed := make(map[int64]bool, len(j.progress.TableMapping))
	for _, id := range j.progress.TableMapping {
		if id > 0 {
			managed[id] = true
		}
	}
	for id, t := range tables {
		if t == nil || !targets[key(t.Name)] || managed[id] {
			continue
		}
		if retained := j.progress.RetainedManagedDestTables[id]; id > 0 && retained != "" && key(retained) == key(t.Name) {
			continue
		}
		return xerror.Errorf(xerror.Normal, "refuse REPLACE full restore over unmanaged target table %s (id %d)", t.Name, id)
	}
	return nil
}
