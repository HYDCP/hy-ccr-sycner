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

// State machine tests of the resync of the not continuous partitions (JobProgress.CcrResync): they drive the real
// startCcrResync, Job.sync (the entry a tick runs), incrementalSyncInternal, pipelineSync, handleUpsert and the
// JobProgress persistence against a real SQLite storage, with in-memory fakes of the target meta, the FE rpc and the
// thrift meta.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"path/filepath"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/selectdb/ccr_syncer/pkg/ccr/base"
	"github.com/selectdb/ccr_syncer/pkg/ccr/record"
	"github.com/selectdb/ccr_syncer/pkg/rpc"
	festruct "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/frontendservice"
	tstatus "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/status"
	festruct_types "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/types"
	"github.com/selectdb/ccr_syncer/pkg/storage"
	"github.com/selectdb/ccr_syncer/pkg/xerror"
)

const (
	resyncJobName     = "resync_state_job"
	resyncSrcTableId  = int64(1001)
	resyncDestTableId = int64(2001)
	resyncCommitSeq   = int64(100)
)

// ---------------------------------------------------------------- fakes

// resyncEnv records the calls of the fakes, in order.
type resyncEnv struct {
	mu     sync.Mutex
	events []string
}

func (e *resyncEnv) record(format string, args ...any) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.events = append(e.events, fmt.Sprintf(format, args...))
}

func (e *resyncEnv) eventsWithPrefix(prefix string) []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	var found []string
	for _, event := range e.events {
		if strings.HasPrefix(event, prefix) {
			found = append(found, event)
		}
	}
	return found
}

func (e *resyncEnv) indexOf(prefix string) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	for i, event := range e.events {
		if strings.HasPrefix(event, prefix) {
			return i
		}
	}
	return -1
}

// fakeResyncMeta is the target (or source) Metaer: only the lookups of a resync are implemented, any other call
// panics on the nil embedded interface, so an unexpected meta access fails the test.
type fakeResyncMeta struct {
	Metaer
	env  *resyncEnv
	side string

	mu             sync.Mutex
	tableNames     map[int64]string
	tableNameErr   error
	partitionNames map[int64]string
	partitionErrs  map[int64]error
}

func (m *fakeResyncMeta) GetTableNameById(tableId int64) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.env.record("%s.GetTableNameById(%d)", m.side, tableId)
	if m.tableNameErr != nil {
		return "", m.tableNameErr
	}
	return m.tableNames[tableId], nil
}

func (m *fakeResyncMeta) GetPartitionName(tableId, partitionId int64) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.env.record("%s.GetPartitionName(%d,%d)", m.side, tableId, partitionId)
	if err := m.partitionErrs[partitionId]; err != nil {
		return "", err
	}
	name, ok := m.partitionNames[partitionId]
	if !ok {
		return "", xerror.Errorf(xerror.Normal, "fake: unexpected partition %d", partitionId)
	}
	return name, nil
}

func (m *fakeResyncMeta) GetTables() (map[int64]*TableMeta, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[int64]*TableMeta, len(m.tableNames))
	for id, name := range m.tableNames {
		out[id] = &TableMeta{Id: id, Name: name, Type: record.TableTypeOlap}
	}
	return out, nil
}

func (m *fakeResyncMeta) ClearTablesCache() {}

type fakeResyncMetaFactory struct {
	src, dest *fakeResyncMeta
}

func (f *fakeResyncMetaFactory) NewMeta(spec *base.Spec) Metaer {
	if spec.Host == "src" {
		return f.src
	}
	return f.dest
}

// fakeResyncFeRpc is the FE rpc of both clusters.
type fakeResyncFeRpc struct {
	rpc.IFeRpc
	env *resyncEnv

	mu           sync.Mutex
	commitResult *festruct.TCommitTxnResult_
	// The answer to a commit with only_commit, when it differs from the answer to the others: the FE returns before
	// the txn is visible, and tells only the partitions it can predict, so it may skip the ones it tells with the
	// final result.
	commitResultOnlyCommit *festruct.TCommitTxnResult_
	commitErr              error  // The rpc of the commit fails, as when its response is lost.
	onCommit               func() // Called once the target FE has committed the txn, before it answers.
	commitOnlyCommit       []bool
	commitSources          [][]*festruct.TCcrPartitionSource
	// The status the rollback of a txn answers, OK for a txn not in the map.
	rollbackStatus map[int64]*tstatus.TStatus
	// The number of rollbacks of a txn that fail with an error first.
	rollbackFailures map[int64]int
	getBinlog        func() (*festruct.TGetBinlogResult_, error)
}

func (f *fakeResyncFeRpc) CommitTransaction(spec *base.Spec, txnId int64, _ []*festruct_types.TTabletCommitInfo,
	onlyCommit bool, sources ...*festruct.TCcrPartitionSource) (*festruct.TCommitTxnResult_, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.env.record("rpc.CommitTransaction(%s,%d)", spec.Host, txnId)
	f.commitOnlyCommit = append(f.commitOnlyCommit, onlyCommit)
	f.commitSources = append(f.commitSources, sources)
	if f.onCommit != nil {
		f.onCommit()
	}
	if f.commitErr != nil {
		return nil, f.commitErr
	}
	if onlyCommit && f.commitResultOnlyCommit != nil {
		return f.commitResultOnlyCommit, nil
	}
	return f.commitResult, nil
}

func (f *fakeResyncFeRpc) RollbackTransaction(spec *base.Spec, txnId int64) (*festruct.TRollbackTxnResult_, error) {
	f.env.record("rpc.RollbackTransaction(%s,%d)", spec.Host, txnId)
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.rollbackFailures[txnId] > 0 {
		f.rollbackFailures[txnId]--
		return nil, xerror.Errorf(xerror.Normal, "fake: the rollback rpc of txn %d fails", txnId)
	}
	resp := festruct.NewTRollbackTxnResult_()
	resp.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}
	if status, ok := f.rollbackStatus[txnId]; ok {
		resp.Status = status
	}
	return resp, nil
}

func (f *fakeResyncFeRpc) GetBinlog(spec *base.Spec, commitSeq int64, _ int64) (*festruct.TGetBinlogResult_, error) {
	f.env.record("rpc.GetBinlog(%s,%d)", spec.Host, commitSeq)
	if f.getBinlog != nil {
		return f.getBinlog()
	}
	// nothing new: incrementalSyncInternal / getNextBinlogs return without waiting (PrevTxnId is -1)
	resp := festruct.NewTGetBinlogResult_()
	resp.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_BINLOG_TOO_NEW_COMMIT_SEQ}
	return resp, nil
}

func (f *fakeResyncFeRpc) LockBinlog(spec *base.Spec, _ string, _ int64, commitSeq int64) (*festruct.TLockBinlogResult_, error) {
	f.env.record("rpc.LockBinlog(%s,%d)", spec.Host, commitSeq)
	resp := festruct.NewTLockBinlogResult_()
	resp.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}
	return resp, nil
}

type fakeResyncRpcFactory struct {
	fe *fakeResyncFeRpc
}

func (f *fakeResyncRpcFactory) NewFeRpc(*base.Spec) (rpc.IFeRpc, error) { return f.fe, nil }
func (f *fakeResyncRpcFactory) NewBeRpc(*base.Backend) (rpc.IBeRpc, error) {
	panic("fake: NewBeRpc is not expected")
}

// fakeResyncThriftMetaFactory answers the source table meta GetDestTableIdBySrc asks for a table not in the mapping.
type fakeResyncThriftMetaFactory struct {
	env           *resyncEnv
	droppedTables map[int64]struct{}
}

func (f *fakeResyncThriftMetaFactory) NewThriftMeta(spec *base.Spec, _ rpc.IRpcFactory, tableIds []int64) (*ThriftMeta, error) {
	f.env.record("thrift.NewThriftMeta(%s,%v)", spec.Host, tableIds)
	return &ThriftMeta{meta: NewMeta(spec), droppedTables: f.droppedTables}, nil
}

// recordingDB is the real SQLite storage, it also keeps every progress written, to check what was persisted together.
type recordingDB struct {
	storage.DB
	mu       sync.Mutex
	progress []string
	lost     bool
}

func (d *recordingDB) UpdateProgress(jobName string, progress string) error {
	d.mu.Lock()
	if d.lost {
		d.mu.Unlock()
		return nil
	}
	d.progress = append(d.progress, progress)
	d.mu.Unlock()
	return d.DB.UpdateProgress(jobName, progress)
}

// loseWrites makes the progress written from now on never reach the storage (nor the history), as the writes of a
// syncer that stops right after it did something: what a restart finds is the progress before.
func (d *recordingDB) loseWrites(lost bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.lost = lost
}

func (d *recordingDB) history() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]string(nil), d.progress...)
}

// ---------------------------------------------------------------- fake sql port of the target FE

var showTransactionQuery = regexp.MustCompile("^SHOW TRANSACTION FROM `[^`]*` WHERE id = ([0-9]+)$")

// fakeMysql is the sql port of the target FE. The wait for a txn to be visible (Spec.WaitTransactionDoneWithContext)
// runs SHOW TRANSACTION through the mysql driver, which cannot be replaced, so this is the minimal server of the
// protocol the driver needs for that: the handshake, and a result set of the txn id and its status.
type fakeMysql struct {
	listener net.Listener
	status   func(txnId int64, n int) string

	mu      sync.Mutex
	queried map[int64]int
	conns   []net.Conn
}

func newFakeMysql(t *testing.T, status func(txnId int64, n int) string) *fakeMysql {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	m := &fakeMysql{listener: listener, status: status, queried: map[int64]int{}}
	if m.status == nil {
		m.status = func(int64, int) string { return "VISIBLE" }
	}
	t.Cleanup(func() {
		listener.Close()
		m.mu.Lock()
		defer m.mu.Unlock()
		for _, conn := range m.conns {
			conn.Close()
		}
	})
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			m.mu.Lock()
			m.conns = append(m.conns, conn)
			m.mu.Unlock()
			go m.serve(conn)
		}
	}()
	return m
}

func (m *fakeMysql) hostPort() (string, string) {
	host, port, err := net.SplitHostPort(m.listener.Addr().String())
	if err != nil {
		panic(err)
	}
	return host, port
}

// queries returns how many times the status of the txn was asked.
func (m *fakeMysql) queries(txnId int64) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.queried[txnId]
}

func writeMysqlPacket(w io.Writer, seq byte, payload []byte) error {
	header := []byte{byte(len(payload)), byte(len(payload) >> 8), byte(len(payload) >> 16), seq}
	_, err := w.Write(append(header, payload...))
	return err
}

func readMysqlPacket(r io.Reader) ([]byte, error) {
	header := make([]byte, 4)
	if _, err := io.ReadFull(r, header); err != nil {
		return nil, err
	}
	payload := make([]byte, int(header[0])|int(header[1])<<8|int(header[2])<<16)
	_, err := io.ReadFull(r, payload)
	return payload, err
}

// mysqlString is a length encoded string of less than 251 bytes.
func mysqlString(s string) []byte {
	return append([]byte{byte(len(s))}, s...)
}

func mysqlColumn(name string) []byte {
	var column []byte
	for _, s := range []string{"def", "", "", "", name, name} { // catalog, schema, table, original table, name, original name
		column = append(column, mysqlString(s)...)
	}
	column = append(column, 0x0c)          // the length of the fields below
	column = append(column, 33, 0)         // character set
	column = append(column, 0xff, 0, 0, 0) // column length
	column = append(column, 0xfd)          // type: VAR_STRING
	column = append(column, 0, 0, 0)       // flags, decimals
	column = append(column, 0, 0)          // filler
	return column
}

func (m *fakeMysql) serve(conn net.Conn) {
	defer conn.Close()
	okPacket := []byte{0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00} // no rows affected, autocommit, no warnings
	eofPacket := []byte{0xfe, 0x00, 0x00, 0x02, 0x00}

	handshake := []byte{10}                              // protocol version
	handshake = append(handshake, "5.7.99-fake\x00"...)  // server version
	handshake = append(handshake, 1, 0, 0, 0)            // connection id
	handshake = append(handshake, "abcdefgh"...)         // the first part of the auth data
	handshake = append(handshake, 0)                     // filler
	handshake = append(handshake, 0x00, 0x82)            // CLIENT_PROTOCOL_41 | CLIENT_SECURE_CONNECTION
	handshake = append(handshake, 33, 0x02, 0x00)        // character set, status flags
	handshake = append(handshake, 0x08, 0x00)            // the upper capabilities: CLIENT_PLUGIN_AUTH
	handshake = append(handshake, 21)                    // the length of the auth data
	handshake = append(handshake, make([]byte, 10)...)   // reserved
	handshake = append(handshake, "ijklmnopqrst\x00"...) // the second part of the auth data
	handshake = append(handshake, "mysql_native_password\x00"...)
	if writeMysqlPacket(conn, 0, handshake) != nil {
		return
	}
	if _, err := readMysqlPacket(conn); err != nil { // the handshake response, any user and password are accepted
		return
	}
	if writeMysqlPacket(conn, 2, okPacket) != nil {
		return
	}

	for {
		command, err := readMysqlPacket(conn)
		if err != nil || len(command) == 0 {
			return
		}
		switch command[0] {
		case 0x01: // COM_QUIT
			return
		case 0x03: // COM_QUERY
			matches := showTransactionQuery.FindStringSubmatch(string(command[1:]))
			if matches == nil {
				message := "fake mysql: unexpected query " + string(command[1:])
				if writeMysqlPacket(conn, 1, append([]byte{0xff, 0x28, 0x04, '#', '4', '2', '0', '0', '0'}, message...)) != nil {
					return
				}
				continue
			}
			txnId, _ := strconv.ParseInt(matches[1], 10, 64)
			m.mu.Lock()
			m.queried[txnId]++
			n := m.queried[txnId]
			m.mu.Unlock()

			packets := [][]byte{
				{2}, // two columns
				mysqlColumn("TransactionId"), mysqlColumn("TransactionStatus"),
				eofPacket,
				append(mysqlString(matches[1]), mysqlString(m.status(txnId, n))...),
				eofPacket,
			}
			for i, packet := range packets {
				if writeMysqlPacket(conn, byte(i+1), packet) != nil {
					return
				}
			}
		default:
			if writeMysqlPacket(conn, 1, okPacket) != nil {
				return
			}
		}
	}
}

// ---------------------------------------------------------------- fixture

type resyncFixture struct {
	t        *testing.T
	env      *resyncEnv
	db       *recordingDB
	factory  *Factory
	srcMeta  *fakeResyncMeta
	destMeta *fakeResyncMeta
	fe       *fakeResyncFeRpc
	thrift   *fakeResyncThriftMetaFactory
	// the host and the sql port of the target FE of the jobs, see useFakeMysql
	destHost, destPort string
}

func newResyncFixture(t *testing.T) *resyncFixture {
	t.Helper()
	sqlite, err := storage.NewSQLiteDB(filepath.Join(t.TempDir(), "ccr.db"))
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	env := &resyncEnv{}
	f := &resyncFixture{
		t:   t,
		env: env,
		db:  &recordingDB{DB: sqlite},
		srcMeta: &fakeResyncMeta{env: env, side: "src",
			tableNames: map[int64]string{}, partitionNames: map[int64]string{}, partitionErrs: map[int64]error{}},
		destMeta: &fakeResyncMeta{env: env, side: "dest",
			tableNames: map[int64]string{}, partitionNames: map[int64]string{}, partitionErrs: map[int64]error{}},
		fe:       &fakeResyncFeRpc{env: env},
		thrift:   &fakeResyncThriftMetaFactory{env: env},
		destHost: "dest",
		destPort: "9030",
	}
	f.factory = NewFactory(&fakeResyncRpcFactory{fe: f.fe},
		&fakeResyncMetaFactory{src: f.srcMeta, dest: f.destMeta}, base.NewSpecerFactory(), f.thrift)
	return f
}

// useFakeMysql makes the sql port of the target FE of the jobs made from now on a fake that answers SHOW TRANSACTION,
// as the wait for a txn to be visible runs it. status(txnId, n) is the status of the txn at the n-th query for it,
// VISIBLE if nil.
func (f *resyncFixture) useFakeMysql(status func(txnId int64, n int) string) *fakeMysql {
	f.t.Helper()
	m := newFakeMysql(f.t, status)
	f.destHost, f.destPort = m.hostPort()
	return m
}

// newJob makes a job in the incremental sync, done at resyncCommitSeq, as after a commit whose result told the not
// continuous partitions: the progress (with the given resync) is persisted.
func (f *resyncFixture) newJob(syncType SyncType, srcTable, destTable string, resync *ccrResync) *Job {
	f.t.Helper()
	src := base.Spec{Frontend: base.Frontend{Host: "src", Port: "9030", ThriftPort: "9020"}, Database: "src_db"}
	dest := base.Spec{Frontend: base.Frontend{Host: f.destHost, Port: f.destPort, ThriftPort: "9020"}, Database: "dest_db"}
	if syncType == TableSync {
		src.Table, src.TableId = srcTable, resyncSrcTableId
		dest.Table, dest.TableId = destTable, resyncDestTableId
	}
	j := &Job{
		Name:     resyncJobName,
		Id:       "resync-state-job-id",
		SyncType: syncType,
		Src:      src,
		Dest:     dest,
		State:    JobRunning,
		Extra:    JobExtra{InterruptCh: make(chan any, 1)},
		factory:  f.factory,
		db:       f.db,
		stop:     make(chan struct{}),
	}
	j.ISrc = f.factory.NewSpecer(&j.Src)
	j.IDest = f.factory.NewSpecer(&j.Dest)
	j.srcMeta = f.factory.NewMeta(&j.Src)
	j.destMeta = f.factory.NewMeta(&j.Dest)
	j.jobFactory = NewJobFactory()
	j.ctx, j.cancel = context.WithCancel(context.Background())
	f.t.Cleanup(j.cancel)

	j.progress = NewJobProgress(j.Name, j.SyncType, f.db)
	j.progress.isDeleted = &j.isDeleted
	if syncType == TableSync {
		j.progress.SyncState = TableIncrementalSync
	} else {
		j.progress.SyncState = DBIncrementalSync
		j.progress.TableMapping = map[int64]int64{resyncSrcTableId: resyncDestTableId}
	}
	j.progress.SubSyncState = Done
	j.progress.CommitSeq = resyncCommitSeq
	j.progress.PrevCommitSeq = resyncCommitSeq
	j.progress.CcrResync = resync
	j.progress.Persist()
	return j
}

// restart builds a fresh Job and JobProgress from what is stored, the way Run does after a syncer restart.
func (f *resyncFixture) restart(j *Job) *Job {
	f.t.Helper()
	jobJson, err := json.Marshal(j)
	if err != nil {
		f.t.Fatalf("marshal job: %v", err)
	}
	restarted, err := NewJobFromJson(string(jobJson), f.db, f.factory)
	if err != nil {
		f.t.Fatalf("NewJobFromJson: %v", err)
	}
	if err := restarted.recoverJobProgress(); err != nil {
		f.t.Fatalf("recoverJobProgress: %v", err)
	}
	restarted.ctx, restarted.cancel = context.WithCancel(context.Background())
	f.t.Cleanup(restarted.cancel)
	return restarted
}

// stored is the progress a restarted syncer reads back, and whether the raw json has the ccr_resync key.
func (f *resyncFixture) stored() (*JobProgress, bool) {
	f.t.Helper()
	raw, err := f.db.GetProgress(resyncJobName)
	if err != nil {
		f.t.Fatalf("get progress: %v", err)
	}
	progress, err := NewJobProgressFromJson(resyncJobName, f.db)
	if err != nil {
		f.t.Fatalf("NewJobProgressFromJson: %v", err)
	}
	return progress, strings.Contains(raw, `"ccr_resync"`)
}

func withFlag(t *testing.T, flag *bool, value bool) {
	t.Helper()
	old := *flag
	*flag = value
	t.Cleanup(func() { *flag = old })
}

func withPipelineCommit(t *testing.T, value bool) {
	t.Helper()
	old := featurePipelineCommit
	featurePipelineCommit = value
	t.Cleanup(func() { featurePipelineCommit = old })
}

func partialResync(destPartitionIds ...int64) *ccrResync {
	return &ccrResync{TableId: resyncSrcTableId, DestPartitionIds: destPartitionIds}
}

func partialResyncWithSrc(destPartitionIds ...int64) *ccrResync {
	srcIds := make(map[int64]int64, len(destPartitionIds))
	for _, id := range destPartitionIds {
		srcIds[id] = id + 1000
	}
	return &ccrResync{TableId: resyncSrcTableId, DestPartitionIds: destPartitionIds, SrcPartitionIds: srcIds}
}

func expectState(t *testing.T, what string, p *JobProgress, syncState SyncState, sub SubSyncState) {
	t.Helper()
	if p.SyncState != syncState || p.SubSyncState != sub {
		t.Fatalf("%s: state %s/%s, want %s/%s", what, p.SyncState, p.SubSyncState, syncState, sub)
	}
}

func expectPartialSyncData(t *testing.T, what string, p *JobProgress, table string, partitions []string) {
	t.Helper()
	want := &JobPartialSyncData{TableId: resyncSrcTableId, Table: table, Partitions: partitions}
	if !reflect.DeepEqual(p.PartialSyncData, want) {
		t.Fatalf("%s: partial sync data %+v, want %+v", what, p.PartialSyncData, want)
	}
}

func expectResync(t *testing.T, what string, got, want *ccrResync) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("%s: ccr resync %+v, want %+v", what, got, want)
	}
}

// ---------------------------------------------------------------- 1. partial resync

func TestStartCcrResyncPartialTableSync(t *testing.T) {
	f := newResyncFixture(t)
	f.destMeta.partitionNames = map[int64]string{3001: "p2", 3002: "p1", 3003: "p2"}
	j := f.newJob(TableSync, "tbl", "tbl", partialResync(3001, 3002, 3003))

	if err := j.startCcrResync(); err != nil {
		t.Fatalf("startCcrResync: %v", err)
	}

	// the partition names are of the target table (the dest table id), sorted and without duplicates
	want := []string{"dest.GetPartitionName(2001,3001)", "dest.GetPartitionName(2001,3002)", "dest.GetPartitionName(2001,3003)"}
	if got := f.env.eventsWithPrefix("dest.GetPartitionName"); !reflect.DeepEqual(got, want) {
		t.Fatalf("partition name lookups %v, want %v", got, want)
	}
	for what, p := range map[string]*JobProgress{"memory": j.progress, "stored": func() *JobProgress { p, _ := f.stored(); return p }()} {
		expectState(t, what, p, TablePartialSync, BeginCreateSnapshot)
		expectPartialSyncData(t, what, p, "tbl", []string{"p1", "p2"})
		expectResync(t, what, p.CcrResync, nil)
		if p.TableAliases != nil {
			t.Fatalf("%s: a partition resync must not replace the table, aliases %v", what, p.TableAliases)
		}
		if p.CommitSeq != resyncCommitSeq {
			t.Fatalf("%s: commit seq %d, want %d", what, p.CommitSeq, resyncCommitSeq)
		}
	}
	if _, hasKey := f.stored(); hasKey {
		t.Fatalf("the stored progress still has ccr_resync")
	}
}

func TestStartCcrResyncPartialDBSync(t *testing.T) {
	f := newResyncFixture(t)
	f.destMeta.tableNames = map[int64]string{resyncDestTableId: "dest_tbl"}
	f.destMeta.partitionNames = map[int64]string{3001: "p_b", 3002: "p_a"}
	j := f.newJob(DBSync, "", "", partialResync(3001, 3002))

	if err := j.startCcrResync(); err != nil {
		t.Fatalf("startCcrResync: %v", err)
	}

	if got := f.env.eventsWithPrefix("dest.GetPartitionName"); !reflect.DeepEqual(got,
		[]string{"dest.GetPartitionName(2001,3001)", "dest.GetPartitionName(2001,3002)"}) {
		t.Fatalf("the partition names must be looked up in the target table %d: %v", resyncDestTableId, got)
	}
	stored, hasKey := f.stored()
	for what, p := range map[string]*JobProgress{"memory": j.progress, "stored": stored} {
		expectState(t, what, p, DBPartialSync, BeginCreateSnapshot)
		// the table name is the target one
		expectPartialSyncData(t, what, p, "dest_tbl", []string{"p_a", "p_b"})
		expectResync(t, what, p.CcrResync, nil)
	}
	if hasKey {
		t.Fatalf("the stored progress still has ccr_resync")
	}
}

// ---------------------------------------------------------------- 2. restart recovery

func TestCcrResyncStartedAfterRestartClassic(t *testing.T) {
	withPipelineCommit(t, false)
	f := newResyncFixture(t)
	f.destMeta.tableNames = map[int64]string{resyncDestTableId: "dest_tbl"}
	f.destMeta.partitionNames = map[int64]string{3001: "p1"}
	before := f.newJob(DBSync, "", "", partialResync(3001))

	j := f.restart(before)
	expectResync(t, "recovered", j.progress.CcrResync, partialResync(3001))

	if err := j.sync(); err != nil {
		t.Fatalf("tick: %v", err)
	}

	if got := f.env.eventsWithPrefix("rpc.GetBinlog"); len(got) != 0 {
		t.Fatalf("the tick must start the resync instead of getting binlogs: %v", got)
	}
	stored, hasKey := f.stored()
	for what, p := range map[string]*JobProgress{"memory": j.progress, "stored": stored} {
		expectState(t, what, p, DBPartialSync, BeginCreateSnapshot)
		expectPartialSyncData(t, what, p, "dest_tbl", []string{"p1"})
		expectResync(t, what, p.CcrResync, nil)
	}
	if hasKey {
		t.Fatalf("the stored progress still has ccr_resync")
	}
}

// The commit of the pipeline persists the resync with RollbackPipeline; after a restart the tick rolls back the
// later txns, goes to Done and starts the resync.
func TestCcrResyncStartedAfterRestartPipeline(t *testing.T) {
	withPipelineCommit(t, true)
	f := newResyncFixture(t)
	f.destMeta.tableNames = map[int64]string{resyncDestTableId: "dest_tbl"}
	f.destMeta.partitionNames = map[int64]string{3001: "p1"}
	before := f.newJob(DBSync, "", "", partialResync(3001))
	later := &TxnContext{CommitSeq: resyncCommitSeq + 1, TxnId: 502, DestTableIds: []int64{resyncDestTableId}}
	before.progress.NextSubCheckpoint(RollbackPipeline, &PipelineInMemoryData{RunningTxnList: []*TxnContext{later}})

	j := f.restart(before)
	expectState(t, "recovered", j.progress, DBIncrementalSync, RollbackPipeline)
	expectResync(t, "recovered", j.progress.CcrResync, partialResync(3001))

	if err := j.sync(); err != nil {
		t.Fatalf("tick: %v", err)
	}

	rollback := f.env.indexOf("rpc.RollbackTransaction(dest,502)")
	lookup := f.env.indexOf("dest.GetPartitionName")
	if rollback == -1 || lookup == -1 || rollback > lookup {
		t.Fatalf("the later txn must be rolled back before the resync starts, events %v", f.env.events)
	}
	if got := f.env.eventsWithPrefix("rpc.GetBinlog"); len(got) != 0 {
		t.Fatalf("the tick must start the resync instead of getting binlogs: %v", got)
	}
	stored, hasKey := f.stored()
	for what, p := range map[string]*JobProgress{"memory": j.progress, "stored": stored} {
		expectState(t, what, p, DBPartialSync, BeginCreateSnapshot)
		expectPartialSyncData(t, what, p, "dest_tbl", []string{"p1"})
		expectResync(t, what, p.CcrResync, nil)
	}
	if hasKey {
		t.Fatalf("the stored progress still has ccr_resync")
	}
	if j.pipelineCtx != nil {
		t.Fatalf("the pipeline must be reset when the resync starts")
	}
}

// ---------------------------------------------------------------- 3. transient lookup error

func TestStartCcrResyncTransientErrorKeepsPending(t *testing.T) {
	cases := []struct {
		name   string
		inject func(f *resyncFixture, err error)
		clear  func(f *resyncFixture)
	}{
		{
			name:   "table name",
			inject: func(f *resyncFixture, err error) { f.destMeta.tableNameErr = err },
			clear:  func(f *resyncFixture) { f.destMeta.tableNameErr = nil },
		},
		{
			name:   "partition name",
			inject: func(f *resyncFixture, err error) { f.destMeta.partitionErrs[3002] = err },
			clear:  func(f *resyncFixture) { delete(f.destMeta.partitionErrs, 3002) },
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			withPipelineCommit(t, false)
			f := newResyncFixture(t)
			f.destMeta.tableNames = map[int64]string{resyncDestTableId: "dest_tbl"}
			f.destMeta.partitionNames = map[int64]string{3001: "p1", 3002: "p2"}
			j := f.newJob(DBSync, "", "", partialResync(3001, 3002))
			fault := xerror.Errorf(xerror.Normal, "fake: the target FE is busy")
			c.inject(f, fault)

			err := j.sync()
			if !errors.Is(err, fault) {
				t.Fatalf("tick: %v, want the lookup error", err)
			}
			if panicErr := j.handleError(j.Name, err); panicErr != nil {
				t.Fatalf("handleError: %v", panicErr)
			}
			stored, hasKey := f.stored()
			for what, p := range map[string]*JobProgress{"memory": j.progress, "stored": stored} {
				expectState(t, what, p, DBIncrementalSync, Done)
				expectResync(t, what, p.CcrResync, partialResync(3001, 3002))
				if p.PartialSyncData != nil {
					t.Fatalf("%s: partial sync data %+v after a failed start", what, p.PartialSyncData)
				}
			}
			if !hasKey {
				t.Fatalf("the stored progress lost ccr_resync")
			}
			if got := f.env.eventsWithPrefix("rpc.GetBinlog"); len(got) != 0 {
				t.Fatalf("a pending resync must block the binlogs: %v", got)
			}

			c.clear(f)
			if err := j.sync(); err != nil {
				t.Fatalf("tick after the fault is removed: %v", err)
			}
			stored, hasKey = f.stored()
			for what, p := range map[string]*JobProgress{"memory": j.progress, "stored": stored} {
				expectState(t, what, p, DBPartialSync, BeginCreateSnapshot)
				expectPartialSyncData(t, what, p, "dest_tbl", []string{"p1", "p2"})
				expectResync(t, what, p.CcrResync, nil)
			}
			if hasKey {
				t.Fatalf("the stored progress still has ccr_resync")
			}
		})
	}
}

// ---------------------------------------------------------------- 4. source table dropped

func TestStartCcrResyncSourceTableDropped(t *testing.T) {
	withPipelineCommit(t, false)
	f := newResyncFixture(t)
	f.thrift.droppedTables = map[int64]struct{}{resyncSrcTableId: {}}
	j := f.newJob(DBSync, "", "", partialResync(3001))
	j.progress.TableMapping = nil // dropped by the drop table binlog after the commit
	j.progress.Persist()

	if err := j.sync(); err != nil {
		t.Fatalf("tick: %v", err)
	}

	if got := f.env.eventsWithPrefix("dest."); len(got) != 0 {
		t.Fatalf("no target name lookup for a dropped table: %v", got)
	}
	if got := f.env.eventsWithPrefix("rpc.GetBinlog"); len(got) != 1 {
		t.Fatalf("the tick must go on with the binlogs after the skipped resync: %v", f.env.events)
	}
	stored, hasKey := f.stored()
	for what, p := range map[string]*JobProgress{"memory": j.progress, "stored": stored} {
		expectState(t, what, p, DBIncrementalSync, Done)
		expectResync(t, what, p.CcrResync, nil)
		if p.CommitSeq != resyncCommitSeq || p.PrevCommitSeq != resyncCommitSeq {
			t.Fatalf("%s: commit seq %d/%d moved", what, p.PrevCommitSeq, p.CommitSeq)
		}
	}
	if hasKey {
		t.Fatalf("the stored progress still has ccr_resync")
	}
}

// ---------------------------------------------------------------- 5. target partition gone

func TestStartCcrResyncTargetPartitionGoneReplacesTable(t *testing.T) {
	f := newResyncFixture(t)
	f.destMeta.tableNames = map[int64]string{resyncDestTableId: "dest_tbl"}
	f.destMeta.partitionNames = map[int64]string{3001: "p1"}
	f.destMeta.partitionErrs[3002] = xerror.Errorf(xerror.Meta, "fake: partition 3002 not found")
	j := f.newJob(DBSync, "", "", partialResync(3001, 3002))

	if err := j.startCcrResync(); err != nil {
		t.Fatalf("startCcrResync: %v", err)
	}

	stored, hasKey := f.stored()
	for what, p := range map[string]*JobProgress{"memory": j.progress, "stored": stored} {
		expectState(t, what, p, DBPartialSync, BeginCreateSnapshot)
		expectPartialSyncData(t, what, p, "dest_tbl", nil)
		expectResync(t, what, p.CcrResync, nil)
		alias, ok := p.TableAliases["dest_tbl"]
		if len(p.TableAliases) != 1 || !ok || !strings.HasPrefix(alias, "__ccr_dest_tbl_") {
			t.Fatalf("%s: the whole table must be replaced, aliases %v", what, p.TableAliases)
		}
	}
	if hasKey {
		t.Fatalf("the stored progress still has ccr_resync")
	}
}

// ---------------------------------------------------------------- 6. full sync resync

func TestStartCcrResyncFullSync(t *testing.T) {
	for _, syncType := range []SyncType{TableSync, DBSync} {
		t.Run(syncType.String(), func(t *testing.T) {
			f := newResyncFixture(t)
			resync := &ccrResync{FullSyncInfo: "the not continuous target partitions are of more than one table"}
			j := f.newJob(syncType, "tbl", "tbl", resync)
			// a partial snapshot a later ingest asked for, covered by the full sync
			j.Extra.PartialSnapshotParams = &PartialSnapshotParams{TableId: 7, TableName: "other"}
			syncId := j.progress.SyncId

			if err := j.startCcrResync(); err != nil {
				t.Fatalf("startCcrResync: %v", err)
			}

			want := DBFullSync
			if syncType == TableSync {
				want = TableFullSync
			}
			if j.Extra.PartialSnapshotParams != nil {
				t.Fatalf("the partial snapshot params %+v survive the full sync", j.Extra.PartialSnapshotParams)
			}
			if got := f.env.eventsWithPrefix("dest."); len(got) != 0 {
				t.Fatalf("no name lookup for a full sync: %v", got)
			}
			stored, hasKey := f.stored()
			for what, p := range map[string]*JobProgress{"memory": j.progress, "stored": stored} {
				expectState(t, what, p, want, BeginCreateSnapshot)
				expectResync(t, what, p.CcrResync, nil)
				if p.FullSyncInfo.Info != resync.FullSyncInfo || p.FullSyncInfo.CommitSeq != resyncCommitSeq {
					t.Fatalf("%s: full sync info %+v", what, p.FullSyncInfo)
				}
				if p.CommitSeq != resyncCommitSeq || p.SyncId != syncId+1 {
					t.Fatalf("%s: commit seq %d sync id %d", what, p.CommitSeq, p.SyncId)
				}
			}
			if hasKey {
				t.Fatalf("the stored progress still has ccr_resync")
			}
		})
	}
}

// ---------------------------------------------------------------- 7. a full sync for another reason

func TestNewSnapshotDropsPendingCcrResync(t *testing.T) {
	t.Run("direct", func(t *testing.T) {
		f := newResyncFixture(t)
		j := f.newJob(DBSync, "", "", partialResync(3001))

		if err := j.NewSnapshot(j.progress.CommitSeq, "another reason"); err != nil {
			t.Fatalf("NewSnapshot: %v", err)
		}
		stored, hasKey := f.stored()
		for what, p := range map[string]*JobProgress{"memory": j.progress, "stored": stored} {
			expectState(t, what, p, DBFullSync, BeginCreateSnapshot)
			expectResync(t, what, p.CcrResync, nil)
		}
		if hasKey {
			t.Fatalf("the stored progress still has ccr_resync")
		}
	})

	// a meta error of the resync start goes through handleError, which makes the full sync
	t.Run("meta error of the start", func(t *testing.T) {
		withPipelineCommit(t, false)
		f := newResyncFixture(t)
		f.destMeta.tableNameErr = xerror.Errorf(xerror.Meta, "fake: table %d not found", resyncDestTableId)
		j := f.newJob(DBSync, "", "", partialResync(3001))

		err := j.sync()
		if !xerror.IsCategory(err, xerror.Meta) {
			t.Fatalf("tick: %v, want a meta error", err)
		}
		if panicErr := j.handleError(j.Name, err); panicErr != nil {
			t.Fatalf("handleError: %v", panicErr)
		}
		stored, hasKey := f.stored()
		for what, p := range map[string]*JobProgress{"memory": j.progress, "stored": stored} {
			expectState(t, what, p, DBFullSync, BeginCreateSnapshot)
			expectResync(t, what, p.CcrResync, nil)
		}
		if hasKey {
			t.Fatalf("the stored progress still has ccr_resync")
		}
	})
}

// ---------------------------------------------------------------- 8. the skip the user required first

func TestUserFullSyncSkipBeforeCcrResync(t *testing.T) {
	for _, pipeline := range []bool{false, true} {
		t.Run(fmt.Sprintf("pipeline=%t", pipeline), func(t *testing.T) {
			withPipelineCommit(t, pipeline)
			f := newResyncFixture(t)
			f.destMeta.tableNames = map[int64]string{resyncDestTableId: "dest_tbl"}
			f.destMeta.partitionNames = map[int64]string{3001: "p1"}
			j := f.newJob(DBSync, "", "", partialResync(3001))
			j.Extra.SkipBinlog = true
			j.Extra.SkipBy = SkipByFullSync

			if err := j.sync(); err != nil {
				t.Fatalf("tick: %v", err)
			}

			if got := f.env.eventsWithPrefix("dest."); len(got) != 0 {
				t.Fatalf("the resync must not be attempted before the user's full sync: %v", got)
			}
			stored, hasKey := f.stored()
			for what, p := range map[string]*JobProgress{"memory": j.progress, "stored": stored} {
				expectState(t, what, p, DBFullSync, BeginCreateSnapshot)
				expectResync(t, what, p.CcrResync, nil)
				if !strings.Contains(p.FullSyncInfo.Info, "the user required skipping the binlog") {
					t.Fatalf("%s: full sync info %q, want the user's skip", what, p.FullSyncInfo.Info)
				}
			}
			if hasKey {
				t.Fatalf("the stored progress still has ccr_resync")
			}
		})
	}
}

// ---------------------------------------------------------------- 9. table sync with alias

func TestStartCcrResyncTableSyncWithAlias(t *testing.T) {
	f := newResyncFixture(t)
	f.destMeta.partitionNames = map[int64]string{3001: "p1"}
	j := f.newJob(TableSync, "src_tbl", "dest_tbl", partialResync(3001))
	if !j.IsTableSyncWithAlias() {
		t.Fatalf("the job must be a table sync with alias")
	}

	if err := j.startCcrResync(); err != nil {
		t.Fatalf("startCcrResync: %v", err)
	}

	stored, _ := f.stored()
	for what, p := range map[string]*JobProgress{"memory": j.progress, "stored": stored} {
		expectState(t, what, p, TablePartialSync, BeginCreateSnapshot)
		expectPartialSyncData(t, what, p, "src_tbl", []string{"p1"})
		expectResync(t, what, p.CcrResync, nil)
	}
}

// ---------------------------------------------------------------- 10. the wait of PrevTxnId fails

func TestStartCcrResyncPrevTxnWaitFails(t *testing.T) {
	withPipelineCommit(t, false)
	f := newResyncFixture(t)
	f.destMeta.tableNames = map[int64]string{resyncDestTableId: "dest_tbl"}
	f.destMeta.partitionNames = map[int64]string{3001: "p1"}
	j := f.newJob(DBSync, "", "", partialResync(3001))
	j.progress.PrevTxnId = 77 // the committed txn, not known visible yet
	j.progress.Persist()
	j.cancel() // the wait ends with the error of the job context

	err := j.sync()
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("tick: %v, want the error of the wait", err)
	}
	if got := f.env.eventsWithPrefix("dest."); len(got) != 0 {
		t.Fatalf("no name lookup before the txn is visible: %v", got)
	}
	stored, hasKey := f.stored()
	for what, p := range map[string]*JobProgress{"memory": j.progress, "stored": stored} {
		expectState(t, what, p, DBIncrementalSync, Done)
		expectResync(t, what, p.CcrResync, partialResync(3001))
		if p.PrevTxnId != 77 {
			t.Fatalf("%s: prev txn id %d, want 77", what, p.PrevTxnId)
		}
	}
	if !hasKey {
		t.Fatalf("the stored progress lost ccr_resync")
	}
}

// ---------------------------------------------------------------- 11. the commit plans the resync (flag on / off)

func notContinuousCommitResult(partitionIds ...int64) *festruct.TCommitTxnResult_ {
	resp := festruct.NewTCommitTxnResult_()
	resp.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}
	resp.CcrNotContinuousPartitionIds = partitionIds
	return resp
}

// The classic commit: a restart left the upsert in CommitTransaction, the tick recovers it (handleUpsert) and commits.
func TestHandleUpsertCommitPlansCcrResync(t *testing.T) {
	for _, flagOn := range []bool{true, false} {
		t.Run(fmt.Sprintf("flag=%t", flagOn), func(t *testing.T) {
			withPipelineCommit(t, false)
			withFlag(t, resyncNotContinuousPartitions, flagOn)
			f := newResyncFixture(t)
			f.fe.commitResult = notContinuousCommitResult(3001)
			j := f.newJob(DBSync, "", "", nil)

			commitSeq := resyncCommitSeq + 1
			sources := []*festruct.TCcrPartitionSource{ccrSource(3001, 4001)}
			persisted := map[string]any{
				"commit_seq":     commitSeq,
				"txn_id":         int64(601),
				"dest_table_ids": []int64{resyncDestTableId},
				"table_records":  []*record.TableRecord{ccrTableRecord(resyncSrcTableId, 4001)},
				"commit_infos":   []any{},
				"ccr_sources":    sources,
			}
			j.progress.StartHandle(commitSeq)
			j.progress.NextSubCheckpoint(CommitTransaction, persisted)
			j = f.restart(j)
			j.cancel() // a resync start would block on the wait of the committed txn

			if err := j.sync(); err != nil {
				t.Fatalf("tick: %v", err)
			}

			if len(f.fe.commitSources) != 1 || !reflect.DeepEqual(f.fe.commitSources[0], sources) {
				t.Fatalf("the commit must carry the ccr sources, got %v", f.fe.commitSources)
			}
			var want *ccrResync
			if flagOn {
				want = partialResyncWithSrc(3001)
			}
			stored, hasKey := f.stored()
			for what, p := range map[string]*JobProgress{"memory": j.progress, "stored": stored} {
				expectState(t, what, p, DBIncrementalSync, Done)
				expectResync(t, what, p.CcrResync, want)
				if p.CommitSeq != commitSeq || p.PrevCommitSeq != commitSeq || p.PrevTxnId != 601 {
					t.Fatalf("%s: commit seq %d/%d prev txn %d", what, p.PrevCommitSeq, p.CommitSeq, p.PrevTxnId)
				}
			}
			if hasKey != flagOn {
				t.Fatalf("stored ccr_resync key %t, want %t", hasKey, flagOn)
			}
			if !flagOn {
				return
			}

			// the next tick starts it: it waits the committed txn first, and keeps it pending when the wait fails
			err := j.sync()
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("next tick: %v, want the error of the wait of txn 601", err)
			}
			if got := f.env.eventsWithPrefix("rpc.GetBinlog"); len(got) != 0 {
				t.Fatalf("a pending resync must block the binlogs: %v", got)
			}
			stored, _ = f.stored()
			expectResync(t, "stored after the next tick", stored.CcrResync, want)
		})
	}
}

// The pipeline commit: the txn of the not continuous partitions is committed, the resync is persisted with
// RollbackPipeline, the later running txn is rolled back, and the Done state starts the resync.
func TestPipelineCommitPlansCcrResync(t *testing.T) {
	for _, flagOn := range []bool{true, false} {
		t.Run(fmt.Sprintf("flag=%t", flagOn), func(t *testing.T) {
			withPipelineCommit(t, true)
			withFlag(t, resyncNotContinuousPartitions, flagOn)
			f := newResyncFixture(t)
			f.fe.commitResult = notContinuousCommitResult(3001)
			stopErr := errors.New("fake: stop the pipeline")
			f.fe.getBinlog = func() (*festruct.TGetBinlogResult_, error) { return nil, stopErr }
			j := f.newJob(DBSync, "", "", nil)
			j.cancel() // a resync start would block on the wait of the committed txn

			committed := &TxnContext{CommitSeq: resyncCommitSeq + 1, TxnId: 501, DestTableIds: []int64{resyncDestTableId},
				CcrSources:   []*festruct.TCcrPartitionSource{ccrSource(3001, 4001)},
				TableRecords: []*record.TableRecord{ccrTableRecord(resyncSrcTableId, 4001)}}
			running := []*TxnContext{committed}
			if flagOn {
				running = append(running, &TxnContext{CommitSeq: resyncCommitSeq + 2, TxnId: 502,
					DestTableIds: []int64{resyncDestTableId}})
			}
			// as the CommitPipeline state leaves it: the data in memory, checkpointed in CommitPipelineTransaction
			data := &PipelineInMemoryData{RunningTxnList: running, CommitableTxn: committed}
			j.initializePipelineContext()
			j.pipelineCtx.NextCommitSeq = running[len(running)-1].CommitSeq // the binlogs of the launched txns are fetched
			j.progress.NextSubVolatile(CommitPipeline, data)
			j.progress.NextSubCheckpoint(CommitPipelineTransaction, data)

			err := j.sync()

			if got := f.env.eventsWithPrefix("rpc.CommitTransaction"); !reflect.DeepEqual(got,
				[]string{"rpc.CommitTransaction(dest,501)"}) {
				t.Fatalf("commits %v", got)
			}
			stored, hasKey := f.stored()
			if !flagOn {
				// the pipeline goes on fetching binlogs, the fake stops it
				if !errors.Is(err, stopErr) {
					t.Fatalf("tick: %v, want the fake stop", err)
				}
				for what, p := range map[string]*JobProgress{"memory": j.progress, "stored": stored} {
					expectResync(t, what, p.CcrResync, nil)
				}
				if hasKey {
					t.Fatalf("the stored progress has ccr_resync with the flag off")
				}
				for _, progress := range f.db.history() {
					if strings.Contains(progress, `"ccr_resync"`) {
						t.Fatalf("a progress with ccr_resync was persisted with the flag off: %s", progress)
					}
				}
				return
			}

			if !errors.Is(err, context.Canceled) {
				t.Fatalf("tick: %v, want the error of the wait of txn 501 by the resync start", err)
			}
			// the resync is persisted in the same write as the commit seq and RollbackPipeline
			persistedWithRollback := false
			for _, progress := range f.db.history() {
				var p JobProgress
				if err := json.Unmarshal([]byte(progress), &p); err != nil {
					t.Fatalf("unmarshal persisted progress: %v", err)
				}
				if p.SubSyncState == RollbackPipeline {
					if p.CommitSeq != committed.CommitSeq || !reflect.DeepEqual(p.CcrResync, partialResyncWithSrc(3001)) {
						t.Fatalf("RollbackPipeline persisted without the commit and the resync: %s", progress)
					}
					persistedWithRollback = true
				}
			}
			if !persistedWithRollback {
				t.Fatalf("RollbackPipeline was never persisted: %v", f.db.history())
			}
			if got := f.env.eventsWithPrefix("rpc.RollbackTransaction"); !reflect.DeepEqual(got,
				[]string{"rpc.RollbackTransaction(dest,502)"}) {
				t.Fatalf("the later txn must be rolled back, got %v", got)
			}
			if got := f.env.eventsWithPrefix("rpc.GetBinlog"); len(got) != 0 {
				t.Fatalf("the pipeline must not go on after the not continuous commit: %v", got)
			}
			for what, p := range map[string]*JobProgress{"memory": j.progress, "stored": stored} {
				expectState(t, what, p, DBIncrementalSync, Done)
				expectResync(t, what, p.CcrResync, partialResyncWithSrc(3001))
				if p.CommitSeq != committed.CommitSeq || p.PrevTxnId != 501 {
					t.Fatalf("%s: commit seq %d prev txn %d", what, p.CommitSeq, p.PrevTxnId)
				}
			}
			if !hasKey {
				t.Fatalf("the stored progress lost ccr_resync")
			}
			if j.pipelineCtx != nil {
				t.Fatalf("the pipeline must be reset")
			}
		})
	}
}

// ---------------------------------------------------------------- 12. the final result of the continuity of a commit
//
// The FE tells which partitions a commit did not continue when the txn is made visible. Before that it skips the
// partitions that have an earlier txn not visible yet, so with the resync on the commit must wait for the txn to be
// visible, and a commit whose final result is not known (PUBLISH_TIMEOUT, a lost response, a restart) syncs again all
// the partitions the txn writes with a CCR source. These tests drive the commit of the upsert of commit seq
// resyncUpsertSeq, and the rollback that finds its txn committed, in the classic and the pipeline commit.

const (
	resyncUpsertSeq = resyncCommitSeq + 1
	resyncTxnId     = int64(501)
)

// commitMode is how the upsert is committed.
type commitMode struct {
	name     string
	pipeline bool
	syncType SyncType
}

var commitModes = []commitMode{
	{"classic/table sync", false, TableSync},
	{"classic/db sync", false, DBSync},
	{"pipeline/table sync", true, TableSync},
	{"pipeline/db sync", true, DBSync},
}

func (m commitMode) incrementalSyncState() SyncState {
	if m.syncType == TableSync {
		return TableIncrementalSync
	}
	return DBIncrementalSync
}

func commitResultWith(code tstatus.TStatusCode, partitionIds ...int64) *festruct.TCommitTxnResult_ {
	resp := festruct.NewTCommitTxnResult_()
	resp.Status = &tstatus.TStatus{StatusCode: code}
	resp.CcrNotContinuousPartitionIds = partitionIds
	return resp
}

// txnCommittedStatus is the answer of the target FE to the rollback of a txn that is committed, not visible yet.
func txnCommittedStatus(txnId int64) *tstatus.TStatus {
	return &tstatus.TStatus{StatusCode: tstatus.TStatusCode_ANALYSIS_ERROR, ErrorMsgs: []string{fmt.Sprintf(
		"errCode = 2, detailMessage = transaction [%d] is already COMMITTED, could not abort.", txnId)}}
}

// txnNotFoundStatus is the answer of the target FE to the rollback of a txn that is visible: the rollback only finds
// the running txns (prepared or committed), so it is a txn not found, as one that never existed.
func txnNotFoundStatus() *tstatus.TStatus {
	return &tstatus.TStatus{StatusCode: tstatus.TStatusCode_ANALYSIS_ERROR,
		ErrorMsgs: []string{"errCode = 2, detailMessage = transaction not found"}}
}

// resyncUpsertSources are the CCR sources of the txn of the upsert, and the table records they are mapped to the
// source table by: the txn writes the target partitions 3002 and 3001 (not sorted) of the source table.
func resyncUpsertSources() ([]*festruct.TCcrPartitionSource, []*record.TableRecord) {
	return []*festruct.TCcrPartitionSource{ccrSource(3002, 4002), ccrSource(3001, 4001)},
		[]*record.TableRecord{ccrTableRecord(resyncSrcTableId, 4001, 4002)}
}

// classicUpsertData is what the classic upsert persists in CommitTransaction and RollbackTransaction.
func classicUpsertData(sources []*festruct.TCcrPartitionSource, tableRecords []*record.TableRecord) map[string]any {
	return map[string]any{
		"commit_seq":     resyncUpsertSeq,
		"txn_id":         resyncTxnId,
		"dest_table_ids": []int64{resyncDestTableId},
		"table_records":  tableRecords,
		"commit_infos":   []any{},
		"ccr_sources":    sources,
	}
}

// stageCommit makes a job of the mode in the state a tick commits the txn of the upsert in. The classic job was
// restarted in CommitTransaction. The pipeline is running, with the txn to commit in front of the running ones, and a
// later txn after it if asked: it is rolled back when the commit plans a resync.
func (f *resyncFixture) stageCommit(m commitMode, withSources, withLaterTxn bool) *Job {
	f.t.Helper()
	var sources []*festruct.TCcrPartitionSource
	var tableRecords []*record.TableRecord
	if withSources {
		sources, tableRecords = resyncUpsertSources()
	}
	j := f.newJob(m.syncType, "tbl", "tbl", nil)
	if !m.pipeline {
		j.progress.StartHandle(resyncUpsertSeq)
		j.progress.NextSubCheckpoint(CommitTransaction, classicUpsertData(sources, tableRecords))
		return f.restart(j)
	}

	committed := &TxnContext{CommitSeq: resyncUpsertSeq, TxnId: resyncTxnId, DestTableIds: []int64{resyncDestTableId},
		CcrSources: sources, TableRecords: tableRecords}
	running := []*TxnContext{committed}
	if withLaterTxn {
		running = append(running, &TxnContext{CommitSeq: resyncUpsertSeq + 1, TxnId: resyncTxnId + 1,
			DestTableIds: []int64{resyncDestTableId}})
	}
	// This is the state the CommitPipeline state leaves: the data in memory, checkpointed in CommitPipelineTransaction.
	data := &PipelineInMemoryData{RunningTxnList: running, CommitableTxn: committed}
	j.initializePipelineContext()
	// The binlogs of the launched txns are fetched already.
	j.pipelineCtx.NextCommitSeq = running[len(running)-1].CommitSeq
	j.progress.NextSubVolatile(CommitPipeline, data)
	j.progress.NextSubCheckpoint(CommitPipelineTransaction, data)
	return j
}

// stopPipelineAtBinlogs makes the fetch of the binlogs fail, to stop a pipeline that goes on after the commit.
func (f *resyncFixture) stopPipelineAtBinlogs() error {
	stopErr := errors.New("fake: stop the pipeline")
	f.fe.getBinlog = func() (*festruct.TGetBinlogResult_, error) { return nil, stopErr }
	return stopErr
}

// resyncTickTimeout is how long a tick may take before tick interrupts it.
const resyncTickTimeout = 20 * time.Second

// tick runs one tick of the job. A pipeline that planned no resync to stop it waits for the later txns it runs, that
// nothing ingests here, and would never end the tick, and a resync that is planned by mistake waits for a txn status
// that nothing answers. The tick is interrupted after resyncTickTimeout and the test fails, instead of hanging.
func (f *resyncFixture) tick(j *Job) error {
	f.t.Helper()
	done := make(chan error, 1)
	go func() { done <- j.sync() }()
	select {
	case err := <-done:
		return err
	case <-time.After(resyncTickTimeout):
		// This ends the wait of the resync, and the loop of the pipeline in its next round.
		j.cancel()
		atomic.AddInt32(&j.Extra.InterruptSignal, 1)
		err := <-done
		f.t.Fatalf("the tick did not end in %s, it was interrupted and returned %v", resyncTickTimeout, err)
		return err
	}
}

// expectTickResult checks the error of the tick that commits the txn (or finds it committed). The classic job ends the
// tick with the commit. The pipeline goes on: with a resync planned the Done state starts it, and the wait for the
// committed txn fails because the test cancelled the job, else it fetches the binlogs, and the fake stops it.
func expectTickResult(t *testing.T, m commitMode, resyncPlanned bool, stopErr, err error) {
	t.Helper()
	switch {
	case !m.pipeline:
		if err != nil {
			t.Fatalf("tick: %v", err)
		}
	case resyncPlanned:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("tick: %v, want the error of the wait of the committed txn by the resync start", err)
		}
	default:
		if !errors.Is(err, stopErr) {
			t.Fatalf("tick: %v, want the fake stop", err)
		}
	}
}

// expectCommitOnlyCommit checks the only_commit of every commit the target FE got.
func expectCommitOnlyCommit(t *testing.T, f *resyncFixture, want ...bool) {
	t.Helper()
	f.fe.mu.Lock()
	defer f.fe.mu.Unlock()
	if !reflect.DeepEqual(f.fe.commitOnlyCommit, want) {
		t.Fatalf("only_commit of the commits %v, want %v", f.fe.commitOnlyCommit, want)
	}
}

// expectApplied checks the progress after the txn of the upsert was committed (or found committed), with the resync
// planned for it (nil for none): the progress is at its commit seq, and every progress that was persisted with the txn
// applied has the resync too, as a restart between two writes would lose it.
func expectApplied(t *testing.T, f *resyncFixture, m commitMode, j *Job, want *ccrResync) {
	t.Helper()
	stored, hasKey := f.stored()
	for what, p := range map[string]*JobProgress{"memory": j.progress, "stored": stored} {
		if m.pipeline && want == nil {
			// The pipeline goes on to the next binlogs, in states of its own.
			if p.SyncState != m.incrementalSyncState() {
				t.Fatalf("%s: sync state %s, want %s", what, p.SyncState, m.incrementalSyncState())
			}
		} else {
			expectState(t, what, p, m.incrementalSyncState(), Done)
		}
		expectResync(t, what, p.CcrResync, want)
		if p.CommitSeq != resyncUpsertSeq || p.PrevCommitSeq != resyncUpsertSeq || p.PrevTxnId != resyncTxnId {
			t.Fatalf("%s: commit seq %d/%d prev txn %d, want %d/%d and %d", what, p.PrevCommitSeq, p.CommitSeq,
				p.PrevTxnId, resyncUpsertSeq, resyncUpsertSeq, resyncTxnId)
		}
	}
	if hasKey != (want != nil) {
		t.Fatalf("the stored progress has ccr_resync %t, want %t", hasKey, want != nil)
	}

	applied := 0
	for _, raw := range f.db.history() {
		var p JobProgress
		if err := json.Unmarshal([]byte(raw), &p); err != nil {
			t.Fatalf("unmarshal persisted progress: %v", err)
		}
		if p.PrevTxnId == resyncTxnId {
			applied++
			expectResync(t, "a progress persisted with the applied txn", p.CcrResync, want)
		}
	}
	if applied == 0 {
		t.Fatalf("the progress with the applied txn was never persisted")
	}
}

// The resync is on and the txn carries CCR sources: the commit is not sent with only_commit, so the FE tells the
// result after the txn is visible. The first case is the review example: the partition is at version 7 with the
// txn of version 8 not visible yet and the txn writes 9, so the FE does not tell it before 9 is visible, and tells it
// when it is.
func TestCcrCommitWaitsForTheFinalResult(t *testing.T) {
	cases := []struct {
		name string
		// The answer to a commit with only_commit, nil for the same answer as the others.
		predicted *festruct.TCommitTxnResult_
		final     *festruct.TCommitTxnResult_
		want      *ccrResync
	}{
		{
			name:      "the partition skipped before the txn is visible",
			predicted: commitResultWith(tstatus.TStatusCode_OK),
			final:     commitResultWith(tstatus.TStatusCode_OK, 3001),
			want:      partialResyncWithSrc(3001),
		},
		{
			name:  "continuous",
			final: commitResultWith(tstatus.TStatusCode_OK),
		},
	}
	for _, m := range commitModes {
		for _, c := range cases {
			t.Run(m.name+"/"+c.name, func(t *testing.T) {
				withPipelineCommit(t, m.pipeline)
				withFlag(t, resyncNotContinuousPartitions, true)
				f := newResyncFixture(t)
				f.fe.commitResult, f.fe.commitResultOnlyCommit = c.final, c.predicted
				stopErr := f.stopPipelineAtBinlogs()
				j := f.stageCommit(m, true, c.want != nil)
				j.cancel() // The start of a resync waits for the committed txn, this stops the wait.

				err := f.tick(j)

				expectTickResult(t, m, c.want != nil, stopErr, err)
				expectCommitOnlyCommit(t, f, false)
				expectApplied(t, f, m, j, c.want)
			})
		}
	}
}

// The commit returns PUBLISH_TIMEOUT: the txn is waited visible, but the list is the one before that. Every
// partition of the txn is synced again, and it is persisted with the commit.
func TestCcrCommitPublishTimeoutPlansAllPartitions(t *testing.T) {
	for _, m := range commitModes {
		t.Run(m.name, func(t *testing.T) {
			withPipelineCommit(t, m.pipeline)
			withFlag(t, resyncNotContinuousPartitions, true)
			f := newResyncFixture(t)
			mysql := f.useFakeMysql(nil)
			// The FE tells the partitions it can predict, and none here.
			f.fe.commitResult = commitResultWith(tstatus.TStatusCode_PUBLISH_TIMEOUT)
			j := f.stageCommit(m, true, true)
			if m.pipeline {
				// The wait of the commit uses the context of the pipeline, so cancelling the job only stops the
				// start of the resync.
				j.cancel()
			}

			err := f.tick(j)

			expectTickResult(t, m, true, nil, err)
			if got := mysql.queries(resyncTxnId); got != 1 {
				t.Fatalf("the txn must be waited visible: %d queries of its status", got)
			}
			expectCommitOnlyCommit(t, f, false)
			// The partitions are sorted, as the partial sync takes them.
			expectApplied(t, f, m, j, partialResyncWithSrc(3001, 3002))
		})
	}
}

// The commit rpc fails, or the wait of the publish after PUBLISH_TIMEOUT fails, so the result of the commit is lost
// while the txn is committed in the target: the rollback finds it committed, and every partition of the txn is synced
// again. A restart in between (the progress persisted before the rollback) gets there too.
func TestCcrLostCommitResponsePlansAllPartitions(t *testing.T) {
	triggers := []struct {
		name  string
		setup func(f *resyncFixture, m commitMode, j *Job)
	}{
		{"the rpc of the commit fails", func(f *resyncFixture, _ commitMode, _ *Job) {
			f.fe.commitErr = xerror.Errorf(xerror.Normal, "fake: the commit rpc timed out")
		}},
		{"the wait of the publish fails", func(f *resyncFixture, m commitMode, j *Job) {
			f.fe.commitResult = commitResultWith(tstatus.TStatusCode_PUBLISH_TIMEOUT)
			if m.pipeline {
				j.pipelineCtx.Cancel()
			} else {
				j.cancel()
			}
		}},
	}
	for _, m := range commitModes {
		for _, trigger := range triggers {
			for _, restart := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/%s/restart=%t", m.name, trigger.name, restart), func(t *testing.T) {
					withPipelineCommit(t, m.pipeline)
					withFlag(t, resyncNotContinuousPartitions, true)
					f := newResyncFixture(t)
					f.fe.rollbackStatus = map[int64]*tstatus.TStatus{resyncTxnId: txnCommittedStatus(resyncTxnId)}
					j := f.stageCommit(m, true, true)
					trigger.setup(f, m, j)

					if err := f.tick(j); err == nil {
						t.Fatalf("the tick must fail")
					}
					stored, hasKey := f.stored()
					if hasKey || stored.PrevTxnId != -1 {
						t.Fatalf("nothing is known of the txn yet: ccr_resync %t, prev txn %d", hasKey, stored.PrevTxnId)
					}
					if restart {
						j = f.restart(j)
					}
					j.cancel() // The start of the resync waits for the committed txn, this stops the wait.

					err := f.tick(j)

					expectTickResult(t, m, true, nil, err)
					expectCommitOnlyCommit(t, f, false)
					expectApplied(t, f, m, j, partialResyncWithSrc(3001, 3002))
					if m.pipeline {
						// The later txn is rolled back after the committed one, and before the resync starts.
						first := f.env.indexOf(fmt.Sprintf("rpc.RollbackTransaction(%s,%d)", f.destHost, resyncTxnId))
						later := f.env.indexOf(fmt.Sprintf("rpc.RollbackTransaction(%s,%d)", f.destHost, resyncTxnId+1))
						if first == -1 || later == -1 || first > later {
							t.Fatalf("rollbacks in the wrong order, events %v", f.env.events)
						}
					}
					if got := f.env.eventsWithPrefix("rpc.GetBinlog"); len(got) != 0 {
						t.Fatalf("the pending resync must block the binlogs: %v", got)
					}
				})
			}
		}
	}
}

// The syncer stops after the target FE committed the txn and before it persisted anything of it, so the progress a
// restart finds is the one before the commit. The pipeline rolls the txn back, and finds it committed. The classic job
// commits it again, and the FE answers with the final result of the txn it committed already, as it does for a txn
// that is committed or visible.
func TestCcrRestartAfterCommitBeforePersist(t *testing.T) {
	for _, m := range commitModes {
		t.Run(m.name, func(t *testing.T) {
			withPipelineCommit(t, m.pipeline)
			withFlag(t, resyncNotContinuousPartitions, true)
			f := newResyncFixture(t)
			stopErr := f.stopPipelineAtBinlogs()
			f.fe.commitResult = commitResultWith(tstatus.TStatusCode_OK)
			f.fe.onCommit = func() { f.db.loseWrites(true) }
			j := f.stageCommit(m, true, false)

			err := f.tick(j)

			expectTickResult(t, m, false, stopErr, err)
			f.db.loseWrites(false)
			wantSub := CommitTransaction
			if m.pipeline {
				wantSub = CommitPipelineTransaction
			}
			stored, hasKey := f.stored()
			expectState(t, "stored", stored, m.incrementalSyncState(), wantSub)
			if hasKey || stored.PrevTxnId != -1 || stored.PrevCommitSeq != resyncCommitSeq {
				t.Fatalf("the restart must find the progress before the commit: ccr_resync %t, prev txn %d, prev commit seq %d",
					hasKey, stored.PrevTxnId, stored.PrevCommitSeq)
			}

			f.fe.onCommit, f.fe.commitOnlyCommit = nil, nil
			want := partialResyncWithSrc(3001, 3002)
			if m.pipeline {
				f.fe.rollbackStatus = map[int64]*tstatus.TStatus{resyncTxnId: txnCommittedStatus(resyncTxnId)}
			} else {
				f.fe.commitResultOnlyCommit = commitResultWith(tstatus.TStatusCode_OK)
				f.fe.commitResult = commitResultWith(tstatus.TStatusCode_OK, 3001)
				want = partialResyncWithSrc(3001)
			}
			j = f.restart(j)
			j.cancel() // The start of the resync waits for the committed txn, this stops the wait.

			err = f.tick(j)

			expectTickResult(t, m, true, nil, err)
			if !m.pipeline {
				expectCommitOnlyCommit(t, f, false)
			}
			expectApplied(t, f, m, j, want)
		})
	}
}

// The same restart for a target FE that rejects the commit of a txn that is committed already, instead of answering the
// result of it again as above: the classic job rolls the txn back, finds it committed, and syncs again all its
// partitions, as for a lost response. The pipeline never commits a txn again after a restart, it rolls it back.
func TestCcrRestartAfterCommitBeforePersistCommitRejected(t *testing.T) {
	for _, m := range commitModes {
		if m.pipeline {
			continue
		}
		t.Run(m.name, func(t *testing.T) {
			withPipelineCommit(t, m.pipeline)
			withFlag(t, resyncNotContinuousPartitions, true)
			f := newResyncFixture(t)
			f.fe.commitResult = commitResultWith(tstatus.TStatusCode_OK)
			f.fe.onCommit = func() { f.db.loseWrites(true) }
			j := f.stageCommit(m, true, false)

			if err := f.tick(j); err != nil {
				t.Fatalf("tick: %v", err)
			}
			f.db.loseWrites(false)
			stored, hasKey := f.stored()
			expectState(t, "stored", stored, m.incrementalSyncState(), CommitTransaction)
			if hasKey || stored.PrevTxnId != -1 || stored.PrevCommitSeq != resyncCommitSeq {
				t.Fatalf("the restart must find the progress before the commit: ccr_resync %t, prev txn %d, prev commit seq %d",
					hasKey, stored.PrevTxnId, stored.PrevCommitSeq)
			}

			f.fe.onCommit, f.fe.commitOnlyCommit = nil, nil
			f.fe.commitResult = commitResultWith(tstatus.TStatusCode_ANALYSIS_ERROR)
			f.fe.rollbackStatus = map[int64]*tstatus.TStatus{resyncTxnId: txnCommittedStatus(resyncTxnId)}
			j = f.restart(j)
			j.cancel() // The start of the resync waits for the committed txn, this stops the wait.

			if err := f.tick(j); err == nil {
				t.Fatalf("the tick of the rejected commit must fail")
			}
			stored, hasKey = f.stored()
			expectState(t, "stored after the rejected commit", stored, m.incrementalSyncState(), RollbackTransaction)
			if hasKey {
				t.Fatalf("nothing is known of the txn yet: ccr_resync %t", hasKey)
			}

			if err := f.tick(j); err != nil {
				t.Fatalf("tick: %v", err)
			}
			expectCommitOnlyCommit(t, f, false)
			expectApplied(t, f, m, j, partialResyncWithSrc(3001, 3002))
		})
	}
}

// The txn of a lost commit response is visible by the time it is rolled back, and the target FE finds no running txn to
// roll back, as for a txn that never was: nothing tells the syncer that it was committed, so it plans nothing and
// handles the binlog of the upsert again, as it always did. This is the window of a lost result that this change does
// not close, and it relies on the target FE to tell the replayed commit not continuous: the partitions hold the token
// the first commit gave them, which is not the token the source had before the write (that is read from the code of
// the FE, assignStateTokens, and is not run here).
func TestCcrLostCommitResponseOfVisibleTxnIsReplayed(t *testing.T) {
	for _, m := range commitModes {
		t.Run(m.name, func(t *testing.T) {
			withPipelineCommit(t, m.pipeline)
			withFlag(t, resyncNotContinuousPartitions, true)
			f := newResyncFixture(t)
			f.fe.commitErr = xerror.Errorf(xerror.Normal, "fake: the commit rpc timed out")
			f.fe.rollbackStatus = map[int64]*tstatus.TStatus{resyncTxnId: txnNotFoundStatus()}
			stopErr := f.stopPipelineAtBinlogs()
			j := f.stageCommit(m, true, true)

			if err := f.tick(j); err == nil {
				t.Fatalf("the tick must fail")
			}
			// The classic job rolls the progress back in this tick, and fetches the binlogs in the next. The pipeline
			// rolls the txns back and fetches the binlogs in this one.
			err := f.tick(j)
			if !m.pipeline {
				if err != nil {
					t.Fatalf("tick: %v", err)
				}
				err = f.tick(j)
			}
			if !errors.Is(err, stopErr) {
				t.Fatalf("tick: %v, want the fake stop of the fetch of the binlogs", err)
			}

			stored, hasKey := f.stored()
			// The pipeline is in a state of its own in memory, it went on to fetch the binlogs.
			expectState(t, "stored", stored, m.incrementalSyncState(), Done)
			for what, p := range map[string]*JobProgress{"memory": j.progress, "stored": stored} {
				if p.SyncState != m.incrementalSyncState() {
					t.Fatalf("%s: sync state %s, want %s", what, p.SyncState, m.incrementalSyncState())
				}
				expectResync(t, what, p.CcrResync, nil)
				if p.CommitSeq != resyncCommitSeq || p.PrevCommitSeq != resyncCommitSeq || p.PrevTxnId != -1 {
					t.Fatalf("%s: commit seq %d/%d prev txn %d, want the progress before the txn", what,
						p.PrevCommitSeq, p.CommitSeq, p.PrevTxnId)
				}
			}
			if hasKey {
				t.Fatalf("the stored progress has ccr_resync")
			}
			for _, progress := range f.db.history() {
				if strings.Contains(progress, `"ccr_resync"`) {
					t.Fatalf("a progress with ccr_resync was persisted: %s", progress)
				}
			}
			// The binlog of the upsert is fetched again, from the commit seq before it.
			if got := f.env.eventsWithPrefix("rpc.GetBinlog(src,100)"); len(got) == 0 {
				t.Fatalf("the binlogs after commit seq %d must be fetched again: %v", resyncCommitSeq, f.env.events)
			}
		})
	}
}

// The classic job of a db sync persists twice when it finds the txn committed (the table commit seqs, then the done
// state), and the resync is in both writes, so a stop between them does not lose it.
func TestCcrClassicCommittedPersistsTheResyncTwice(t *testing.T) {
	m := commitMode{"classic/db sync", false, DBSync}
	triggers := []struct {
		name  string
		setup func(f *resyncFixture)
		ticks int
		want  *ccrResync
	}{
		{"the commit tells the partitions", func(f *resyncFixture) {
			f.fe.commitResult = commitResultWith(tstatus.TStatusCode_OK, 3001)
		}, 1, partialResyncWithSrc(3001)},
		{"the rollback finds the txn committed", func(f *resyncFixture) {
			f.fe.commitErr = xerror.Errorf(xerror.Normal, "fake: the commit rpc timed out")
			f.fe.rollbackStatus = map[int64]*tstatus.TStatus{resyncTxnId: txnCommittedStatus(resyncTxnId)}
		}, 2, partialResyncWithSrc(3001, 3002)},
	}
	for _, trigger := range triggers {
		t.Run(trigger.name, func(t *testing.T) {
			withPipelineCommit(t, m.pipeline)
			withFlag(t, resyncNotContinuousPartitions, true)
			f := newResyncFixture(t)
			trigger.setup(f)
			j := f.stageCommit(m, true, false)
			j.progress.TableCommitSeqMap = map[int64]int64{resyncDestTableId: resyncCommitSeq}
			j.cancel() // The start of the resync waits for the committed txn, this stops the wait.

			for tick := 1; tick <= trigger.ticks; tick++ {
				err := f.tick(j)
				if (err != nil) != (tick < trigger.ticks) {
					t.Fatalf("tick %d of %d: %v", tick, trigger.ticks, err)
				}
			}

			expectApplied(t, f, m, j, trigger.want)
			applied := 0
			for _, raw := range f.db.history() {
				var p JobProgress
				if err := json.Unmarshal([]byte(raw), &p); err != nil {
					t.Fatalf("unmarshal persisted progress: %v", err)
				}
				if p.PrevTxnId == resyncTxnId {
					applied++
					if p.TableCommitSeqMap[resyncDestTableId] != resyncUpsertSeq {
						t.Fatalf("a progress with the txn applied lacks its table commit seq: %s", raw)
					}
				}
			}
			if applied != 2 {
				t.Fatalf("the progress with the txn applied was persisted %d times, want 2 (the table commit seqs, done)",
					applied)
			}
		})
	}
}

// A rollback after the committed txn fails, and is retried (in the same process or after a restart): the resync of the
// committed txn is persisted as soon as the txn is found committed, with its commit seq, and not after the later txns
// are rolled back, so it is not lost with the failed tick. The retry may find the txn not found, as it is visible
// by then (the target FE only knows a running txn to roll back), and it plans nothing then: the one persisted is the
// resync of the txn, and it is started.
func TestCcrPipelineRollbackRetryKeepsResync(t *testing.T) {
	m := commitMode{"pipeline/db sync", true, DBSync}
	for _, visibleOnRetry := range []bool{false, true} {
		for _, restart := range []bool{false, true} {
			t.Run(fmt.Sprintf("visible on retry=%t/restart=%t", visibleOnRetry, restart), func(t *testing.T) {
				withPipelineCommit(t, true)
				withFlag(t, resyncNotContinuousPartitions, true)
				f := newResyncFixture(t)
				f.fe.rollbackStatus = map[int64]*tstatus.TStatus{resyncTxnId: txnCommittedStatus(resyncTxnId)}
				f.fe.rollbackFailures = map[int64]int{resyncTxnId + 1: 1}
				// The syncer restarted with the txns running, so the tick rolls them back.
				j := f.restart(f.stageCommit(m, true, true))
				j.cancel() // The start of the resync waits for the committed txn, this stops the wait.

				err := f.tick(j)

				if err == nil || errors.Is(err, context.Canceled) {
					t.Fatalf("tick: %v, want the failure of the rollback of the later txn", err)
				}
				// The txn is applied, and the resync is persisted with it, in the state that rolls the later txns back.
				stored, hasKey := f.stored()
				expectState(t, "stored after the failed tick", stored, DBIncrementalSync, RollbackPipeline)
				expectResync(t, "stored after the failed tick", stored.CcrResync, partialResyncWithSrc(3001, 3002))
				if !hasKey || stored.CommitSeq != resyncUpsertSeq || stored.PrevCommitSeq != resyncUpsertSeq ||
					stored.PrevTxnId != resyncTxnId {
					t.Fatalf("stored after the failed tick: ccr_resync %t, commit seq %d/%d, prev txn %d, want the txn applied",
						hasKey, stored.PrevCommitSeq, stored.CommitSeq, stored.PrevTxnId)
				}
				if visibleOnRetry {
					f.fe.mu.Lock()
					f.fe.rollbackStatus[resyncTxnId] = txnNotFoundStatus()
					f.fe.mu.Unlock()
				}
				if restart {
					j = f.restart(j)
					j.cancel()
				}

				err = f.tick(j)

				expectTickResult(t, m, true, nil, err)
				expectApplied(t, f, m, j, partialResyncWithSrc(3001, 3002))
				wantRollbacks := []string{
					fmt.Sprintf("rpc.RollbackTransaction(%s,%d)", f.destHost, resyncTxnId),
					fmt.Sprintf("rpc.RollbackTransaction(%s,%d)", f.destHost, resyncTxnId+1),
					fmt.Sprintf("rpc.RollbackTransaction(%s,%d)", f.destHost, resyncTxnId+1),
				}
				if got := f.env.eventsWithPrefix("rpc.RollbackTransaction"); !reflect.DeepEqual(got, wantRollbacks) {
					t.Fatalf("confirmed head txn must not be rolled back again on retry: got %v, want %v", got, wantRollbacks)
				}
				if got := f.env.eventsWithPrefix("rpc.GetBinlog"); len(got) != 0 {
					t.Fatalf("the pending resync must block the binlogs: %v", got)
				}
			})
		}
	}
}

// The resync is off, or the txn carries no CCR source: the commit is sent as feature_skip_waiting_txn_publish says.
// With the resync on and CCR sources, it is sent without only_commit, whatever that feature says.
func TestCcrCommitOnlyCommit(t *testing.T) {
	for _, m := range commitModes {
		for _, resyncOn := range []bool{true, false} {
			for _, withSources := range []bool{true, false} {
				for _, skipWaiting := range []bool{true, false} {
					name := fmt.Sprintf("%s/resync=%t/sources=%t/skip waiting=%t", m.name, resyncOn, withSources, skipWaiting)
					t.Run(name, func(t *testing.T) {
						withPipelineCommit(t, m.pipeline)
						withFlag(t, resyncNotContinuousPartitions, resyncOn)
						withFlag(t, &featureSkipWaitingTxnPublish, skipWaiting)
						f := newResyncFixture(t)
						f.fe.commitResult = commitResultWith(tstatus.TStatusCode_OK)
						stopErr := f.stopPipelineAtBinlogs()
						j := f.stageCommit(m, withSources, false)

						err := f.tick(j)

						expectTickResult(t, m, false, stopErr, err)
						expectCommitOnlyCommit(t, f, skipWaiting && !(resyncOn && withSources))
						expectApplied(t, f, m, j, nil)
						if sent := f.fe.commitSources[0]; withSources != (len(sent) == 2) {
							t.Fatalf("the commit carried the ccr sources %v, with sources: %t", sent, withSources)
						}
					})
				}
			}
		}
	}
}

// Nothing is planned for a lost response when no final result is needed: the resync is off, or the txn has no CCR
// source (the rollback then finds the txn committed as before).
func TestCcrLostCommitResponseWithoutFinalResultPlansNothing(t *testing.T) {
	cases := []struct {
		name        string
		resyncOn    bool
		withSources bool
	}{
		{"resync off", false, true},
		{"no ccr sources", true, false},
	}
	for _, m := range commitModes {
		for _, c := range cases {
			t.Run(m.name+"/"+c.name, func(t *testing.T) {
				withPipelineCommit(t, m.pipeline)
				withFlag(t, resyncNotContinuousPartitions, c.resyncOn)
				f := newResyncFixture(t)
				f.fe.commitErr = xerror.Errorf(xerror.Normal, "fake: the commit rpc timed out")
				f.fe.rollbackStatus = map[int64]*tstatus.TStatus{resyncTxnId: txnCommittedStatus(resyncTxnId)}
				stopErr := f.stopPipelineAtBinlogs()
				j := f.stageCommit(m, c.withSources, true)
				if err := f.tick(j); err == nil {
					t.Fatalf("the tick must fail")
				}

				// The pipeline recovers the progress in this tick, and fetches the binlogs in the next.
				if err := f.tick(j); err != nil && !(m.pipeline && errors.Is(err, stopErr)) {
					t.Fatalf("tick: %v", err)
				}
				expectCommitOnlyCommit(t, f, true)
				stored, hasKey := f.stored()
				expectResync(t, "stored", stored.CcrResync, nil)
				expectResync(t, "memory", j.progress.CcrResync, nil)
				if hasKey {
					t.Fatalf("the stored progress has ccr_resync")
				}
				for _, progress := range f.db.history() {
					if strings.Contains(progress, `"ccr_resync"`) {
						t.Fatalf("a progress with ccr_resync was persisted: %s", progress)
					}
				}
				if !m.pipeline {
					expectApplied(t, f, m, j, nil)
				}
			})
		}
	}
}

// The resync persisted with the first write of the commit (the classic db sync persists twice) survives the rollback
// that finds the txn committed after a restart: it is not planned again, nor replaced.
func TestCcrRollbackFindsCommittedKeepsPersistedResync(t *testing.T) {
	withPipelineCommit(t, false)
	withFlag(t, resyncNotContinuousPartitions, true)
	f := newResyncFixture(t)
	f.fe.rollbackStatus = map[int64]*tstatus.TStatus{resyncTxnId: txnCommittedStatus(resyncTxnId)}
	sources, tableRecords := resyncUpsertSources()
	j := f.newJob(DBSync, "", "", nil)
	j.progress.StartHandle(resyncUpsertSeq)
	j.progress.CcrResync = partialResync(3001)
	j.progress.NextSubCheckpoint(RollbackTransaction, classicUpsertData(sources, tableRecords))
	j = f.restart(j)
	j.cancel() // The start of the resync waits for the committed txn, this stops the wait.

	if err := f.tick(j); err != nil {
		t.Fatalf("tick: %v", err)
	}

	stored, _ := f.stored()
	for what, p := range map[string]*JobProgress{"memory": j.progress, "stored": stored} {
		expectState(t, what, p, DBIncrementalSync, Done)
		expectResync(t, what, p.CcrResync, partialResync(3001))
		if p.CommitSeq != resyncUpsertSeq || p.PrevCommitSeq != resyncUpsertSeq || p.PrevTxnId != resyncTxnId {
			t.Fatalf("%s: commit seq %d/%d prev txn %d", what, p.PrevCommitSeq, p.CommitSeq, p.PrevTxnId)
		}
	}
}
