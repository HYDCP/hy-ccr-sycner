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
	"context"
	"encoding/json"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/selectdb/ccr_syncer/pkg/ccr/base"
	"github.com/selectdb/ccr_syncer/pkg/ccr/record"
	festruct "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/frontendservice"
	"github.com/stretchr/testify/require"
)

type stallingMysql struct {
	listener      net.Listener
	queryReceived chan string
	connClosed    chan struct{}

	mu    sync.Mutex
	conns []net.Conn
}

func newStallingMysql(t *testing.T) *stallingMysql {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	m := &stallingMysql{
		listener:      listener,
		queryReceived: make(chan string, 8),
		connClosed:    make(chan struct{}, 8),
	}
	t.Cleanup(func() {
		_ = listener.Close()
		m.mu.Lock()
		defer m.mu.Unlock()
		for _, conn := range m.conns {
			_ = conn.Close()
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

func (m *stallingMysql) hostPort() (string, string) {
	host, port, err := net.SplitHostPort(m.listener.Addr().String())
	if err != nil {
		panic(err)
	}
	return host, port
}

func (m *stallingMysql) serve(conn net.Conn) {
	defer func() {
		_ = conn.Close()
		select {
		case m.connClosed <- struct{}{}:
		default:
		}
	}()

	okPacket := []byte{0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00}
	handshake := []byte{10}
	handshake = append(handshake, "5.7.99-stall\x00"...)
	handshake = append(handshake, 1, 0, 0, 0)
	handshake = append(handshake, "abcdefgh"...)
	handshake = append(handshake, 0)
	handshake = append(handshake, 0x00, 0x82)
	handshake = append(handshake, 33, 0x02, 0x00)
	handshake = append(handshake, 0x08, 0x00)
	handshake = append(handshake, 21)
	handshake = append(handshake, make([]byte, 10)...)
	handshake = append(handshake, "ijklmnopqrst\x00"...)
	handshake = append(handshake, "mysql_native_password\x00"...)

	if writeMysqlPacket(conn, 0, handshake) != nil {
		return
	}
	if _, err := readMysqlPacket(conn); err != nil {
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
		if command[0] == 0x01 { // COM_QUIT
			return
		}
		if command[0] == 0x03 { // COM_QUERY
			select {
			case m.queryReceived <- string(command[1:]):
			default:
			}
			// Accept the query and intentionally never respond; wait until the client closes the connection.
			buf := make([]byte, 1)
			_, _ = conn.Read(buf)
			return
		}
		if writeMysqlPacket(conn, 1, okPacket) != nil {
			return
		}
	}
}

type recordingDDLSpecer struct {
	base.Specer
	mu      sync.Mutex
	renames []string
}

func (s *recordingDDLSpecer) RenameColumn(destTableName string, renameColumn *record.RenameColumn) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.renames = append(s.renames, destTableName+":"+renameColumn.ColName+"->"+renameColumn.NewColName)
	return nil
}

func (s *recordingDDLSpecer) recordedRenames() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.renames...)
}

func newRenameColumnBinlog(t *testing.T, seq int64, oldCol, newCol string) *festruct.TBinlog {
	t.Helper()
	raw, err := json.Marshal(map[string]any{
		"dbId":       int64(1),
		"tableId":    int64(100),
		"colName":    oldCol,
		"newColName": newCol,
	})
	require.NoError(t, err)
	binlogType := festruct.TBinlogType_RENAME_COLUMN
	data := string(raw)
	return &festruct.TBinlog{
		CommitSeq: &seq,
		Type:      &binlogType,
		Data:      &data,
	}
}

func TestJobSerialDDLWithVisiblePrevTxnNoExtraOneSecondDelay(t *testing.T) {
	mysql := newFakeMysql(t, func(int64, int) string { return "VISIBLE" })
	host, port := mysql.hostPort()

	ddlSpecer := &recordingDDLSpecer{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	j := &Job{
		Name:     "serial-ddl-visible-job",
		SyncType: TableSync,
		Dest: base.Spec{
			Frontend: base.Frontend{Host: host, Port: port, ThriftPort: "9020"},
			User:     "root",
			Database: "dest_db",
			Table:    "dest_tbl",
		},
		IDest: ddlSpecer,
		progress: &JobProgress{
			JobName:   "serial-ddl-visible-job",
			CommitSeq: 100,
			PrevTxnId: -1,
		},
		ctx:    ctx,
		cancel: cancel,
		stop:   make(chan struct{}),
		Extra:  JobExtra{InterruptCh: make(chan any, 1)},
	}

	steps := [][2]string{
		{"c1", "c1_v2"},
		{"c2", "c2_v2"},
		{"c3", "c3_v2"},
	}

	start := time.Now()
	for i, step := range steps {
		txnId := int64(9001 + i)
		j.progress.PrevTxnId = txnId
		err := j.handleNonBarrierBinlog(newRenameColumnBinlog(t, int64(101+i), step[0], step[1]))
		require.NoError(t, err)
		require.Equal(t, int64(-1), j.progress.PrevTxnId)
		require.Equal(t, 1, mysql.queries(txnId))
	}
	elapsed := time.Since(start)

	require.Less(t, elapsed, 800*time.Millisecond, "3 serial DDLs with already-VISIBLE prev txns must not incur 3x 1s delay")
	require.Equal(t, []string{
		"dest_tbl:c1->c1_v2",
		"dest_tbl:c2->c2_v2",
		"dest_tbl:c3->c3_v2",
	}, ddlSpecer.recordedRenames())
}

func TestJobWaitTxnStalledFECancelDeleteTimeoutPreserveProgress(t *testing.T) {
	cases := []struct {
		name        string
		metaTimeout time.Duration
		trigger     func(j *Job)
		wantErr     error
	}{
		{
			name:        "cancel",
			metaTimeout: 10 * time.Second,
			trigger:     func(j *Job) { j.cancel() },
			wantErr:     context.Canceled,
		},
		{
			name:        "delete",
			metaTimeout: 10 * time.Second,
			trigger:     func(j *Job) { j.Delete() },
			wantErr:     context.Canceled,
		},
		{
			name:        "timeout",
			metaTimeout: 100 * time.Millisecond,
			trigger:     nil,
			wantErr:     context.DeadlineExceeded,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			prevTimeout := base.MetaQueryTimeout
			base.MetaQueryTimeout = tc.metaTimeout
			t.Cleanup(func() { base.MetaQueryTimeout = prevTimeout })

			mysql := newStallingMysql(t)
			host, port := mysql.hostPort()

			ddlSpecer := &recordingDDLSpecer{}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			const initialCommitSeq int64 = 500
			const pendingTxnId int64 = 7777
			j := &Job{
				Name:     "stalled-fe-job-" + tc.name,
				SyncType: TableSync,
				Dest: base.Spec{
					Frontend: base.Frontend{Host: host, Port: port, ThriftPort: "9020"},
					User:     "root",
					Database: "dest_db",
					Table:    "dest_tbl",
				},
				IDest: ddlSpecer,
				progress: &JobProgress{
					JobName:       "stalled-fe-job-" + tc.name,
					CommitSeq:     initialCommitSeq,
					PrevCommitSeq: initialCommitSeq,
					PrevTxnId:     pendingTxnId,
				},
				ctx:    ctx,
				cancel: cancel,
				stop:   make(chan struct{}),
				Extra:  JobExtra{InterruptCh: make(chan any, 1)},
			}

			errCh := make(chan error, 1)
			start := time.Now()
			go func() {
				errCh <- j.handleNonBarrierBinlog(newRenameColumnBinlog(t, initialCommitSeq+1, "c_old", "c_new"))
			}()

			select {
			case q := <-mysql.queryReceived:
				require.Contains(t, q, "SHOW TRANSACTION FROM `dest_db` WHERE id = 7777")
			case <-time.After(time.Second):
				t.Fatal("timed out waiting for SHOW TRANSACTION query on stalled FE")
			}

			if tc.trigger != nil {
				tc.trigger(j)
			}

			select {
			case err := <-errCh:
				require.True(t, errors.Is(err, tc.wantErr), "got err=%v, want %v", err, tc.wantErr)
				require.Less(t, time.Since(start), time.Second)
			case <-time.After(2 * time.Second):
				t.Fatalf("handleNonBarrierBinlog blocked on stalled FE in case %s", tc.name)
			}

			select {
			case <-mysql.connClosed:
			case <-time.After(time.Second):
				t.Fatal("stalled MySQL connection was not closed/recycled after exit")
			}

			require.Equal(t, pendingTxnId, j.progress.PrevTxnId, "PrevTxnId must not be cleared on %s", tc.name)
			require.Equal(t, initialCommitSeq, j.progress.CommitSeq, "CommitSeq must not advance on %s", tc.name)
			require.Empty(t, ddlSpecer.recordedRenames(), "DDL must not execute when prev txn wait fails on %s", tc.name)
		})
	}
}

func TestJobGetValidRestoreJobStalledFECancelOnDelete(t *testing.T) {
	prevTimeout := base.MetaQueryTimeout
	base.MetaQueryTimeout = 10 * time.Second
	t.Cleanup(func() { base.MetaQueryTimeout = prevTimeout })

	mysql := newStallingMysql(t)
	host, port := mysql.hostPort()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	destSpec := base.Spec{
		Frontend: base.Frontend{Host: host, Port: port, ThriftPort: "9020"},
		User:     "root",
		Database: "dest_db",
	}
	j := &Job{
		Name:   "stalled-restore-query-job",
		Dest:   destSpec,
		IDest:  &destSpec,
		ctx:    ctx,
		cancel: cancel,
		stop:   make(chan struct{}),
		Extra:  JobExtra{InterruptCh: make(chan any, 1)},
	}

	errCh := make(chan error, 1)
	go func() {
		_, err := j.getValidRestoreJob("snap_prefix_")
		errCh <- err
	}()

	select {
	case q := <-mysql.queryReceived:
		require.Contains(t, q, "SHOW RESTORE FROM `dest_db` WHERE Label LIKE \"snap_prefix_%\"")
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for SHOW RESTORE query on stalled FE")
	}

	j.Delete()

	select {
	case err := <-errCh:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(2 * time.Second):
		t.Fatal("getValidRestoreJob did not exit after Job.Delete()")
	}

	select {
	case <-mysql.connClosed:
	case <-time.After(time.Second):
		t.Fatal("stalled restore query connection was not closed/recycled")
	}
}
