// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package packetio

import (
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/server/internal/testutil"
	"github.com/pingcap/tidb/pkg/server/internal/util"
	"github.com/stretchr/testify/require"
)

func TestPacketIOTLSCommands(t *testing.T) {
	for _, compression := range []int{mysql.CompressionNone, mysql.CompressionZlib, mysql.CompressionZstd} {
		t.Run(fmt.Sprint(compression), func(t *testing.T) {
			clientTLS, serverTLS := testutil.NewTLSConnPair(t)
			conn := util.NewBufferedReadConn(serverTLS)
			t.Cleanup(func() { _ = conn.Close() })
			p := New(conn)
			peer := New(util.NewBufferedReadConn(clientTLS))
			if compression != mysql.CompressionNone {
				p.SetCompressionAlgorithm(compression)
				peer.SetCompressionAlgorithm(compression)
			}
			p.SetReadTimeout(time.Second)
			peer.SetReadTimeout(time.Second)
			response := []byte{mysql.OKHeader, 0, 0, 2, 0, 0, 0}
			for i := range 64 {
				query := fmt.Sprintf("select %d", i)
				require.NoError(t, peer.WritePacket(append([]byte{0, 0, 0, 0, mysql.ComQuery}, query...)))
				require.NoError(t, peer.Flush())
				require.Equal(t, 1, conn.IsAlive())
				command, err := p.ReadCommand()
				require.NoError(t, err)
				require.Equal(t, mysql.ComQuery, command.Type)
				require.Equal(t, query, string(command.Data))
				require.Equal(t, uint8(1), p.Sequence())
				require.NoError(t, p.WritePacket(append(make([]byte, 4), response...)))
				require.NoError(t, p.Flush())
				got, err := peer.ReadPacket()
				require.NoError(t, err)
				require.Equal(t, response, got)
				p.SetSequence(0)
				p.SetCompressedSequence(0)
				peer.SetSequence(0)
				peer.SetCompressedSequence(0)
			}
			require.Equal(t, 1, conn.IsAlive())
		})
	}
}

func TestPacketIOTLSCloseAfterReadDeadline(t *testing.T) {
	clientTLS, serverTLS := testutil.NewTLSConnPair(t)
	conn := util.NewBufferedReadConn(serverTLS)
	t.Cleanup(func() { _ = conn.Close() })
	p := New(conn)
	peer := New(util.NewBufferedReadConn(clientTLS))
	const readTimeout = 20 * time.Millisecond
	p.SetReadTimeout(readTimeout)
	require.NoError(t, peer.WritePacket([]byte{0, 0, 0, 0, mysql.ComPing}))
	require.NoError(t, peer.Flush())
	command, err := p.ReadCommand()
	require.NoError(t, err)
	require.Equal(t, mysql.ComPing, command.Type)

	// Simulate statement execution lasting beyond the last packet deadline.
	time.Sleep(3 * readTimeout)
	peer.SetSequence(0)
	pending := "select 42"
	require.NoError(t, peer.WritePacket(append([]byte{0, 0, 0, 0, mysql.ComQuery}, pending...)))
	require.NoError(t, peer.Flush())
	// CloseWrite sends only TLS close_notify; the underlying TCP connection
	// stays open until test cleanup, so observing a TCP FIN cannot pass this test.
	require.NoError(t, clientTLS.CloseWrite())
	require.Eventually(t, func() bool { return conn.IsAlive() == 0 }, 2*time.Second, time.Millisecond)

	p.SetSequence(0)
	command, err = p.ReadCommand()
	require.NoError(t, err)
	require.Equal(t, mysql.ComQuery, command.Type)
	require.Equal(t, pending, string(command.Data))
	_, err = p.ReadCommand()
	require.ErrorIs(t, err, io.EOF)
}
