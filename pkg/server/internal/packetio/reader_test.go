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
	"bytes"
	"fmt"
	"io"
	"net"
	"os"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	server_err "github.com/pingcap/tidb/pkg/server/err"
	"github.com/pingcap/tidb/pkg/server/internal/testutil"
	"github.com/pingcap/tidb/pkg/server/internal/util"
	"github.com/stretchr/testify/require"
)

func TestPacketIOReadLoopContinuations(t *testing.T) {
	for _, compression := range []int{mysql.CompressionNone, mysql.CompressionZlib, mysql.CompressionZstd} {
		t.Run(fmt.Sprint(compression), func(t *testing.T) {
			client, server := net.Pipe()
			defer client.Close()
			conn := util.NewBufferedReadConn(server)
			defer conn.Close()
			p := New(conn)
			peer := New(util.NewBufferedReadConn(client))
			if compression != mysql.CompressionNone {
				p.SetCompressionAlgorithm(compression)
				peer.SetCompressionAlgorithm(compression)
			}
			p.SetReadTimeout(3 * time.Second)
			peer.SetReadTimeout(3 * time.Second)
			p.StartReadLoop()
			// Continuation bytes can look like commands. Both chunks and the
			// empty terminator may share a compressed envelope.
			upload := []byte{mysql.ComQuit, mysql.ComQuery, 'x'}
			clientErr := make(chan error, 1)
			go func() {
				write := func(data []byte) error {
					if err := peer.WritePacket(append(make([]byte, 4), data...)); err != nil {
						return err
					}
					return peer.Flush()
				}
				err := write([]byte{mysql.ComQuery, 'q'})
				if err == nil {
					_, err = peer.ReadPacket() // local-infile request
				}
				if err == nil {
					err = peer.WritePacket(append(make([]byte, 4), upload...))
				}
				if err == nil {
					err = peer.WritePacket(make([]byte, 4))
				}
				if err == nil {
					err = peer.Flush()
				}
				if err == nil {
					peer.SetSequence(4)
					_, err = peer.ReadPacket() // upload result
				}
				if err == nil {
					peer.SetSequence(0)
					peer.SetCompressedSequence(0)
					err = write([]byte{mysql.ComPing})
				}
				clientErr <- err
			}()
			command, err := p.ReadCommand()
			require.NoError(t, err)
			require.Equal(t, Command{Type: mysql.ComQuery, Data: []byte{'q'}}, command)
			require.NoError(t, p.WritePacket([]byte{0, 0, 0, 0, mysql.LocalInFileHeader}))
			require.NoError(t, p.Flush())
			data, err := p.ReadPacket()
			require.NoError(t, err)
			require.Equal(t, upload, data)
			data, err = p.ReadPacket()
			require.NoError(t, err)
			require.Empty(t, data)
			require.NoError(t, p.WritePacket([]byte{0, 0, 0, 0, mysql.OKHeader}))
			require.NoError(t, p.Flush())
			p.SetSequence(0)
			p.SetCompressedSequence(0)
			command, err = p.ReadCommand()
			require.NoError(t, err)
			require.Equal(t, Command{Type: mysql.ComPing, Data: []byte{}}, command)
			require.NoError(t, <-clientErr)
		})
	}
}

type deadlineTrackingConn struct {
	net.Conn
	mu        sync.Mutex
	deadlines []time.Time
}

func (c *deadlineTrackingConn) SetReadDeadline(deadline time.Time) error {
	c.mu.Lock()
	c.deadlines = append(c.deadlines, deadline)
	c.mu.Unlock()
	return c.Conn.SetReadDeadline(deadline)
}

func (c *deadlineTrackingConn) deadlineUpdates() (int, time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.deadlines), c.deadlines[len(c.deadlines)-1]
}

// A transport such as TLS can return bytes and a timeout together. Coalesce
// direct reads so the pipe deadline can expire after a partial payload.
type partialTimeoutConn struct{ net.Conn }

func (c *partialTimeoutConn) Read(data []byte) (int, error) {
	if len(data) > util.DefaultReaderSize {
		return io.ReadFull(c.Conn, data)
	}
	return c.Conn.Read(data)
}

func TestPacketIOReadLoopDeadline(t *testing.T) {
	pingPacket := func(p *PacketIO, compression int) []byte {
		packet := []byte{1, 0, 0, 0, mysql.ComPing}
		if compression == mysql.CompressionNone {
			return packet
		}
		p.SetCompressionAlgorithm(compression)
		return append([]byte{5, 0, 0, 0, 0, 0, 0}, packet...)
	}

	t.Run("peer closes before idle prefetch", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			client, server := net.Pipe()
			defer client.Close()
			conn := util.NewBufferedReadConn(server)
			defer conn.Close()
			p := New(conn)
			p.SetReadTimeout(time.Second)
			p.StartReadLoop()
			packet := pingPacket(p, mysql.CompressionNone)
			go func() { _, _ = client.Write(packet) }()
			_, err := p.ReadCommand()
			require.NoError(t, err)
			require.NoError(t, client.Close())
			time.Sleep(idlePrefetchDelay)
			synctest.Wait()
			require.Equal(t, 0, conn.IsAlive())
		})
	})

	t.Run("earlier timer with partial envelope data", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			client, server := net.Pipe()
			defer client.Close()
			conn := util.NewBufferedReadConn(&partialTimeoutConn{server})
			defer conn.Close()
			p := New(conn)
			ping := pingPacket(p, mysql.CompressionZlib)
			p.SetReadTimeout(10 * time.Millisecond)
			p.StartReadLoop()
			go func() { _, _ = client.Write(ping) }()
			_, err := p.ReadCommand()
			require.NoError(t, err)
			time.Sleep(4 * time.Millisecond)

			// Read the envelope header separately so bufio reads the payload
			// directly. The old timer fires at 10ms, the new one at 14ms.
			p.SetSequence(0)
			p.SetCompressedSequence(0)
			packet := append([]byte{0, 0, 0, 0, mysql.ComQuery}, bytes.Repeat([]byte{'x'}, conn.Size())...)
			putUint24(packet, len(packet)-4)
			var header [7]byte
			putUint24(header[:], len(packet))
			go func() {
				_, _ = client.Write(header[:])
				_, _ = client.Write(packet[:5])
				select {
				case <-time.After(7 * time.Millisecond):
					_, _ = client.Write(packet[5:])
				case <-conn.Done():
				}
			}()
			command, err := p.ReadCommand()
			require.NoError(t, err)
			require.Equal(t, mysql.ComQuery, command.Type)
			require.Equal(t, packet[5:], command.Data)
		})
	})

	testIdleBetweenCommands := func(t *testing.T, compression int) {
		synctest.Test(t, func(t *testing.T) {
			client, server := net.Pipe()
			defer client.Close()
			transport := &deadlineTrackingConn{Conn: server}
			observed := &observedTLSReadConn{Conn: transport}
			conn := util.NewBufferedReadConn(observed)
			defer conn.Close()
			p := New(conn)
			packet := pingPacket(p, compression)
			p.SetReadTimeout(time.Second)
			p.StartReadLoop()
			synctest.Wait()
			require.True(t, observed.reading.Load(), "startup immediately watches for disconnects")

			var updates int
			for i := range 2 {
				p.SetSequence(0)
				p.SetCompressedSequence(0)
				go func() { _, _ = client.Write(packet) }()
				cmd, err := p.ReadCommand()
				require.NoError(t, err)
				require.Equal(t, mysql.ComPing, cmd.Type)
				synctest.Wait()
				count, deadline := transport.deadlineUpdates()
				if i == 0 {
					updates = count
					require.False(t, deadline.IsZero())
				} else {
					require.Equal(t, updates, count, "short commands share the transport timer")
				}
				// The second read must extend the first idle deadline.
				time.Sleep(idlePrefetchDelay / 2)
				synctest.Wait()
				require.False(t, observed.reading.Load(), "no idle socket read between short commands")
			}

			time.Sleep(idlePrefetchDelay / 2)
			synctest.Wait()
			require.True(t, observed.reading.Load(), "idle prefetch resumes while SQL runs")
			_, deadline := transport.deadlineUpdates()
			require.True(t, deadline.IsZero())
			require.NoError(t, client.Close())
			synctest.Wait()
			require.Equal(t, 0, conn.IsAlive())
		})
	}

	testFragmentedHeader := func(t *testing.T, compression int) {
		synctest.Test(t, func(t *testing.T) {
			client, server := net.Pipe()
			defer client.Close()
			conn := util.NewBufferedReadConn(server)
			defer conn.Close()
			p := New(conn)
			packet := pingPacket(p, compression)
			p.SetReadTimeout(10 * time.Millisecond)
			p.StartReadLoop()
			synctest.Wait()

			go func() { _, _ = client.Write(packet) }()
			_, err := p.ReadCommand()
			require.NoError(t, err)
			synctest.Wait()
			time.Sleep(4 * time.Millisecond)

			// The second header straddles the first timer (10ms) but
			// finishes before its own deadline (14ms).
			p.SetSequence(0)
			p.SetCompressedSequence(0)
			go func() {
				_, _ = client.Write(packet[:2])
				time.Sleep(7 * time.Millisecond)
				_, _ = client.Write(packet[2:])
			}()
			cmd, err := p.ReadCommand()
			require.NoError(t, err)
			require.Equal(t, mysql.ComPing, cmd.Type)

			if compression != mysql.CompressionNone {
				// The first envelope holds just the MySQL header. A buffered
				// byte from the second envelope is not yet a payload byte.
				// Both reads get 10ms even though the whole command takes 12ms.
				p.SetSequence(0)
				p.SetCompressedSequence(0)
				go func() {
					time.Sleep(6 * time.Millisecond)
					_, _ = client.Write([]byte{4, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 1})
					time.Sleep(6 * time.Millisecond)
					_, _ = client.Write([]byte{0, 0, 1, 0, 0, 0, mysql.ComPing})
				}()
				cmd, err = p.ReadCommand()
				require.NoError(t, err)
				require.Equal(t, mysql.ComPing, cmd.Type)
			}

			// A smaller wait_timeout must shorten the transport deadline.
			p.SetReadTimeout(time.Millisecond)
			start := time.Now()
			_, err = p.ReadCommand()
			require.ErrorIs(t, err, os.ErrDeadlineExceeded)
			require.Equal(t, time.Millisecond, time.Since(start))
		})
	}

	for _, compression := range []int{mysql.CompressionNone, mysql.CompressionZlib, mysql.CompressionZstd} {
		t.Run(fmt.Sprintf("idle read between commands/%d", compression), func(t *testing.T) {
			testIdleBetweenCommands(t, compression)
		})
		t.Run(fmt.Sprintf("earlier timer during a fragmented header/%d", compression), func(t *testing.T) {
			testFragmentedHeader(t, compression)
		})
	}

	client, server := net.Pipe()
	defer client.Close()
	conn := util.NewBufferedReadConn(server)
	defer conn.Close()
	p := New(conn)
	p.StartReadLoop()
	p.SetReadTimeout(20 * time.Millisecond)
	_, err := p.ReadPacket()
	require.ErrorIs(t, err, os.ErrDeadlineExceeded)
	require.Equal(t, 1, conn.IsAlive())
	p.SetReadTimeout(time.Hour)
	conn.AbortReads()
	_, err = p.ReadPacket()
	require.ErrorIs(t, err, os.ErrDeadlineExceeded)
}

func TestPacketIOReadLoopCommandValidation(t *testing.T) {
	for _, tt := range []struct {
		name    string
		wire    []byte
		wantErr error
	}{
		{name: "empty command", wire: []byte{0, 0, 0, 0}, wantErr: mysql.ErrMalformPacket},
		{name: "wrong sequence", wire: []byte{1, 0, 0, 1, mysql.ComPing}, wantErr: server_err.ErrInvalidSequence},
		{name: "packet limit", wire: []byte{5, 0, 0, 0}, wantErr: server_err.ErrNetPacketTooLarge},
		{name: "truncated payload", wire: []byte{2, 0, 0, 0, mysql.ComQuery}, wantErr: io.ErrUnexpectedEOF},
	} {
		t.Run(tt.name, func(t *testing.T) {
			conn := util.NewBufferedReadConn(&testutil.BytesConn{Buffer: *bytes.NewBuffer(tt.wire)})
			defer conn.Close()
			p := New(conn)
			p.StartReadLoop()
			// Update policy after startup; the reader must use this request's
			// limit rather than a snapshot taken at handshake time.
			p.SetMaxAllowedPacket(4)
			p.SetReadTimeout(time.Second)
			_, err := p.ReadCommand()
			require.True(t, errors.ErrorEqual(tt.wantErr, err), "%v", err)
		})
	}
}

func TestPacketIOReadLoopClose(t *testing.T) {
	for _, action := range []string{"close", "abort", "abort buffered"} {
		t.Run("inline "+action, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				client, server := net.Pipe()
				defer client.Close()
				conn := util.NewBufferedReadConn(server)
				defer conn.Close()
				p := New(conn)
				p.StartReadLoop()
				packet := []byte{1, 0, 0, 0, mysql.ComPing}
				if action == "abort buffered" {
					packet = append(packet, packet...)
				}
				go func() { _, _ = client.Write(packet) }()
				_, err := p.ReadCommand()
				require.NoError(t, err)
				if action == "abort buffered" {
					p.SetSequence(0)
					conn.AbortReads()
					_, err = p.ReadCommand()
					require.ErrorIs(t, err, os.ErrDeadlineExceeded)
					return
				}

				// Let the prefetcher park on its idle timer before blocking
				// in another read. A mutex wait is not durable in synctest.
				synctest.Wait()
				result := make(chan error, 1)
				go func() {
					_, err := p.ReadPacket()
					result <- err
				}()
				synctest.Wait()
				// A blocked inline read retains ownership beyond the idle delay.
				time.Sleep(idlePrefetchDelay)
				if action == "abort" {
					conn.AbortReads()
					require.ErrorIs(t, <-result, os.ErrDeadlineExceeded)
				} else {
					require.NoError(t, conn.Close())
					require.Error(t, <-result)
					require.Equal(t, 0, conn.IsAlive())
				}
			})
		})
	}

	client, server := net.Pipe()
	defer client.Close()
	conn := util.NewBufferedReadConn(server)
	p := New(conn)
	p.StartReadLoop()
	result := make(chan error, 1)
	go func() {
		_, err := p.ReadCommand()
		result <- err
	}()
	require.NoError(t, conn.Close())
	select {
	case err := <-result:
		// An in-flight net.Pipe read can return io.ErrClosedPipe before
		// decoder shutdown reports net.ErrClosed.
		if errors.Cause(err) != io.ErrClosedPipe {
			require.ErrorIs(t, err, net.ErrClosed)
		}
	case <-time.After(time.Second):
		t.Fatal("Close did not stop the command reader")
	}
}

type panicReadConn struct {
	net.Conn
	passThrough bool
}

func (c *panicReadConn) Read(data []byte) (int, error) {
	if c.passThrough {
		return c.Conn.Read(data)
	}
	panic("injected reader panic")
}

func TestPacketIOReadLoopPanic(t *testing.T) {
	t.Run("inline", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			client, server := net.Pipe()
			defer client.Close()
			transport := &panicReadConn{Conn: server, passThrough: true}
			conn := util.NewBufferedReadConn(transport)
			defer conn.Close()
			p := New(conn)
			p.StartReadLoop()
			go func() { _, _ = client.Write([]byte{1, 0, 0, 0, mysql.ComPing}) }()
			_, err := p.ReadCommand()
			require.NoError(t, err)

			transport.passThrough = false
			_, err = p.ReadPacket()
			require.ErrorIs(t, err, net.ErrClosed)
			synctest.Wait()
			require.Equal(t, 0, conn.IsAlive())
			_, err = p.ReadCommand()
			require.ErrorIs(t, err, net.ErrClosed)
		})
	})

	for _, source := range []string{"transport", "decoder"} {
		for _, readKind := range []string{"command", "continuation"} {
			t.Run(source+"/"+readKind, func(t *testing.T) {
				client, server := net.Pipe()
				defer client.Close()
				panicking := &panicReadConn{Conn: server}
				var transport net.Conn = panicking
				if source == "decoder" {
					transport = server
				}
				conn := util.NewBufferedReadConn(transport)
				defer conn.Close()
				p := New(conn)
				if source == "decoder" {
					p.SetCompressionAlgorithm(mysql.CompressionZlib)
					// Panic only when a request reaches the compressed decoder.
					p.compressedReader.r = panicking
				}
				p.StartReadLoop()
				result := make(chan error, 1)
				go func() {
					var err error
					if readKind == "command" {
						_, err = p.ReadCommand()
					} else {
						_, err = p.ReadPacket()
					}
					result <- err
				}()
				select {
				case err := <-result:
					require.ErrorIs(t, err, net.ErrClosed)
				case <-time.After(time.Second):
					t.Fatal("reader panic did not release the packet waiter")
				}
				require.Eventually(t, func() bool { return conn.IsAlive() == 0 }, time.Second, time.Millisecond)
				select {
				case <-conn.Done():
					t.Fatal("reader panic must leave connection cleanup to its owner")
				default:
				}
				closed := make(chan error, 1)
				go func() { closed <- conn.Close() }()
				select {
				case err := <-closed:
					require.NoError(t, err)
				case <-time.After(time.Second):
					t.Fatal("Close did not join the panicked reader")
				}
			})
		}
	}
}

func TestPacketIOReadLoopMultiPacket(t *testing.T) {
	for _, compression := range []int{mysql.CompressionNone, mysql.CompressionZlib, mysql.CompressionZstd} {
		t.Run(fmt.Sprint(compression), func(t *testing.T) {
			client, server := net.Pipe()
			defer client.Close()
			conn := util.NewBufferedReadConn(server)
			defer conn.Close()
			p := New(conn)
			peer := New(util.NewBufferedReadConn(client))
			if compression != mysql.CompressionNone {
				p.SetCompressionAlgorithm(compression)
				peer.SetCompressionAlgorithm(compression)
			}
			p.SetReadTimeout(5 * time.Second)
			p.SetMaxAllowedPacket(mysql.MaxPayloadLen + 1)
			p.StartReadLoop()
			payload := make([]byte, mysql.MaxPayloadLen+1)
			payload[0], payload[len(payload)-1] = mysql.ComQuery, 'x'
			written := make(chan error, 1)
			go func() {
				err := peer.WritePacket(append(make([]byte, 4), payload...))
				if err == nil {
					err = peer.Flush()
				}
				written <- err
			}()
			command, err := p.ReadCommand()
			require.NoError(t, err)
			require.Equal(t, mysql.ComQuery, command.Type)
			require.Equal(t, payload[1:], command.Data)
			require.Equal(t, uint8(2), p.Sequence())
			require.NoError(t, <-written)
		})
	}
}

// dataAndTimeoutConn models a TLS read that returns application data and a
// timeout from an incomplete following alert. Its first read waits for the
// requester's wake deadline, so the command request is queued before Peek ends.
type dataAndTimeoutConn struct {
	net.Conn
	started chan struct{}
	wake    chan struct{}
	wire    []byte
	once    sync.Once
	read    bool
}

func (c *dataAndTimeoutConn) Read(data []byte) (int, error) {
	if c.read {
		n := copy(data, c.wire)
		c.wire = c.wire[n:]
		return n, io.EOF
	}
	c.read = true
	close(c.started)
	<-c.wake
	n := copy(data, c.wire[:5])
	c.wire = c.wire[n:]
	return n, os.ErrDeadlineExceeded
}

func (c *dataAndTimeoutConn) SetReadDeadline(deadline time.Time) error {
	if !deadline.IsZero() && !deadline.After(time.Now()) {
		c.once.Do(func() { close(c.wake) })
	}
	return nil
}

func TestPacketIOReadLoopCachedWakeTimeout(t *testing.T) {
	for _, payload := range [][]byte{{mysql.ComPing}, {mysql.ComQuery, 'x'}} {
		t.Run(fmt.Sprint(len(payload)), func(t *testing.T) {
			client, server := net.Pipe()
			defer client.Close()
			underlying := &dataAndTimeoutConn{
				Conn: server, started: make(chan struct{}), wake: make(chan struct{}),
				wire: append([]byte{byte(len(payload)), 0, 0, 0}, payload...),
			}
			conn := util.NewBufferedReadConn(underlying)
			defer conn.Close()
			p := New(conn)
			p.StartReadLoop()
			<-underlying.started
			command, err := p.ReadCommand()
			require.NoError(t, err)
			require.Equal(t, payload[0], command.Type)
			require.Equal(t, payload[1:], command.Data)
			require.Eventually(t, func() bool { return conn.IsAlive() == 0 }, time.Second, time.Millisecond,
				"a cached wake timeout must not stop EOF detection while the command executes")
		})
	}
}
