// Copyright 2026 PingCAP, Inc.

//go:build linux

package server

import (
	"encoding/binary"
	"io"
	"net"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/config"
	util2 "github.com/pingcap/tidb/pkg/server/internal/util"
	"github.com/stretchr/testify/require"
)

func TestAdoptDispatcherFDPeerReset(t *testing.T) {
	for _, reset := range []bool{false, true} {
		name := "live"
		if reset {
			name = "reset"
		}
		t.Run(name, func(t *testing.T) {
			socketPath := filepath.Join(t.TempDir(), "handoff.sock")
			listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: socketPath, Net: "unix"})
			require.NoError(t, err)
			defer listener.Close()
			sender, err := net.DialUnix("unix", nil, listener.Addr().(*net.UnixAddr))
			require.NoError(t, err)
			defer sender.Close()
			control, err := listener.AcceptUnix()
			require.NoError(t, err)
			defer control.Close()
			require.NoError(t, sender.SetDeadline(time.Now().Add(5*time.Second)))

			tcpListener, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
			require.NoError(t, err)
			defer tcpListener.Close()
			client, err := net.DialTCP("tcp", nil, tcpListener.Addr().(*net.TCPAddr))
			require.NoError(t, err)
			defer client.Close()
			public, err := tcpListener.AcceptTCP()
			require.NoError(t, err)
			defer public.Close()
			file, err := public.File()
			require.NoError(t, err)
			defer file.Close()
			if reset {
				require.NoError(t, client.SetLinger(0))
				require.NoError(t, client.Close())
				require.NoError(t, public.SetReadDeadline(time.Now().Add(5*time.Second)))
				_, err = public.Read(make([]byte, 1))
				require.ErrorIs(t, err, syscall.ECONNRESET)
			}

			prefix := []byte("prefetched-command")
			message := make([]byte, 5, 5+len(prefix))
			message[0] = dispatcherFDMarker
			binary.LittleEndian.PutUint32(message[1:], uint32(len(prefix)))
			_, _, err = sender.WriteMsgUnix(append(message, prefix...), syscall.UnixRights(int(file.Fd())), nil)
			require.NoError(t, err)
			cc := &clientConn{server: &Server{cfg: config.NewConfig()}, isUnixSocket: true, peerHost: "localhost"}
			cc.setConn(control)
			defer func() { require.NoError(t, cc.bufReadConn.Close()) }()
			err = cc.adoptDispatcherFD()
			if reset {
				require.Error(t, err)
				require.Same(t, control, cc.bufReadConn.Conn)
				return
			}
			require.NoError(t, err)
			require.Equal(t, client.LocalAddr().String(), net.JoinHostPort(cc.peerHost, cc.peerPort))
			got := make([]byte, len(prefix))
			_, err = io.ReadFull(cc.bufReadConn, got)
			require.NoError(t, err)
			require.Equal(t, prefix, got)
		})
	}
}

func TestReceiveDispatcherFDPreservesPrefixAndLiveBytes(t *testing.T) {
	socketPath := filepath.Join(t.TempDir(), "handoff.sock")
	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: socketPath, Net: "unix"})
	require.NoError(t, err)
	defer listener.Close()

	sender, err := net.DialUnix("unix", nil, &net.UnixAddr{Name: socketPath, Net: "unix"})
	require.NoError(t, err)
	defer sender.Close()
	control, err := listener.AcceptUnix()
	require.NoError(t, err)
	defer control.Close()

	tcpListener, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	defer tcpListener.Close()
	client, err := net.DialTCP("tcp", nil, tcpListener.Addr().(*net.TCPAddr))
	require.NoError(t, err)
	defer client.Close()
	public, err := tcpListener.AcceptTCP()
	require.NoError(t, err)
	defer public.Close()
	file, err := public.File()
	require.NoError(t, err)
	defer file.Close()

	prefix := []byte("prefetched-command")
	sent := make(chan error, 1)
	go func() {
		_, _, err := sender.WriteMsgUnix(
			[]byte{dispatcherFDMarker},
			syscall.UnixRights(int(file.Fd())),
			nil,
		)
		if err == nil {
			var length [4]byte
			binary.LittleEndian.PutUint32(length[:], uint32(len(prefix)))
			_, err = sender.Write(append(length[:], prefix...))
		}
		sent <- err
	}()

	adopted, gotPrefix, err := receiveDispatcherFD(control)
	require.NoError(t, err)
	defer adopted.Close()
	require.NoError(t, <-sent)
	require.Equal(t, prefix, gotPrefix)

	buffered := util2.NewBufferedReadConnWithPrefix(adopted, gotPrefix)
	got := make([]byte, len(prefix))
	_, err = io.ReadFull(buffered, got)
	require.NoError(t, err)
	require.Equal(t, prefix, got)
	require.NoError(t, client.SetWriteBuffer(64*1024))
	_, err = client.Write([]byte("live"))
	require.NoError(t, err)
	got = make([]byte, 4)
	_, err = io.ReadFull(buffered, got)
	require.NoError(t, err)
	require.Equal(t, []byte("live"), got)
}
