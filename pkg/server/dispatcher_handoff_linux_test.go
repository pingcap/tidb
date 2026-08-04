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

	util2 "github.com/pingcap/tidb/pkg/server/internal/util"
	"github.com/stretchr/testify/require"
)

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
