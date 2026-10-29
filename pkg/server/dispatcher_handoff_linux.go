// Copyright 2026 PingCAP, Inc.

//go:build linux

package server

import (
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"os"
	"syscall"
	"time"
)

const (
	dispatcherFDMarker        = 0xfd
	dispatcherMaxPrefixLength = 64*1024*1024 + 64*1024
)

func (cc *clientConn) adoptDispatcherFD() error {
	if cc.bufReadConn.Buffered() != 0 {
		return fmt.Errorf("dispatcher control socket has buffered protocol bytes")
	}
	control, ok := cc.bufReadConn.Conn.(*net.UnixConn)
	if !ok {
		return fmt.Errorf("dispatcher fd handoff requires a Unix connection")
	}
	if err := control.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		return err
	}
	publicConn, prefix, err := receiveDispatcherFD(control)
	if err != nil {
		return err
	}
	if err := control.SetReadDeadline(time.Time{}); err != nil {
		publicConn.Close()
		return err
	}
	tcpConn, ok := publicConn.(*net.TCPConn)
	if !ok {
		publicConn.Close()
		return fmt.Errorf("dispatcher fd handoff requires a TCP connection")
	}
	// A reset before net.FileConn can leave the imported socket without a peer address.
	if tcpConn.RemoteAddr() == nil {
		publicConn.Close()
		return fmt.Errorf("dispatcher fd handoff received a disconnected TCP connection")
	}
	if err := tcpConn.SetKeepAlive(cc.server.cfg.Performance.TCPKeepAlive); err != nil {
		publicConn.Close()
		return err
	}
	if err := tcpConn.SetNoDelay(cc.server.cfg.Performance.TCPNoDelay); err != nil {
		publicConn.Close()
		return err
	}

	cc.dispatcherControlConn = control
	cc.setConnWithPrefix(publicConn, prefix)
	cc.isUnixSocket = false
	cc.peerHost = ""
	cc.peerPort = ""
	cc.serverHost = ""
	_, _, err = cc.PeerHost("", true)
	return err
}

func receiveDispatcherFD(control *net.UnixConn) (net.Conn, []byte, error) {
	marker := make([]byte, 1)
	oob := make([]byte, syscall.CmsgSpace(4))
	n, oobn, _, _, err := control.ReadMsgUnix(marker, oob)
	if err != nil {
		return nil, nil, err
	}
	if n != 1 || marker[0] != dispatcherFDMarker {
		return nil, nil, fmt.Errorf("invalid dispatcher fd handoff marker")
	}
	messages, err := syscall.ParseSocketControlMessage(oob[:oobn])
	if err != nil {
		return nil, nil, err
	}
	var descriptors []int
	for i := range messages {
		fds, rightsErr := syscall.ParseUnixRights(&messages[i])
		if rightsErr == nil {
			descriptors = append(descriptors, fds...)
		}
	}
	if len(descriptors) != 1 {
		for _, fd := range descriptors {
			syscall.Close(fd)
		}
		return nil, nil, fmt.Errorf("dispatcher fd handoff received %d descriptors", len(descriptors))
	}

	file := os.NewFile(uintptr(descriptors[0]), "tidbx-dispatcher-client")
	publicConn, err := net.FileConn(file)
	file.Close()
	if err != nil {
		return nil, nil, err
	}

	var length [4]byte
	if _, err = io.ReadFull(control, length[:]); err != nil {
		publicConn.Close()
		return nil, nil, err
	}
	prefixLength := binary.LittleEndian.Uint32(length[:])
	if prefixLength > dispatcherMaxPrefixLength {
		publicConn.Close()
		return nil, nil, fmt.Errorf("dispatcher fd handoff prefix is too large: %d", prefixLength)
	}
	prefix := make([]byte, prefixLength)
	if _, err = io.ReadFull(control, prefix); err != nil {
		publicConn.Close()
		return nil, nil, err
	}
	return publicConn, prefix, nil
}
