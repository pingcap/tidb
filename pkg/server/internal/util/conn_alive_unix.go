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

//go:build linux || darwin || freebsd

package util

import (
	"io"
	"os"
	"syscall"

	"golang.org/x/sys/unix"
)

const supportsNonBlockingFD = true

func probeConnAliveDetailed(sc syscall.Conn) socketProbeResult {
	raw, err := sc.SyscallConn()
	if err != nil {
		return probeUnknown
	}
	result := probeUnknown
	err = raw.Control(func(fd uintptr) {
		var buf [1]byte
		n, _, err := unix.Recvfrom(int(fd), buf[:], unix.MSG_PEEK|unix.MSG_DONTWAIT)
		switch {
		case err == unix.EAGAIN || err == unix.EWOULDBLOCK:
			result = probeAliveEmpty
		case err == unix.ECONNRESET || err == unix.EPIPE ||
			err == unix.ENOTCONN || err == unix.ETIMEDOUT:
			result = probeDead
		case err != nil:
			// Transient errors such as EINTR/ENOMEM/ENOBUFS do not prove the peer is gone.
			result = probeUnknown
		case n == 0:
			result = probeDead
		default:
			result = probeAliveData
		}
	})
	if err != nil {
		return probeUnknown
	}
	return result
}

// Go network sockets are nonblocking. Control avoids waiting in the netpoller.
// TLS retains partial records when the read error is temporary.
func nonBlockingReadFD(sc syscall.Conn, p []byte) (int, error) {
	raw, err := sc.SyscallConn()
	if err != nil {
		return 0, err
	}
	var n int
	var readErr error
	err = raw.Control(func(fd uintptr) {
		for {
			n, readErr = unix.Read(int(fd), p)
			if readErr != unix.EINTR {
				return
			}
		}
	})
	switch {
	case err != nil:
		return 0, err
	case readErr == unix.EAGAIN || readErr == unix.EWOULDBLOCK:
		return 0, os.ErrDeadlineExceeded
	case readErr != nil:
		return 0, readErr
	case n == 0 && len(p) > 0:
		return 0, io.EOF
	default:
		return n, nil
	}
}
