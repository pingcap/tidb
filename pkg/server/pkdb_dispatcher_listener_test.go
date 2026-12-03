// Copyright 2026 PingCAP, Inc.

package server

import (
	"errors"
	"net"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/config"
)

func TestSQLDispatcherPreservesPublicAddressWithSocketOnlyListener(t *testing.T) {
	public, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer public.Close()
	port := uint(public.Addr().(*net.TCPAddr).Port)
	previous := SQLDispatcherSocketOnly
	t.Cleanup(func() { SQLDispatcherSocketOnly = previous })

	for _, socketOnly := range []bool{false, true} {
		name := "standalone"
		if socketOnly {
			name = "dispatcher"
		}
		t.Run(name, func(t *testing.T) {
			SQLDispatcherSocketOnly = socketOnly
			cfg := config.NewConfig()
			cfg.Host = "127.0.0.1"
			cfg.AdvertiseAddress = "127.0.0.1"
			cfg.Port = port
			// t.TempDir includes the test name, which exceeds the UDS path limit in CI.
			dir, err := os.MkdirTemp("", "dispatcher-")
			if err != nil {
				t.Fatal(err)
			}
			defer os.RemoveAll(dir)
			cfg.Socket = filepath.Join(dir, "go.sock")
			s := &Server{cfg: cfg}
			err = s.initTiDBListener()
			if s.listener != nil {
				defer s.listener.Close()
			}
			if s.socket != nil {
				defer s.socket.Close()
			}
			if !socketOnly {
				if !errors.Is(err, syscall.EADDRINUSE) {
					t.Fatalf("standalone TCP bind error = %v, want address already in use", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("socket-only startup with occupied public TCP port: %v", err)
			}
			if s.listener != nil || s.socket == nil {
				t.Fatalf("listeners: TCP = %v, UDS = %v; want only UDS", s.listener, s.socket)
			}
			if cfg.Host != "127.0.0.1" || cfg.AdvertiseAddress != "127.0.0.1" || cfg.Port != port {
				t.Fatalf("configured public address changed: host=%q advertise=%q port=%d", cfg.Host, cfg.AdvertiseAddress, cfg.Port)
			}
			conn, err := net.DialTimeout("unix", cfg.Socket, time.Second)
			if err != nil {
				t.Fatalf("connect to Go SQL socket: %v", err)
			}
			conn.Close()
		})
	}
}
