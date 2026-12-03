// Copyright 2026 PingCAP, Inc.

package server

import (
	"os"
	"sync/atomic"
)

const (
	dispatcherTransportAttr = "tidbx_transport"
	dispatcherFDHandoffV1   = "fd_handoff_v1"
	dispatcherEngineAttr    = "tidbx_execution_engine"
	dispatcherEngineV1      = "v1"
	dispatcherReadinessAttr = "tidbx_readiness_probe"
	dispatcherReadinessV1   = "v1"
	// Rust checks this backend-only capability before marking an authenticated continuation.
	dispatcherContinuationCapability uint32 = 1 << 30
	dispatcherContinuationAttr              = "tidbx_session_continuation"
)

// SQLDispatcherSocketOnly disables the Go SQL TCP listener while preserving
// the configured address for service discovery. The fusion launcher sets it
// before starting TiDB; it must not change while the server is running.
var SQLDispatcherSocketOnly bool

var dispatcherFDHandoffEnabled atomic.Bool

// EnableSQLDispatcherFDHandoff enables command-phase TCP descriptor adoption
// for trusted SQL Dispatcher UDS connections.
func EnableSQLDispatcherFDHandoff() {
	dispatcherFDHandoffEnabled.Store(true)
}

func secureSQLDispatcherSocket(path string) error {
	if !dispatcherFDHandoffEnabled.Load() {
		return nil
	}
	return os.Chmod(path, 0o600)
}

func (cc *clientConn) wantsDispatcherFDHandoff() bool {
	return dispatcherFDHandoffEnabled.Load() &&
		cc.isUnixSocket &&
		cc.attrs[dispatcherTransportAttr] == dispatcherFDHandoffV1
}

// isSQLDispatcherSocket identifies the only transport that can carry a readiness probe.
// Ordinary clients on this socket still authenticate after their attributes are parsed.
func (cc *clientConn) isSQLDispatcherSocket() bool {
	return SQLDispatcherSocketOnly && dispatcherFDHandoffEnabled.Load() && cc.isUnixSocket
}

func (cc *clientConn) isDispatcherReadinessProbe() bool {
	return cc.attrs[dispatcherReadinessAttr] == dispatcherReadinessV1 && cc.isProtectedSQLDispatcherSocket()
}

func (cc *clientConn) isProtectedSQLDispatcherSocket() bool {
	if !cc.isSQLDispatcherSocket() {
		return false
	}
	if cc.server == nil || cc.server.cfg == nil || cc.server.cfg.Socket == "" {
		return false
	}
	info, err := os.Lstat(cc.server.cfg.Socket)
	if err != nil || info.Mode()&os.ModeSocket == 0 || info.Mode().Perm() != 0o600 {
		return false
	}
	return true
}

func (cc *clientConn) isDispatcherV1Session() bool {
	return dispatcherFDHandoffEnabled.Load() &&
		(cc.isUnixSocket || cc.dispatcherControlConn != nil) &&
		cc.attrs[dispatcherTransportAttr] == dispatcherFDHandoffV1 &&
		cc.attrs[dispatcherEngineAttr] == dispatcherEngineV1
}
