// Copyright 2026 PingCAP, Inc.

package server

import (
	"net"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSecureSQLDispatcherSocket(t *testing.T) {
	path := filepath.Join(t.TempDir(), "dispatcher.sock")
	listener, err := net.Listen("unix", path)
	require.NoError(t, err)
	defer listener.Close()
	require.NoError(t, os.Chmod(path, 0o666))

	previous := dispatcherFDHandoffEnabled.Swap(true)
	t.Cleanup(func() { dispatcherFDHandoffEnabled.Store(previous) })
	require.NoError(t, secureSQLDispatcherSocket(path))

	info, err := os.Stat(path)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o600), info.Mode().Perm())
}
