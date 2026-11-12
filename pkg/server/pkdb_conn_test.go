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

package server

import (
	"bytes"
	"testing"

	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/server/internal"
	"github.com/pingcap/tidb/pkg/server/internal/handshake"
	"github.com/pingcap/tidb/pkg/server/internal/testutil"
	serverutil "github.com/pingcap/tidb/pkg/server/internal/util"
	"github.com/pingcap/tidb/pkg/testkit"
)

func TestEmptyPasswordAuthSwitch(t *testing.T) {
	store := testkit.CreateMockStore(t)
	srv := CreateMockServer(t, store)
	defer srv.Close()

	for _, serverPlugin := range []string{mysql.AuthNativePassword, mysql.AuthCachingSha2Password} {
		t.Run(serverPlugin, func(t *testing.T) {
			conn := CreateMockConn(t, srv)
			defer conn.Close()
			cc := conn.(*mockConn).clientConn
			cc.user = "root"
			cc.peerHost = "localhost"
			cc.authPlugin = serverPlugin
			cc.salt = bytes.Repeat([]byte{'a'}, 20)
			// The empty-password client replies to AuthSwitchRequest with an empty packet.
			input := bytes.NewBuffer([]byte{0, 0, 0, 3})
			cc.pkt = internal.NewPacketIO(serverutil.NewBufferedReadConn(&testutil.BytesConn{Buffer: *input}))
			cc.pkt.SetSequence(2)
			output := conn.GetOutput()
			resp := handshake.Response41{
				Capability: mysql.ClientProtocol41 | mysql.ClientPluginAuth,
				AuthPlugin: mysql.AuthNativePassword,
			}
			if err := cc.handleAuthPlugin(t.Context(), &resp); err != nil {
				t.Fatalf("handleAuthPlugin() failed: %v", err)
			}

			if serverPlugin == mysql.AuthNativePassword {
				if output.Len() != 0 {
					t.Errorf("matching native authentication wrote %x, want no auth switch", output.Bytes())
				}
				return
			}

			packet := output.Bytes()
			if len(packet) < 5 {
				t.Fatalf("authentication response = %x, want AuthSwitchRequest", packet)
			}
			if packet[3] != 2 || packet[4] != mysql.AuthSwitchRequest {
				t.Fatalf("authentication response = %x, want AuthSwitchRequest with sequence 2", packet)
			}
			plugin, _ := serverutil.ParseNullTermString(packet[5:])
			if string(plugin) != mysql.AuthNativePassword {
				t.Errorf("authentication plugin = %q, want %q", plugin, mysql.AuthNativePassword)
			}
			if got := cc.pkt.Sequence(); got != 4 {
				t.Errorf("packet sequence after empty client response = %d, want 4", got)
			}
		})
	}
}
