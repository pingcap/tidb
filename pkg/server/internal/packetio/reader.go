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

import "github.com/pingcap/tidb/pkg/parser/mysql"

// Command is a decoded command packet. Data excludes the command byte; it is
// owned by the consumer and remains valid across subsequent reads.
type Command struct {
	Data []byte
	Type byte
}

// ReadCommand splits a command packet into its type and payload.
func (p *PacketIO) ReadCommand() (Command, error) {
	data, err := p.ReadPacket()
	if err != nil {
		return Command{}, err
	}
	if len(data) == 0 {
		return Command{}, mysql.ErrMalformPacket
	}
	return Command{Type: data[0], Data: data[1:]}, nil
}
