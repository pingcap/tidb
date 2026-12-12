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

package t

import (
	"encoding/hex"
	"fmt"
	"strings"

	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/util/redact"
	"go.uber.org/zap"
)

type otherKey []byte

func (o otherKey) String() string { return string(o) }

type keyAlias = kv.Key
type keySliceAlias = []kv.Key

func bad(k kv.Key, ks []kv.Key, raw []byte, ka keyAlias, ksa keySliceAlias) {
	_ = zap.Stringer("lockKey", k)                              // want `avoid logging unredacted kv\.Key via zap\.Stringer`
	_ = zap.Stringer("lockKey", kv.Key(raw))                    // want `avoid logging unredacted kv\.Key via zap\.Stringer`
	_ = zap.Stringers("keys", ks)                               // want `avoid logging unredacted kv\.Key via zap\.Stringers`
	_ = zap.Binary("k", k)                                      // want `avoid logging unredacted kv\.Key via zap\.Binary`
	_ = zap.ByteString("k", k)                                  // want `avoid logging unredacted kv\.Key via zap\.ByteString`
	_ = zap.Any("k", k)                                         // want `avoid logging unredacted kv\.Key via zap\.Any`
	_ = zap.Any("ka", ka)                                       // want `avoid logging unredacted kv\.Key via zap\.Any`
	_ = zap.Reflect("k", ks)                                    // want `avoid logging unredacted kv\.Key via zap\.Reflect`
	_ = zap.Reflect("ksa", ksa)                                 // want `avoid logging unredacted kv\.Key via zap\.Reflect`
	_ = zap.String("k", k.String())                             // want `avoid logging unredacted kv\.Key via zap\.String`
	_ = zap.String("k", (k.String()))                           // want `avoid logging unredacted kv\.Key via zap\.String`
	_ = zap.String("k", string(k))                              // want `avoid logging unredacted kv\.Key via zap\.String`
	_ = zap.String("k", (string(k)))                            // want `avoid logging unredacted kv\.Key via zap\.String`
	_ = (zap.String)("k", string(k))                            // want `avoid logging unredacted kv\.Key via zap\.String`
	_ = zap.String("k", hex.EncodeToString(k))                  // want `avoid logging unredacted kv\.Key via zap\.String`
	_ = zap.String("k", strings.ToUpper(hex.EncodeToString(k))) // want `avoid logging unredacted kv\.Key via zap\.String`
	_ = zap.String("k", fmt.Sprintf("key=%s", k))               // want `avoid logging unredacted kv\.Key via zap\.String`
}

func good(k kv.Key, ok otherKey, raw []byte) {
	_ = zap.String("k", redact.Key(k))
	_ = zap.String("k", redact.String("ON", k.String()))
	_ = zap.Stringer("k", redact.Stringer("ON", k))
	_ = zap.Stringer("other", ok)
	_ = zap.Binary("raw", raw)
	//nolint:redactkey
	_ = zap.Stringer("intentional", k)
}
