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

package task

import (
	"bytes"
	"context"
	"time"

	"github.com/pingcap/log"
	"github.com/tikv/client-go/v2/tikv"
	"go.uber.org/zap"
)

func newSplitRegionInvalidator(cache *tikv.RegionCache, codec tikv.Codec) func(context.Context, [][]byte) {
	if cache == nil {
		log.Warn("region cache unavailable for restore split points")
		return nil
	}
	return func(ctx context.Context, splitKeys [][]byte) {
		if len(splitKeys) == 0 {
			return
		}
		start := time.Now()
		keyspace := codec.GetKeyspace()
		var invalid, lookups, invalidationCalls int
		for _, encodedKey := range splitKeys {
			if ctx.Err() != nil {
				break
			}
			// Check the keyspace before decoding because the codec may log keys with unexpected prefixes.
			if len(encodedKey) == 0 || !bytes.HasPrefix(encodedKey, keyspace) {
				invalid++
				continue
			}
			key, err := codec.DecodeKey(encodedKey)
			if err != nil || len(key) == 0 {
				invalid++
				continue
			}
			lookups++
			loc := cache.TryLocateKey(key)
			if loc == nil || bytes.Equal(key, loc.StartKey) {
				continue
			}
			// A point strictly inside the cached region indicates that its boundaries may be stale.
			cache.InvalidateCachedRegion(loc.Region)
			invalidationCalls++
		}
		fields := []zap.Field{
			zap.Int("input", len(splitKeys)),
			zap.Int("invalid_keys", invalid),
			zap.Int("lookups", lookups),
			zap.Int("invalidation_calls", invalidationCalls),
			zap.Bool("canceled", ctx.Err() != nil),
			zap.Duration("elapsed", time.Since(start)),
		}
		if invalid > 0 {
			log.Warn("skipped invalid restore split keys while checking cached regions", fields...)
		} else {
			log.Info("checked cached regions at restore split points", fields...)
		}
	}
}
