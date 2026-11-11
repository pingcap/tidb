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

package sdfapi

import (
	"time"

	"github.com/pingcap/tidb/pkg/util/logutil"
	"go.uber.org/zap"
)

// logCardCallStart records the beginning of a crypto card API call. Callers
// must never attach key material, passwords, or plaintext to these logs.
func logCardCallStart(api string, fields ...zap.Field) time.Time {
	fields = append(fields, zap.String("api", api))
	logutil.BgLogger().Debug("crypto card API call started", fields...)
	return time.Now()
}

// logCardCallEnd records the result of a crypto card API call. Successful calls
// are logged at info level to keep the hardware path observable, while failures
// are logged at warn level with the vendor return code and error.
func logCardCallEnd(api string, start time.Time, rv int, err error, fields ...zap.Field) {
	fields = append(fields, zap.String("api", api), zap.Duration("duration", time.Since(start)))
	if rv != 0 {
		fields = append(fields, zap.Int("rv", rv))
	}
	if err != nil {
		fields = append(fields, zap.Error(err))
		logutil.BgLogger().Warn("crypto card API call failed", fields...)
		return
	}
	logutil.BgLogger().Info("crypto card API call succeeded", fields...)
}
