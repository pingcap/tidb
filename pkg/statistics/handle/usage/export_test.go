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

package usage

import "time"

// GetDumpStatsMaxDurationForTest exposes dumpStatsMaxDuration for tests.
func GetDumpStatsMaxDurationForTest() time.Duration {
	return dumpStatsMaxDuration
}

// SetDumpStatsMaxDurationForTest updates dumpStatsMaxDuration for tests.
func SetDumpStatsMaxDurationForTest(d time.Duration) {
	dumpStatsMaxDuration = d
}

// LockTableDeltaForTest blocks the sweeps that have changes to merge, until unlock is called.
func (sl *SessionStatsList) LockTableDeltaForTest() (unlock func()) {
	sl.tableDelta.lock.Lock()
	return sl.tableDelta.lock.Unlock
}

// UpdateStatsMetaVerForSlowDumpForTest runs the version update that follows a slow stats delta dump.
func (s *Tracker) UpdateStatsMetaVerForSlowDumpForTest(tableIDs []int64) error {
	_, err := s.updateStatsMetaVerForSlowDump(tableIDs)
	return err
}
