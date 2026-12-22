// Copyright 2025 PingCAP, Inc.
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

package validatorapi

import (
	"time"

	"github.com/tikv/client-go/v2/txnkv/transaction"
)

// Result represents the result of info schema validation.
type Result int

const (
	// ResultSucc means schemaValidator's check is passing.
	ResultSucc Result = iota
	// ResultFail means schemaValidator's check is fail.
	ResultFail
	// ResultUnknown means schemaValidator doesn't know the check would be success or fail.
	ResultUnknown
)

// StopReason identifies a lifecycle owner that paused schema validation.
// Validation remains stopped until every active reason has restarted.
type StopReason uint8

const (
	// StopReasonSchemaSyncer is set when the schema-version etcd session stops.
	StopReasonSchemaSyncer StopReason = 1 << iota
	// StopReasonServerInfo is set when the server-info (/tidb/server/info) etcd session stops.
	StopReasonServerInfo
)

// MembershipChecker reports whether this server's MDL membership lease
// (/tidb/server/info) is currently confirmed live at now.
type MembershipChecker interface {
	IsLeaseValid(now time.Time) bool
}

// Validator is the interface for checking the validity of schema version.
type Validator interface {
	// Update the schema validator, add a new item, delete the expired deltaSchemaInfos.
	// The latest schemaVer is valid within leaseGrantTime plus lease duration.
	// Add the changed table IDs to the new schema information,
	// which is produced when the oldSchemaVer is updated to the newSchemaVer.
	Update(leaseGrantTime uint64, oldSchemaVer, newSchemaVer int64, change *transaction.RelatedSchemaChange)
	// Check is it valid for a transaction to use schemaVer and related tables, at timestamp txnTS.
	Check(txnTS uint64, schemaVer int64, relatedPhysicalTableIDs []int64, needCheckSchema bool) (*transaction.RelatedSchemaChange, Result)
	// Stop stops checking the valid of transaction for the default schema-syncer reason.
	Stop()
	// StopFor stops checking the validity of transactions for the given lifecycle reason.
	StopFor(reason StopReason)
	// Restart restarts the schema validator for the default schema-syncer reason.
	Restart(currSchemaVer int64)
	// RestartFor clears the given stop reason and monotonically advances the restart schema fence.
	RestartFor(reason StopReason, currSchemaVer int64)
	// Reset clears cached schema deltas after a full schema reload without resuming a stopped validator
	// or lowering the restart schema fence.
	Reset()
	// IsStarted indicates whether Validator is started.
	IsStarted() bool
	// IsLeaseExpired checks whether the current lease has expired
	IsLeaseExpired() bool
	// SetMembershipChecker attaches the MDL membership lease checker (/tidb/server/info).
	SetMembershipChecker(checker MembershipChecker)
}
