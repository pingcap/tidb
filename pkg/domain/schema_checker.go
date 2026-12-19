// Copyright 2018 PingCAP, Inc.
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

package domain

import (
	"time"

	"github.com/pingcap/tidb/pkg/metrics"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/client-go/v2/txnkv/transaction"
	atomicutil "go.uber.org/atomic"
)

// SchemaChecker is used for checking schema-validity.
type SchemaChecker struct {
<<<<<<< HEAD
	SchemaValidator
	schemaVer       int64
	relatedTableIDs []int64
	needCheckSchema bool
=======
	validatorapi.Validator
	schemaVer int64
	// relatedTableIDs holds all non-temporary written and MDL-skipped physical IDs,
	// used when MDL is off or toggled off before commit validation runs.
	relatedTableIDs []int64
	// skippedMDLTableIDs is the subset of physical IDs whose MDL lock was skipped and
	// therefore still require commit-time schema-delta validation while MDL is enabled.
	skippedMDLTableIDs     []int64
	hasSkippedMDLTableIDs  bool
	needCheckSchemaByDelta bool
>>>>>>> fd418040e3b (*: include internal sessions in MDL checks for user tables (#72149))
}

type intSchemaVer int64

func (i intSchemaVer) SchemaMetaVersion() int64 {
	return int64(i)
}

var (
	// SchemaOutOfDateRetryInterval is the backoff time before retrying.
	SchemaOutOfDateRetryInterval = atomicutil.NewDuration(500 * time.Millisecond)
	// SchemaOutOfDateRetryTimes is the max retry count when the schema is out of date.
	SchemaOutOfDateRetryTimes = atomicutil.NewInt32(10)
)

// NewSchemaChecker creates a new schema checker.
func NewSchemaChecker(do *Domain, schemaVer int64, relatedTableIDs []int64, needCheckSchema bool) *SchemaChecker {
	return &SchemaChecker{
		SchemaValidator: do.SchemaValidator,
		schemaVer:       schemaVer,
		relatedTableIDs: relatedTableIDs,
		needCheckSchema: needCheckSchema,
	}
}

// NewSchemaCheckerWithSkippedMDL creates a schema checker that validates only
// skippedMDLTableIDs while MDL is enabled, while retaining relatedTableIDs as the
// fallback set if MDL is disabled before the commit check runs.
func NewSchemaCheckerWithSkippedMDL(validator validatorapi.Validator, schemaVer int64, relatedTableIDs, skippedMDLTableIDs []int64) *SchemaChecker {
	hasSkipped := len(skippedMDLTableIDs) > 0
	return &SchemaChecker{
		Validator:              validator,
		schemaVer:              schemaVer,
		relatedTableIDs:        relatedTableIDs,
		skippedMDLTableIDs:     skippedMDLTableIDs,
		hasSkippedMDLTableIDs:  hasSkipped,
		needCheckSchemaByDelta: hasSkipped,
	}
}

// Check checks the validity of the schema version.
func (s *SchemaChecker) Check(txnTS uint64) (*transaction.RelatedSchemaChange, error) {
	return s.CheckBySchemaVer(txnTS, intSchemaVer(s.schemaVer))
}

// CheckBySchemaVer checks if the schema version valid or not at txnTS.
func (s *SchemaChecker) CheckBySchemaVer(txnTS uint64, startSchemaVer tikv.SchemaVer) (*transaction.RelatedSchemaChange, error) {
	schemaOutOfDateRetryInterval := SchemaOutOfDateRetryInterval.Load()
	schemaOutOfDateRetryTimes := int(SchemaOutOfDateRetryTimes.Load())
<<<<<<< HEAD
	for i := 0; i < schemaOutOfDateRetryTimes; i++ {
		relatedChange, checkResult := s.SchemaValidator.Check(txnTS, startSchemaVer.SchemaMetaVersion(), s.relatedTableIDs, s.needCheckSchema)
=======
	for range schemaOutOfDateRetryTimes {
		checkIDs := s.relatedTableIDs
		if s.hasSkippedMDLTableIDs && vardef.IsMDLEnabled() {
			checkIDs = s.skippedMDLTableIDs
		}
		relatedChange, checkResult := s.Validator.Check(txnTS, startSchemaVer.SchemaMetaVersion(), checkIDs, s.needCheckSchemaByDelta)
>>>>>>> fd418040e3b (*: include internal sessions in MDL checks for user tables (#72149))
		switch checkResult {
		case ResultSucc:
			return nil, nil
		case ResultFail:
			metrics.SchemaLeaseErrorCounter.WithLabelValues("changed").Inc()
			return relatedChange, ErrInfoSchemaChanged
		case ResultUnknown:
			time.Sleep(schemaOutOfDateRetryInterval)
		}
	}
	metrics.SchemaLeaseErrorCounter.WithLabelValues("outdated").Inc()
	return nil, ErrInfoSchemaExpired
}
