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
	stderrors "errors"

	crdberrors "github.com/cockroachdb/errors" // want `import of "github.com/cockroachdb/errors" is not allowed: use github.com/pingcap/errors instead`
	"github.com/pkg/errors"                    // want `import of "github.com/pkg/errors" is not allowed: use github.com/pingcap/errors instead`
)

func use() []error {
	return []error{stderrors.New("allowed"), crdberrors.New("x"), errors.New("x")}
}
