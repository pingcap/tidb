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

// Package importuri provides shared URI checks for LOAD DATA and IMPORT INTO.
package importuri

import (
	"net/url"

	"github.com/pingcap/tidb/pkg/objstore"
	"github.com/pingcap/tidb/pkg/parser/ast"
)

// UsesCredentialsFile checks the source and explicit cloud_storage_uri,
// excluding the administrator-configured default. A nil source denotes a client file.
func UsesCredentialsFile(source *url.URL, options []*ast.LoadDataOpt) bool {
	if source != nil && objstore.UsesCredentialsFile(source) {
		return true
	}
	// Options are literals. Leave malformed values to normal option validation.
	for _, opt := range options {
		if opt.Name != ast.CloudStorageURI {
			continue
		}
		if value, ok := opt.Value.(ast.ValueExpr); ok {
			u, err := objstore.ParseRawURL(value.GetString())
			if err == nil && objstore.UsesCredentialsFile(u) {
				return true
			}
		}
	}
	return false
}
