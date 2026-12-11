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

package zap

import "fmt"

type Field struct{}

func Stringer(key string, val fmt.Stringer) Field { return Field{} }

func Stringers[T fmt.Stringer](key string, vals []T) Field { return Field{} }

func Binary(key string, val []byte) Field { return Field{} }

func ByteString(key string, val []byte) Field { return Field{} }

func ByteStrings(key string, vals [][]byte) Field { return Field{} }

func Any(key string, val any) Field { return Field{} }

func Reflect(key string, val any) Field { return Field{} }

func String(key, val string) Field { return Field{} }
