// Copyright 2022 PingCAP, Inc.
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

package replayer

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/objstore/objectio"
	"github.com/pingcap/tidb/pkg/objstore/storeapi"
)

const (
	planReplayerDirName            = "replayer"
	planReplayerStatsSafePrefix    = "replayer-v2_"
	captureReplayerStatsSafePrefix = "capture_normal_replayer-v2_"
)

// IsCurrentPlanReplayerFile recognizes the filename prefixes used by the current bundle generator.
func IsCurrentPlanReplayerFile(name string) bool {
	return strings.HasPrefix(name, planReplayerStatsSafePrefix) ||
		strings.HasPrefix(name, captureReplayerStatsSafePrefix)
}

// PlanReplayerTaskKey indicates key of a plan replayer task
type PlanReplayerTaskKey struct {
	SQLDigest  string
	PlanDigest string
}

// GeneratePlanReplayerFile generates plan replayer file
func GeneratePlanReplayerFile(ctx context.Context, storage storeapi.Storage, isCapture, isContinuesCapture bool) (io.WriteCloser, string, error) {
	path := GetPlanReplayerDirName()
	fileName, err := generatePlanReplayerFileName(isCapture, isContinuesCapture)
	if err != nil {
		return nil, "", errors.AddStack(err)
	}
	writer, err := storage.Create(ctx, filepath.Join(path, fileName), nil)
	if err != nil {
		return nil, "", errors.AddStack(err)
	}
	zf := NewFileWriter(ctx, writer)
	return zf, fileName, nil
}

// NewFileWriter creates a new io.WriteCloser from objectio.Writer.
func NewFileWriter(ctx context.Context, writer objectio.Writer) io.WriteCloser {
	return &fileWriter{ctx: ctx, writer: writer}
}

type fileWriter struct {
	ctx    context.Context
	writer objectio.Writer
}

func (w *fileWriter) Write(p []byte) (int, error) {
	return w.writer.Write(w.ctx, p)
}

func (w *fileWriter) Close() error {
	return w.writer.Close(w.ctx)
}

// GeneratePlanReplayerFileName generates plan replayer capture task name
func GeneratePlanReplayerFileName(isCapture, isContinuesCapture bool) (string, error) {
	return generatePlanReplayerFileName(isCapture, isContinuesCapture)
}

func generatePlanReplayerFileName(isCapture, isContinuesCapture bool) (string, error) {
	// Generate key and create zip file
	time := time.Now().UnixNano()
	failpoint.Inject("InjectPlanReplayerFileNameTimeField", func(val failpoint.Value) {
		time = int64(val.(int))
	})
	b := make([]byte, 16)
	//nolint: gosec
	_, err := rand.Read(b)
	if err != nil {
		return "", err
	}
	key := base64.URLEncoding.EncodeToString(b)
	if isCapture || isContinuesCapture {
		return fmt.Sprintf("%s%v_%v.zip", captureReplayerStatsSafePrefix, key, time), nil
	}
	return fmt.Sprintf("%s%v_%v.zip", planReplayerStatsSafePrefix, key, time), nil
}

var (
	// PlanReplayerPath is plan replayer directory path
	PlanReplayerPath string
	// PlanReplayerPathOnce ensures PlanReplayerPath is initialized only once
	PlanReplayerPathOnce sync.Once
)

// GetPlanReplayerDirName returns plan replayer directory path.
// The path is a relative path for external storage.
func GetPlanReplayerDirName() string {
	return planReplayerDirName
}
