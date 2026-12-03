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

package logintegrity

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	smsoft "github.com/pingcap/tidb/pkg/util/pkdb_smsoft"
	"github.com/stretchr/testify/require"
	"gopkg.in/natefinch/lumberjack.v2"
)

type memoryOutput struct {
	current bytes.Buffer
	rotated []string
	closed  bool
}

func (m *memoryOutput) Write(p []byte) (int, error) {
	return m.current.Write(p)
}

func (m *memoryOutput) Rotate() error {
	m.rotated = append(m.rotated, m.current.String())
	m.current.Reset()
	return nil
}

func (m *memoryOutput) Close() error {
	m.closed = true
	return nil
}

// testSignerKey is the fixed key used by every test. It is 16 bytes, the
// minimum length accepted by every software HMAC-SM3 backend.
const testSignerKey = "test-key-test-key"

func testSigner() Signer {
	return func(data []byte) ([]byte, uint32, error) {
		mac, err := smsoft.HMACSM3([]byte(testSignerKey), data)
		if err != nil {
			return nil, 0, err
		}
		return mac, 1, nil
	}
}

func TestWriterSealsAndVerifies(t *testing.T) {
	out := &memoryOutput{}
	manifest := filepath.Join(t.TempDir(), "log-integrity", "audit.manifest")
	now := time.Date(2026, 11, 10, 12, 0, 0, 0, time.UTC)
	w, err := NewWriter(Config{
		LogPath:      filepath.Join(t.TempDir(), "tidb-audit.log"),
		ManifestPath: manifest,
		Output:       out,
		Rotate:       out.Rotate,
		Signer:       testSigner(),
		MaxFileSize:  8,
		Now:          func() time.Time { return now },
	})
	require.NoError(t, err)

	_, err = w.Write([]byte("aaa"))
	require.NoError(t, err)
	require.NoError(t, w.Checkpoint(ReasonTimer))
	_, err = w.Write([]byte("bbb"))
	require.NoError(t, err)
	require.NoError(t, w.Rotate())
	_, err = w.Write([]byte("ccc"))
	require.NoError(t, err)
	require.NoError(t, w.Close())
	require.True(t, out.closed)

	records, err := ReadManifest(manifest)
	require.NoError(t, err)
	require.Len(t, records, 3)
	require.NoError(t, verifyChain(records))

	files := append([]string{}, out.rotated...)
	files = append(files, out.current.String())
	for _, rec := range records {
		require.True(t, recordMatchesAny(rec, files), "record %d did not verify", rec.Seq)
	}

	// Change a byte covered by a seal. The recorded digest no longer matches.
	files[0] = "aXa" + files[0][3:]
	for _, rec := range records {
		if rec.Seq == 1 || rec.Seq == 2 {
			require.False(t, recordMatchesAny(rec, files), "tampered record %d verified", rec.Seq)
		}
	}

	records[1].MAC = records[0].MAC
	require.Error(t, verifyRecord(records[1], []byte(out.rotated[0]), testSigner()))
}

// TestVerifyAllowsUnsealedTail covers a crash after log bytes were written but
// before the next periodic checkpoint: the log file is longer than the newest
// seal. Possible when the process is killed between two checkpoint intervals
// (or after the last write and before Close). The sealed prefix must still
// verify; only the tail is unauthenticated.
//
// The mirror case, a crash while appending to the manifest, leaves a partial
// trailing record in the manifest instead of extra bytes in the log file. It is
// covered by TestReadManifestIgnoresTruncatedTail, placed next to this test.
func TestVerifyAllowsUnsealedTail(t *testing.T) {
	out := &memoryOutput{}
	manifest := filepath.Join(t.TempDir(), "manifest")
	w, err := NewWriter(Config{
		LogPath:      filepath.Join(t.TempDir(), "tidb-audit.log"),
		ManifestPath: manifest,
		Output:       out,
		Rotate:       out.Rotate,
		Signer:       testSigner(),
	})
	require.NoError(t, err)

	_, err = w.Write([]byte("sealed"))
	require.NoError(t, err)
	require.NoError(t, w.Checkpoint(ReasonTimer))
	_, err = w.Write([]byte("tail"))
	require.NoError(t, err)

	records, err := ReadManifest(manifest)
	require.NoError(t, err)
	require.Len(t, records, 1)

	// Bytes written after the checkpoint are not covered, but the sealed
	// prefix still verifies. This is what a crash before the next checkpoint
	// leaves behind.
	require.NoError(t, verifyRecord(records[0], []byte("sealedtail"), testSigner()))
	require.NoError(t, w.Close())
}

// TestReadManifestIgnoresTruncatedTail covers a crash while a seal was being
// appended to the manifest: the last line is a partial JSON record. Possible
// when the process dies between the append and the fsync. ReadManifest ignores
// the incomplete tail and keeps every complete record before it.
func TestReadManifestIgnoresTruncatedTail(t *testing.T) {
	manifest := filepath.Join(t.TempDir(), "manifest")
	out := &memoryOutput{}
	w, err := NewWriter(Config{
		LogPath:      filepath.Join(t.TempDir(), "tidb-audit.log"),
		ManifestPath: manifest,
		Output:       out,
		Rotate:       out.Rotate,
		Signer:       testSigner(),
		MaxFileSize:  1024,
	})
	require.NoError(t, err)
	_, err = w.Write([]byte("one"))
	require.NoError(t, err)
	require.NoError(t, w.Checkpoint(ReasonTimer))

	f, err := os.OpenFile(manifest, os.O_WRONLY|os.O_APPEND, 0)
	require.NoError(t, err)
	_, err = f.WriteString(`{"v":1,"reason":"checkpoint"`)
	require.NoError(t, err)
	require.NoError(t, f.Close())

	records, err := ReadManifest(manifest)
	require.NoError(t, err)
	require.Len(t, records, 1)
}

func TestManifestRecordFormat(t *testing.T) {
	out := &memoryOutput{}
	manifest := filepath.Join(t.TempDir(), "manifest")
	now := time.Date(2026, 11, 11, 8, 0, 0, 0, time.UTC)
	w, err := NewWriter(Config{
		LogPath:      filepath.Join(t.TempDir(), "tidb-audit.log"),
		ManifestPath: manifest,
		Output:       out,
		Rotate:       out.Rotate,
		Signer:       testSigner(),
		Now:          func() time.Time { return now },
	})
	require.NoError(t, err)
	_, err = w.Write([]byte("hello"))
	require.NoError(t, err)
	require.NoError(t, w.Close())

	data, err := os.ReadFile(manifest)
	require.NoError(t, err)
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	require.Len(t, lines, 1)

	var rec map[string]any
	require.NoError(t, json.Unmarshal([]byte(lines[0]), &rec))
	keys := []string{
		"v", "reason", "file", "file_id", "size", "digest", "seq",
		"prev_mac", "sealed_at", "key_version", "mac",
	}
	for _, key := range keys {
		require.Contains(t, rec, key)
	}
	require.Len(t, rec, len(keys))
	sum := smsoft.Sum([]byte("hello"))
	require.Equal(t, float64(FormatVersion), rec["v"])
	require.Equal(t, "close", rec["reason"])
	require.Len(t, rec["file_id"], 32)
	require.Equal(t, float64(5), rec["size"])
	require.Equal(t, hex.EncodeToString(sum[:]), rec["digest"])
	require.Equal(t, float64(1), rec["seq"])
	require.Equal(t, "", rec["prev_mac"])
	require.Equal(t, now.Format(time.RFC3339Nano), rec["sealed_at"])
	require.Equal(t, float64(1), rec["key_version"])
	require.Len(t, rec["mac"], 64)
	t.Logf("seal record: %s", lines[0])
}

func TestWriterRotatesOnSize(t *testing.T) {
	out := &memoryOutput{}
	manifest := filepath.Join(t.TempDir(), "manifest")
	w, err := NewWriter(Config{
		LogPath:      filepath.Join(t.TempDir(), "tidb-audit.log"),
		ManifestPath: manifest,
		Output:       out,
		Rotate:       out.Rotate,
		Signer:       testSigner(),
		MaxFileSize:  5,
	})
	require.NoError(t, err)

	_, err = w.Write([]byte("aaa"))
	require.NoError(t, err)
	_, err = w.Write([]byte("bbb"))
	require.NoError(t, err)
	require.Len(t, out.rotated, 1)
	require.Equal(t, "aaa", out.rotated[0])
	require.Equal(t, "bbb", out.current.String())

	require.NoError(t, w.Close())
	records, err := ReadManifest(manifest)
	require.NoError(t, err)
	require.Len(t, records, 2)
	require.NoError(t, verifyChain(records))
	require.True(t, recordMatchesAny(records[0], []string{out.rotated[0]}))
	require.True(t, recordMatchesAny(records[1], []string{out.current.String()}))
}

func TestWriterContinuesManifestChain(t *testing.T) {
	manifest := filepath.Join(t.TempDir(), "manifest")
	newWriter := func() (*Writer, *memoryOutput) {
		out := &memoryOutput{}
		w, err := NewWriter(Config{
			LogPath:      filepath.Join(t.TempDir(), "tidb-audit.log"),
			ManifestPath: manifest,
			Output:       out,
			Rotate:       out.Rotate,
			Signer:       testSigner(),
			MaxFileSize:  1024,
		})
		require.NoError(t, err)
		return w, out
	}

	w1, _ := newWriter()
	_, err := w1.Write([]byte("first"))
	require.NoError(t, err)
	require.NoError(t, w1.Close())

	w2, _ := newWriter()
	_, err = w2.Write([]byte("second"))
	require.NoError(t, err)
	require.NoError(t, w2.Close())

	records, err := ReadManifest(manifest)
	require.NoError(t, err)
	require.Len(t, records, 2)
	require.NoError(t, verifyChain(records))
}

// TestWriterTruncatesPartialManifestRecord covers recovery from the crash in
// TestReadManifestIgnoresTruncatedTail. Reading tolerates the partial trailing
// line, but writing must not append after it: a new Writer truncates the
// manifest back to the last complete record, then appends the new seal on a
// clean line. The test checks that the old records survive, the chain is still
// valid and the new record continues it (3 records total).
func TestWriterTruncatesPartialManifestRecord(t *testing.T) {
	manifest := filepath.Join(t.TempDir(), "manifest")
	out := &memoryOutput{}
	w, err := NewWriter(Config{
		LogPath:      filepath.Join(t.TempDir(), "tidb-audit.log"),
		ManifestPath: manifest,
		Output:       out,
		Rotate:       out.Rotate,
		Signer:       testSigner(),
		MaxFileSize:  1024,
	})
	require.NoError(t, err)
	_, err = w.Write([]byte("one"))
	require.NoError(t, err)
	require.NoError(t, w.Checkpoint(ReasonTimer))
	require.NoError(t, w.Close())

	f, err := os.OpenFile(manifest, os.O_WRONLY|os.O_APPEND, 0)
	require.NoError(t, err)
	_, err = f.WriteString(`{"v":1,"reason":"checkpoint"`)
	require.NoError(t, err)
	require.NoError(t, f.Close())

	out2 := &memoryOutput{}
	w2, err := NewWriter(Config{
		LogPath:      filepath.Join(t.TempDir(), "tidb-audit.log"),
		ManifestPath: manifest,
		Output:       out2,
		Rotate:       out2.Rotate,
		Signer:       testSigner(),
		MaxFileSize:  1024,
	})
	require.NoError(t, err)
	_, err = w2.Write([]byte("two"))
	require.NoError(t, err)
	require.NoError(t, w2.Close())

	records, err := ReadManifest(manifest)
	require.NoError(t, err)
	require.Len(t, records, 3)
	require.NoError(t, verifyChain(records))
}

// TestVerifyFile covers the rules that bind a file to the seals of the
// manifest: the file a final seal names must match it exactly, the active file
// must start with what its last checkpoint covers, and a file that continues
// that checkpoint is covered while its rotation is under way. Anything else is
// not covered, and a change to a sealed file is an error.
func TestVerifyFile(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "tidb-audit.log")
	manifest := filepath.Join(dir, "log-integrity", "tidb-audit.log.manifest")
	out := &lumberjack.Logger{Filename: logPath, MaxSize: 1024}
	w, err := NewWriter(Config{
		LogPath:      logPath,
		ManifestPath: manifest,
		Output:       out,
		Rotate:       out.Rotate,
		Signer:       testSigner(),
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = out.Close() })
	rotatedContent := []byte("rotated\nrecord")
	_, err = w.Write(rotatedContent)
	require.NoError(t, err)
	require.NoError(t, w.Rotate())
	_, err = w.Write([]byte("active"))
	require.NoError(t, err)
	// No Close: like a server that runs on, the active file ends after its
	// last checkpoint.
	require.NoError(t, w.Checkpoint(ReasonTimer))

	records, err := ReadManifest(manifest)
	require.NoError(t, err)
	require.NoError(t, VerifyManifest(records, testSigner()))
	require.Len(t, records, 2)
	rotated := filepath.Join(dir, records[0].File)
	require.Equal(t, ReasonRotate, records[0].Reason)
	other := filepath.Join(dir, "tidb-audit-2000-01-01T00-00-00.000.log")

	const (
		errMismatch = "digest mismatch"
		errAppended = "content was appended after the file was sealed"
		errRemoved  = "bytes were removed after the seal was written"
	)
	for _, tt := range []struct {
		name     string
		path     string
		data     []byte
		verified bool
		err      string
	}{
		{"the rotated file as sealed", rotated, rotatedContent, true, ""},
		{"a byte changed in the rotated file", rotated,
			[]byte("Rotated\nrecord"), false, errMismatch},
		{"a record appended to the rotated file", rotated,
			append(append([]byte{}, rotatedContent...), '\n'), false, errAppended},
		{"the rotated file cut short", rotated, rotatedContent[:8], false, errRemoved},
		{"the active file at its checkpoint", logPath, []byte("active"), true, ""},
		{"the active file past its checkpoint", logPath,
			[]byte("active and more"), true, ""},
		{"a byte changed in the active file", logPath, []byte("Xctive"), false, errMismatch},
		{"the active file cut short", logPath, []byte("act"), false, errRemoved},
		{"the file a rotation just moved aside", other,
			[]byte("active and more"), true, ""},
		{"a copy of the rotated file under another name", other, rotatedContent, false, ""},
		{"a file that continues no seal", other, []byte("forged"), false, ""},
		{"another file shorter than the last seal", other, []byte("act"), false, ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if tt.path == other {
				require.NoError(t, os.WriteFile(tt.path, tt.data, 0o600))
				defer os.Remove(tt.path)
			} else {
				original, err := os.ReadFile(tt.path)
				require.NoError(t, err)
				require.NoError(t, os.WriteFile(tt.path, tt.data, 0o600))
				defer func() { require.NoError(t, os.WriteFile(tt.path, original, 0o600)) }()
			}
			verified, err := VerifyFile(tt.path, records)
			if tt.err == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tt.err)
			}
			require.Equal(t, tt.verified, verified)
		})
	}

	// The chain is checked before any file.
	broken := append([]Record{}, records...)
	broken[1].PrevMAC = "broken"
	_, err = VerifyFile(rotated, broken)
	require.ErrorContains(t, err, "prev_mac")

	// VerifyFile trusts the MACs; VerifyManifest is what checks them, and
	// names the record and the reason.
	tampered := append([]Record{}, records...)
	tampered[1].MAC = tampered[0].MAC
	require.ErrorContains(t, VerifyManifest(tampered, testSigner()), "record 2: mac mismatch")
}

func TestVerifyChainRejectsReorder(t *testing.T) {
	records := []Record{
		{Payload: Payload{Seq: 1}, MAC: "mac-1"},
		{Payload: Payload{Seq: 2, PrevMAC: "mac-1"}, MAC: "mac-2"},
	}
	require.NoError(t, verifyChain(records))
	records[0], records[1] = records[1], records[0]
	require.Error(t, verifyChain(records))
}

// verifyRecord checks that data covers the sealed prefix and that the record
// MAC is valid. data may contain bytes written after the seal, for example
// audit lines appended after the last checkpoint before a crash. Those trailing
// bytes are not authenticated by this record, but their presence does not
// invalidate the sealed prefix.
func verifyRecord(rec Record, data []byte, signer Signer) error {
	if rec.Size < 0 || int64(len(data)) < rec.Size {
		return fmt.Errorf("logintegrity: log has %d bytes, seal covers %d", len(data), rec.Size)
	}
	sum := smsoft.Sum(data[:rec.Size])
	if hex.EncodeToString(sum) != rec.Digest {
		return errors.New("logintegrity: digest mismatch")
	}
	return rec.verifyMAC(signer)
}

func recordMatchesAny(rec Record, files []string) bool {
	for _, file := range files {
		if int64(len(file)) < rec.Size {
			continue
		}
		if err := verifyRecord(rec, []byte(file), testSigner()); err == nil {
			return true
		}
	}
	return false
}

// TestManifestCompaction: compaction follows file names. Four rotations leave
// four sealed files. The two oldest are then removed the way the retention
// policy removes them, and the compaction at the next rotation drops exactly
// their seals. The number of files plays no part any more, so a file that
// disappears for another reason loses its seals at the next compaction too;
// until then a reader reports it as missing.
func TestManifestCompaction(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "tidb-audit.log")
	manifest := filepath.Join(dir, "log-integrity", "tidb-audit.log.manifest")
	out := &lumberjack.Logger{Filename: logPath, MaxSize: 1024}
	base := time.Date(2026, 11, 11, 8, 0, 0, 0, time.UTC)
	clock := base
	cfg := Config{
		LogPath:      logPath,
		ManifestPath: manifest,
		Output:       out,
		Rotate:       out.Rotate,
		Signer:       testSigner(),
		Now:          func() time.Time { return clock },
	}
	w, err := NewWriter(cfg)
	require.NoError(t, err)
	rotate := func() {
		_, err := w.Write([]byte("abcd"))
		require.NoError(t, err)
		require.NoError(t, w.Rotate())
		clock = clock.Add(30 * time.Minute)
		// lumberjack names backups to the millisecond.
		time.Sleep(2 * time.Millisecond)
	}
	for range 4 {
		rotate()
	}

	records, err := ReadManifest(manifest)
	require.NoError(t, err)
	require.NoError(t, VerifyManifest(records, testSigner()))
	sealed := FinalSeals(records)
	require.Len(t, sealed, 4, "every rotated file is named by its rotation seal")
	names := slices.Sorted(maps.Keys(sealed))
	for _, name := range names[:2] {
		require.NoError(t, os.Remove(filepath.Join(dir, name)))
	}

	rotate()
	records, err = ReadManifest(manifest)
	require.NoError(t, err)
	require.NoError(t, VerifyManifest(records, testSigner()))
	// The two removed files are gone from the manifest, the other three,
	// the one rotated last included, keep their seals.
	sealed = FinalSeals(records)
	require.Len(t, sealed, 3, "only the seals of the files that were removed are dropped")
	for _, name := range names[:2] {
		require.NotContains(t, sealed, name)
	}
	for _, name := range names[2:] {
		require.Contains(t, sealed, name)
	}
	for _, rec := range records {
		require.GreaterOrEqual(t, rec.Seq, uint64(3), "no seal of a retained file is dropped")
	}
	require.NoError(t, verifyChain(records))
	require.NoError(t, w.Close())
}

// TestCompactionKeepsCrashFile: a crash left a file with an unsealed tail.
//
//	t1: the process writes "sealed-prefix" to tidb-audit.log and a timer
//	    checkpoint seals those 13 bytes as seq 1. It then writes "-crash-tail"
//	    and dies before the next checkpoint and before Close.
//	t2: at restart the new writer rotates that file aside. Seq 1 matches a
//	    prefix of it, so the 8 tail bytes are sealed as found: seq 2 is an
//	    adoption seal that names the file.
//	t3: the new process writes "new-process-log", seals and rotates it, then
//	    closes. Compaction keeps both groups: both files exist.
//	t4: verifying the crash file uses the adoption seal by name and covers all
//	    21 bytes. UnsealedBytes tells the 8 bytes that no seal protected while
//	    they were written.
func TestCompactionKeepsCrashFile(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "tidb-audit.log")
	manifest := filepath.Join(dir, "log-integrity", "tidb-audit.log.manifest")
	base := time.Date(2026, 11, 11, 8, 0, 0, 0, time.UTC)

	sealed := []byte("sealed-prefix")
	tail := []byte("-crash-tail")
	out := &lumberjack.Logger{Filename: logPath, MaxSize: 1024}
	w, err := NewWriter(Config{
		LogPath:      logPath,
		ManifestPath: manifest,
		Output:       out,
		Signer:       testSigner(),
		Now:          func() time.Time { return base },
	})
	require.NoError(t, err)
	_, err = w.Write(sealed)
	require.NoError(t, err)
	require.NoError(t, w.Checkpoint(ReasonTimer))
	// Simulate the process exiting without a final seal: no Close call, and
	// the tail written after the last checkpoint stays in the file.
	require.NoError(t, out.Close())
	f, err := os.OpenFile(logPath, os.O_WRONLY|os.O_APPEND, 0o600)
	require.NoError(t, err)
	_, err = f.Write(tail)
	require.NoError(t, err)
	require.NoError(t, f.Close())

	var adopted []int64
	out2 := &lumberjack.Logger{Filename: logPath, MaxSize: 1024}
	w, err = NewWriter(Config{
		LogPath:      logPath,
		ManifestPath: manifest,
		Output:       out2,
		Rotate:       out2.Rotate,
		Signer:       testSigner(),
		Now:          func() time.Time { return base.Add(time.Hour) },
		OnAdopt:      func(_ string, unsealed int64) { adopted = append(adopted, unsealed) },
	})
	require.NoError(t, err)
	_, err = w.Write([]byte("new-process-log"))
	require.NoError(t, err)
	// lumberjack names backups to the millisecond: keep this rotation apart
	// from the one at startup.
	time.Sleep(2 * time.Millisecond)
	require.NoError(t, w.Rotate())
	require.NoError(t, w.Close())

	records, err := ReadManifest(manifest)
	require.NoError(t, err)
	require.NoError(t, VerifyManifest(records, testSigner()))
	require.Equal(t, []int64{int64(len(tail))}, adopted)
	require.Len(t, records, 3)
	require.Equal(t, uint64(1), records[0].Seq, "the crash file's first seal is retained")
	require.Equal(t, ReasonAdopt, records[1].Reason)
	crashFile := filepath.Join(dir, records[1].File)
	require.NotEqual(t, logPath, crashFile, "the adoption seal names the file, not the active one")
	content, err := os.ReadFile(crashFile)
	require.NoError(t, err)
	require.Equal(t, append(append([]byte{}, sealed...), tail...), content)
	require.Equal(t, records[0].FileID, records[1].FileID, "the adoption seal continues the file's group")

	verified, err := VerifyFile(crashFile, records)
	require.NoError(t, err)
	require.True(t, verified)
	require.Equal(t, int64(len(tail)), UnsealedBytes(records, records[1]))
}

// adoptStage writes content to the active file with a first writer and leaves
// the directory in the state of a stop: sealed or not, as the caller decides.
type adoptStage struct {
	dir      string
	logPath  string
	manifest string
	out      *lumberjack.Logger
}

func newAdoptStage(t *testing.T) *adoptStage {
	t.Helper()
	dir := t.TempDir()
	stage := &adoptStage{
		dir:      dir,
		logPath:  filepath.Join(dir, "tidb-audit.log"),
		manifest: filepath.Join(dir, "log-integrity", "tidb-audit.log.manifest"),
		out:      &lumberjack.Logger{Filename: filepath.Join(dir, "tidb-audit.log"), MaxSize: 1024},
	}
	return stage
}

func (s *adoptStage) writer(t *testing.T, extra Config) *Writer {
	t.Helper()
	cfg := Config{
		LogPath:      s.logPath,
		ManifestPath: s.manifest,
		Output:       s.out,
		Rotate:       s.out.Rotate,
		Signer:       testSigner(),
	}
	if extra.OnAdopt != nil {
		cfg.OnAdopt = extra.OnAdopt
	}
	if extra.OnError != nil {
		cfg.OnError = extra.OnError
	}
	if extra.Signer != nil {
		cfg.Signer = extra.Signer
	}
	w, err := NewWriter(cfg)
	require.NoError(t, err)
	return w
}

// TestAdoptLeftovers covers what a writer does with the bytes a previous writer
// left behind, for every state they can be in. The file the previous writer
// left as the active one is where it left it: the next writer rotates it aside.
func TestAdoptLeftovers(t *testing.T) {
	tests := []struct {
		name string
		// prepare writes with the first writer and leaves it without Close.
		prepare func(t *testing.T, s *adoptStage, w *Writer)
		// tamper changes the active file after the first writer is gone.
		tamper      func(t *testing.T, path string)
		wantReas    []Reason
		wantAdopted []int64
		wantError   string
	}{
		{
			name: "clean stop: the close seal already covers the file",
			prepare: func(t *testing.T, _ *adoptStage, w *Writer) {
				_, err := w.Write([]byte("clean"))
				require.NoError(t, err)
				require.NoError(t, w.Close())
			},
			wantReas: []Reason{ReasonClose, ReasonRotate},
		},
		{
			name: "crash between a checkpoint and the next seal",
			prepare: func(t *testing.T, _ *adoptStage, w *Writer) {
				_, err := w.Write([]byte("sealed"))
				require.NoError(t, err)
				require.NoError(t, w.Checkpoint(ReasonTimer))
				_, err = w.Write([]byte("-tail"))
				require.NoError(t, err)
			},
			wantReas:    []Reason{ReasonTimer, ReasonAdopt},
			wantAdopted: []int64{5},
		},
		{
			name: "no seal at all, written before the first checkpoint",
			prepare: func(t *testing.T, _ *adoptStage, w *Writer) {
				_, err := w.Write([]byte("fresh"))
				require.NoError(t, err)
			},
			wantReas:    []Reason{ReasonAdopt},
			wantAdopted: []int64{5},
		},
		{
			name: "cut shorter than its seal",
			prepare: func(t *testing.T, _ *adoptStage, w *Writer) {
				_, err := w.Write([]byte("sealed"))
				require.NoError(t, err)
				require.NoError(t, w.Checkpoint(ReasonTimer))
			},
			tamper: func(t *testing.T, path string) {
				require.NoError(t, os.WriteFile(path, []byte("sea"), 0o600))
			},
			wantReas:  []Reason{ReasonTimer},
			wantError: "does not match its last seal",
		},
		{
			name: "changed where the seal should match",
			prepare: func(t *testing.T, _ *adoptStage, w *Writer) {
				_, err := w.Write([]byte("sealed"))
				require.NoError(t, err)
				require.NoError(t, w.Checkpoint(ReasonTimer))
			},
			tamper: func(t *testing.T, path string) {
				require.NoError(t, os.WriteFile(path, []byte("xealed"), 0o600))
			},
			wantReas:  []Reason{ReasonTimer},
			wantError: "does not match its last seal",
		},
		{
			name: "longer, but changed inside the sealed part",
			prepare: func(t *testing.T, _ *adoptStage, w *Writer) {
				_, err := w.Write([]byte("sealed"))
				require.NoError(t, err)
				require.NoError(t, w.Checkpoint(ReasonTimer))
			},
			tamper: func(t *testing.T, path string) {
				require.NoError(t, os.WriteFile(path, []byte("xealed-tail"), 0o600))
			},
			wantReas:  []Reason{ReasonTimer},
			wantError: "does not match its last seal",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := newAdoptStage(t)
			first := s.writer(t, Config{})
			tt.prepare(t, s, first)
			require.NoError(t, s.out.Close())
			if tt.tamper != nil {
				tt.tamper(t, s.logPath)
			}
			before, err := ReadManifest(s.manifest)
			require.NoError(t, err)

			// The next writer rotates the file aside and judges it by what
			// the previous writer sealed.
			var adopted []int64
			var reported []string
			s.out = &lumberjack.Logger{Filename: s.logPath, MaxSize: 1024}
			second := s.writer(t, Config{
				OnAdopt: func(_ string, unsealed int64) { adopted = append(adopted, unsealed) },
				OnError: func(err error) { reported = append(reported, err.Error()) },
			})
			require.NoError(t, second.Close())

			records, err := ReadManifest(s.manifest)
			require.NoError(t, err)
			require.NoError(t, VerifyManifest(records, testSigner()))
			var reasons []Reason
			for _, rec := range records {
				reasons = append(reasons, rec.Reason)
			}
			require.Equal(t, tt.wantReas, reasons)
			require.Equal(t, tt.wantAdopted, adopted)
			if tt.wantError == "" {
				require.Empty(t, reported)
			} else {
				require.Len(t, reported, 1)
				require.Contains(t, reported[0], tt.wantError)
			}
			final := FinalSeals(records)
			if tt.wantError != "" {
				// A file that contradicts its seals is left unsealed, so a reader rejects it.
				require.Empty(t, final)
				return
			}
			require.Len(t, final, 1, "only the leftover is sealed")
			var name string
			var seal Record
			for name, seal = range final {
			}
			require.Equal(t, records[len(records)-1].Seq, seal.Seq)
			if len(before) > 0 {
				require.Equal(t, before[len(before)-1].FileID, seal.FileID)
			}
			rotated := filepath.Join(s.dir, name)
			info, err := os.Stat(rotated)
			require.NoError(t, err)
			require.Equal(t, info.Size(), seal.Size)
			verified, err := VerifyFile(rotated, records)
			require.NoError(t, err)
			require.True(t, verified)
		})
	}
}

// TestAdoptCrashBetweenRotationAndSeal: the process died after a file was
// rotated but before its rotation seal was appended, and the next process wrote
// a new active file that it never sealed either. The checkpoint seal at the end
// of the manifest belongs to the rotated file, which the leftover does not
// match; the writer must not take that for tampering with the leftover.
func TestAdoptCrashBetweenRotationAndSeal(t *testing.T) {
	s := newAdoptStage(t)
	first := s.writer(t, Config{})
	_, err := first.Write([]byte("file-one"))
	require.NoError(t, err)
	require.NoError(t, first.Checkpoint(ReasonTimer))
	require.NoError(t, s.out.Close())
	// The rotation happened, its seal did not, and a tail was written after the checkpoint.
	firstName := "tidb-audit-2026-11-11T08-00-00.000.log"
	firstPath := filepath.Join(s.dir, firstName)
	require.NoError(t, os.Rename(s.logPath, firstPath))
	f, err := os.OpenFile(firstPath, os.O_WRONLY|os.O_APPEND, 0o600)
	require.NoError(t, err)
	_, err = f.Write([]byte("-tail"))
	require.NoError(t, err)
	require.NoError(t, f.Close())
	// The next process wrote a new active file and stopped before its first
	// checkpoint. It is still the active file, so the writer that comes next
	// rotates it aside.
	require.NoError(t, os.WriteFile(s.logPath, []byte("file-two"), 0o600))

	var adopted []string
	var reported []string
	s.out = &lumberjack.Logger{Filename: s.logPath, MaxSize: 1024}
	second := s.writer(t, Config{
		OnAdopt: func(file string, unsealed int64) { adopted = append(adopted, fmt.Sprintf("%s:%d", file, unsealed)) },
		OnError: func(err error) { reported = append(reported, err.Error()) },
	})
	require.NoError(t, second.Close())
	require.Empty(t, reported)

	records, err := ReadManifest(s.manifest)
	require.NoError(t, err)
	require.NoError(t, VerifyManifest(records, testSigner()))
	require.Len(t, records, 3)
	require.Equal(t, []Reason{ReasonTimer, ReasonAdopt, ReasonAdopt}, []Reason{records[0].Reason, records[1].Reason, records[2].Reason})
	require.Equal(t, firstName, records[1].File, "the rotated file is sealed under its own name")
	require.Equal(t, records[0].FileID, records[1].FileID, "the rotated file keeps its group")
	secondName := records[2].File
	require.Equal(t, "file-two", string(mustReadFile(t, filepath.Join(s.dir, secondName))), "the file the previous process left as the active one")
	require.NotEqual(t, records[1].FileID, records[2].FileID, "the never-sealed file gets a group of its own")
	require.Equal(t, []string{firstName + ":5", secondName + ":8"}, adopted)
	for path, size := range map[string]int64{firstPath: 13, filepath.Join(s.dir, secondName): 8} {
		verified, err := VerifyFile(path, records)
		require.NoError(t, err)
		require.True(t, verified)
		info, err := os.Stat(path)
		require.NoError(t, err)
		require.Equal(t, size, info.Size())
	}
}

// TestAdoptLeavesUnknownFilesAlone: a rotated file that no seal covers and that
// was not the active file is not sealed. Nothing shows that the product wrote
// it, and sealing it would vouch for it. Neither is a copy of a sealed file:
// the product writes a file once.
func TestAdoptLeavesUnknownFilesAlone(t *testing.T) {
	s := newAdoptStage(t)
	planted := filepath.Join(s.dir, "tidb-audit-2026-01-01T00-00-00.000.log")
	require.NoError(t, os.WriteFile(planted, []byte("planted"), 0o600))
	first := s.writer(t, Config{})
	_, err := first.Write([]byte("clean"))
	require.NoError(t, err)
	require.NoError(t, first.Close())
	require.NoError(t, s.out.Close())
	// A copy of the closed active file under another name: the same bytes as
	// the file the next writer is about to rotate aside.
	copyOfActive := filepath.Join(s.dir, "tidb-audit-2026-01-02T00-00-00.000.log")
	require.NoError(t, os.WriteFile(copyOfActive, []byte("clean"), 0o600))
	// A copy of that file once it is sealed by name.
	copyOfRotated := filepath.Join(s.dir, "tidb-audit-2026-01-03T00-00-00.000.log")

	s.out = &lumberjack.Logger{Filename: s.logPath, MaxSize: 1024}
	second := s.writer(t, Config{})
	require.NoError(t, second.Close())
	records, err := ReadManifest(s.manifest)
	require.NoError(t, err)
	require.Equal(t, []Reason{ReasonClose, ReasonRotate}, []Reason{records[0].Reason, records[1].Reason})
	final := FinalSeals(records)
	require.Equal(t, 1, len(final), "only the file the first writer left is sealed")
	var rotated string
	for rotated = range final {
	}
	require.NotEqual(t, filepath.Base(planted), rotated)
	require.NotEqual(t, filepath.Base(copyOfActive), rotated)
	require.Equal(t, "clean", string(mustReadFile(t, filepath.Join(s.dir, rotated))))

	require.NoError(t, os.WriteFile(copyOfRotated, []byte("clean"), 0o600))
	third := s.writer(t, Config{})
	require.NoError(t, third.Close())
	records, err = ReadManifest(s.manifest)
	require.NoError(t, err)
	require.Len(t, records, 2, "a copy of a sealed rotated file is not sealed either")
	require.Equal(t, []string{rotated}, slices.Sorted(maps.Keys(FinalSeals(records))))
}

// TestAdoptRetriedWhenSignerUnavailable: the signer may not be ready when the
// writer starts, for example with the software backend before the key store is
// installed. The leftover is then sealed before the next seal.
func TestAdoptRetriedWhenSignerUnavailable(t *testing.T) {
	s := newAdoptStage(t)
	first := s.writer(t, Config{})
	_, err := first.Write([]byte("sealed"))
	require.NoError(t, err)
	require.NoError(t, first.Checkpoint(ReasonTimer))
	_, err = first.Write([]byte("-tail"))
	require.NoError(t, err)
	require.NoError(t, s.out.Close())

	ready := false
	signer := func(data []byte) ([]byte, uint32, error) {
		if !ready {
			return nil, 0, errors.New("signer not ready")
		}
		return testSigner()(data)
	}
	var reported []string
	s.out = &lumberjack.Logger{Filename: s.logPath, MaxSize: 1024}
	second := s.writer(t, Config{Signer: signer, OnError: func(err error) { reported = append(reported, err.Error()) }})
	require.Len(t, reported, 1)
	require.Contains(t, reported[0], "signer not ready")

	ready = true
	_, err = second.Write([]byte("new"))
	require.NoError(t, err)
	require.NoError(t, second.Checkpoint(ReasonTimer))
	require.NoError(t, second.Close())

	records, err := ReadManifest(s.manifest)
	require.NoError(t, err)
	require.NoError(t, VerifyManifest(records, signer))
	require.Equal(t, []Reason{ReasonTimer, ReasonAdopt, ReasonTimer}, []Reason{records[0].Reason, records[1].Reason, records[2].Reason})
	leftover := filepath.Join(s.dir, records[1].File)
	require.Equal(t, "sealed-tail", string(mustReadFile(t, leftover)))
	verified, err := VerifyFile(leftover, records)
	require.NoError(t, err)
	require.True(t, verified)
}

func mustReadFile(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	return data
}

// TestManifestCreatedWithFirstSeal: a writer that never seals leaves no
// manifest behind, so a directory whose audit log was never written stays as
// it is.
func TestManifestCreatedWithFirstSeal(t *testing.T) {
	s := newAdoptStage(t)
	w := s.writer(t, Config{})
	_, err := os.Stat(s.manifest)
	require.True(t, os.IsNotExist(err))
	_, err = w.Write([]byte("hello"))
	require.NoError(t, err)
	_, err = os.Stat(s.manifest)
	require.True(t, os.IsNotExist(err), "a checkpoint seals nothing until the manifest is needed")
	require.NoError(t, w.Checkpoint(ReasonTimer))
	_, err = os.Stat(s.manifest)
	require.NoError(t, err)
	require.NoError(t, w.Close())
}

// TestFinalSealsIgnoresUnnamed: a rotation seal names no file when the rotation
// produced no new name. It binds nothing, so it must not make compaction drop
// its group.
func TestFinalSealsIgnoresUnnamed(t *testing.T) {
	out := &memoryOutput{}
	manifest := filepath.Join(t.TempDir(), "manifest")
	w, err := NewWriter(Config{
		LogPath:      filepath.Join(t.TempDir(), "tidb-audit.log"),
		ManifestPath: manifest,
		Output:       out,
		Rotate:       out.Rotate,
		Signer:       testSigner(),
	})
	require.NoError(t, err)
	_, err = w.Write([]byte("abcd"))
	require.NoError(t, err)
	require.NoError(t, w.Checkpoint(ReasonTimer))
	require.NoError(t, w.Rotate())
	records, err := ReadManifest(manifest)
	require.NoError(t, err)
	require.Len(t, records, 2)
	require.Equal(t, "", records[1].File)
	require.Empty(t, FinalSeals(records))
}

// TestRotationSealNamesRotatedFile reproduces the skew between zap entry
// timestamps and the rotation seal: the seal is written after the next file's
// first line, but it names the rotated file, so verification matches by
// identity instead of by time.
func TestRotationSealNamesRotatedFile(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "tidb-audit.log")
	manifest := filepath.Join(dir, "log-integrity", "tidb-audit.log.manifest")
	out := &lumberjack.Logger{Filename: logPath, MaxSize: 1024}
	base := time.Date(2026, 11, 11, 8, 0, 0, 0, time.UTC)
	first := []byte("aaaa")
	second := []byte("bbbbb")
	w, err := NewWriter(Config{
		LogPath:      logPath,
		ManifestPath: manifest,
		Output:       out,
		Rotate:       out.Rotate,
		Signer:       testSigner(),
		Now:          func() time.Time { return base.Add(1500 * time.Millisecond) },
		MaxFileSize:  int64(len(first) + len(second) - 1),
	})
	require.NoError(t, err)
	_, err = w.Write(first)
	require.NoError(t, err)
	_, err = w.Write(second) // Rotates and writes second to the new file.
	require.NoError(t, err)
	defer func() { require.NoError(t, w.Close()) }()

	records, err := ReadManifest(manifest)
	require.NoError(t, err)
	require.Len(t, records, 1)
	require.Equal(t, ReasonRotate, records[0].Reason)

	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	var backup string
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), "tidb-audit-") {
			backup = filepath.Join(dir, entry.Name())
		}
	}
	require.NotEmpty(t, backup)
	require.Equal(t, filepath.Base(backup), records[0].File)

	verified, err := VerifyFile(backup, records)
	require.NoError(t, err)
	require.True(t, verified, "the rotated file must use its own final seal")

	// The new file has no checkpoint yet, and the rotation seal of another
	// file does not cover it: it is not covered, which is no error.
	verified, err = VerifyFile(logPath, records)
	require.NoError(t, err)
	require.False(t, verified)
}

// TestVerifyRejectsAppendedRotatedFile ensures a rotation seal covers the whole
// file: appended content after rotation is an integrity failure.
func TestVerifyRejectsAppendedRotatedFile(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "tidb-audit.log")
	manifest := filepath.Join(dir, "log-integrity", "tidb-audit.log.manifest")
	out := &lumberjack.Logger{Filename: logPath, MaxSize: 1024}
	base := time.Date(2026, 11, 11, 8, 0, 0, 0, time.UTC)
	w, err := NewWriter(Config{
		LogPath:      logPath,
		ManifestPath: manifest,
		Output:       out,
		Rotate:       out.Rotate,
		Signer:       testSigner(),
		Now:          func() time.Time { return base },
	})
	require.NoError(t, err)
	_, err = w.Write([]byte("original\n"))
	require.NoError(t, err)
	require.NoError(t, w.Rotate())
	defer func() { require.NoError(t, w.Close()) }()

	records, err := ReadManifest(manifest)
	require.NoError(t, err)
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	var backup string
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), "tidb-audit-") {
			backup = filepath.Join(dir, entry.Name())
		}
	}
	require.NotEmpty(t, backup)

	verified, err := VerifyFile(backup, records)
	require.NoError(t, err)
	require.True(t, verified)

	f, err := os.OpenFile(backup, os.O_WRONLY|os.O_APPEND, 0)
	require.NoError(t, err)
	_, err = f.Write([]byte("injected\n"))
	require.NoError(t, err)
	require.NoError(t, f.Close())

	verified, err = VerifyFile(backup, records)
	require.ErrorContains(t, err, "content was appended after the file was sealed",
		"the error must explain that the sealed file grew, not just fail")
	require.False(t, verified)
}
