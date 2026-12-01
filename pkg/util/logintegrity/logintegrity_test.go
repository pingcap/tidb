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
	"os"
	"path/filepath"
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

func TestVerifyFile(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "tidb-audit.log")
	require.NoError(t, os.WriteFile(logPath, []byte("hello world"), 0o600))

	manifest := filepath.Join(dir, "log-integrity", "tidb-audit.log.manifest")
	now := time.Date(2026, 11, 11, 8, 0, 0, 0, time.UTC)
	clock := now
	out := &memoryOutput{}
	w, err := NewWriter(Config{
		LogPath:      filepath.Join(t.TempDir(), "tidb-audit.log"),
		ManifestPath: manifest,
		Output:       out,
		Rotate:       out.Rotate,
		Signer:       testSigner(),
		Now:          func() time.Time { return clock },
	})
	require.NoError(t, err)
	_, err = w.Write([]byte("hello"))
	require.NoError(t, err)
	require.NoError(t, w.Checkpoint(ReasonTimer))
	clock = now.Add(time.Second)
	_, err = w.Write([]byte(" world"))
	require.NoError(t, err)
	require.NoError(t, w.Close())

	records, err := ReadManifest(manifest)
	require.NoError(t, err)
	require.Len(t, records, 2)
	signer := testSigner()
	require.NoError(t, VerifyManifest(records, signer))

	// The active file uses the newest seal, which covers the whole file.
	res, err := VerifyFile(logPath, records, signer, FileVerifyOptions{StartTime: now.Add(-time.Second)})
	require.NoError(t, err)
	require.True(t, res.Verified)
	require.Equal(t, uint64(2), res.Seq)
	require.Equal(t, int64(11), res.SealedSize)

	// A rotation time before the second seal selects the first seal; only the
	// sealed prefix is checked. A file that is fully covered by a later seal is
	// still verified against that seal, so use a shorter file here.
	prefixPath := filepath.Join(t.TempDir(), "tidb-audit.log")
	require.NoError(t, os.WriteFile(prefixPath, []byte("hello"), 0o600))
	res, err = VerifyFile(prefixPath, records, signer, FileVerifyOptions{RotateTime: now.Add(500 * time.Millisecond)})
	require.NoError(t, err)
	require.True(t, res.Verified)
	require.Equal(t, uint64(1), res.Seq)
	require.Equal(t, int64(5), res.SealedSize)
	require.Equal(t, int64(5), res.FileSize)

	// No seal exists before the first record, so the window is still reported.
	// Use a file name that no seal names, otherwise identity matching would
	// verify it regardless of the window.
	unnamedPath := filepath.Join(t.TempDir(), "other.log")
	require.NoError(t, os.WriteFile(unnamedPath, []byte("HELLO"), 0o600))
	res, err = VerifyFile(unnamedPath, records, signer, FileVerifyOptions{RotateTime: now.Add(-time.Second)})
	require.NoError(t, err)
	require.False(t, res.Verified)
	require.Equal(t, 0, res.WindowRecords)
	require.Zero(t, res.Seq)

	// Tampering with sealed bytes is detected, and the selected seal is still
	// reported so callers can describe what they expected.
	require.NoError(t, os.WriteFile(logPath, []byte("HELLO world"), 0o600))
	res, err = VerifyFile(logPath, records, signer, FileVerifyOptions{StartTime: now.Add(-time.Second)})
	require.ErrorContains(t, err, "digest mismatch", "the error must name the failure for operators")
	require.Equal(t, 2, res.WindowRecords)
	require.Equal(t, uint64(2), res.Seq)
	require.Equal(t, int64(11), res.SealedSize)
	require.Equal(t, now.Add(time.Second).Format(time.RFC3339Nano), res.SealedAt)

	records[1].MAC = records[0].MAC
	require.ErrorContains(t, VerifyManifest(records, signer), "record 2: mac mismatch",
		"the error must identify the tampered record and the reason")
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

func TestManifestCompaction(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "tidb-audit.log")
	manifest := filepath.Join(dir, "log-integrity", "tidb-audit.log.manifest")
	base := time.Date(2026, 11, 11, 8, 0, 0, 0, time.UTC)
	// Two log files are retained, so at most two file groups may stay in the
	// manifest. Compaction is driven by how many files exist, not by time.
	for _, name := range []string{
		"tidb-audit-2026-11-11T06-00-00.000.log",
		"tidb-audit-2026-11-11T07-00-00.000.log",
	} {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte("x"), 0o600))
	}

	out := &memoryOutput{}
	clock := base
	w, err := NewWriter(Config{
		LogPath:      logPath,
		ManifestPath: manifest,
		Output:       out,
		Rotate:       out.Rotate,
		Signer:       testSigner(),
		Now:          func() time.Time { return clock },
	})
	require.NoError(t, err)
	for i := 0; i < 4; i++ {
		_, err = w.Write([]byte("abcd"))
		require.NoError(t, err)
		require.NoError(t, w.Rotate())
		clock = clock.Add(30 * time.Minute)
	}

	records, err := ReadManifest(manifest)
	require.NoError(t, err)
	require.NoError(t, VerifyManifest(records, testSigner()))
	require.Len(t, records, 2, "only the newest file groups should be kept")
	require.Equal(t, uint64(3), records[0].Seq)
	require.Equal(t, uint64(4), records[1].Seq)
	require.Equal(t, records[0].MAC, records[1].PrevMAC)
	require.NoError(t, w.Close())
}

// TestCompactionKeepsCrashFile checks that compaction keeps the seal of a file
// that a crash left with an unsealed tail.
//
//	t1: the process writes "sealed-prefix" to tidb-audit.log and a timer
//	    checkpoint seals those 13 bytes as seq 1. It then writes "-crash-tail"
//	    and dies before the next checkpoint and before Close.
//	t2: at restart the old file is rotated aside as
//	    tidb-audit-2026-11-11T08-02-00.000.log (21 bytes); its mtime is set to
//	    one minute after the seal, so it looks newer than seq 1.
//	t3: the new process writes "new-process-log" to a fresh tidb-audit.log,
//	    seals and rotates it at t1+1h, then closes. Compaction now runs: the two
//	    retained files are the crash file and the active file, so seq 1 (crash
//	    file) and the new seals must both survive.
//	t4: verifying the crash file selects seq 1 by file name, accepts the sealed
//	    13-byte prefix and treats the 8-byte crash tail as unverified content
//	    rather than tampering.
func TestCompactionKeepsCrashFile(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "tidb-audit.log")
	manifest := filepath.Join(dir, "log-integrity", "tidb-audit.log.manifest")
	base := time.Date(2026, 11, 11, 8, 0, 0, 0, time.UTC)

	sealed := []byte("sealed-prefix")
	tail := []byte("-crash-tail")
	out := &memoryOutput{}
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
	// Simulate the process exiting without a final seal: no Close call.

	backup := filepath.Join(dir, "tidb-audit-2026-11-11T08-02-00.000.log")
	require.NoError(t, os.WriteFile(backup, append(append([]byte{}, sealed...), tail...), 0o600))
	// The crash tail makes the file newer than its last seal.
	crashTime := base.Add(time.Minute)
	require.NoError(t, os.Chtimes(backup, crashTime, crashTime))
	// Startup rotates a non-empty file, so a new active file exists too.
	require.NoError(t, os.WriteFile(logPath, nil, 0o600))

	w, err = NewWriter(Config{
		LogPath:      logPath,
		ManifestPath: manifest,
		Output:       out,
		Rotate:       out.Rotate,
		Signer:       testSigner(),
		Now:          func() time.Time { return base.Add(time.Hour) },
	})
	require.NoError(t, err)
	_, err = w.Write([]byte("new-process-log"))
	require.NoError(t, err)
	require.NoError(t, w.Rotate())
	require.NoError(t, w.Close())

	records, err := ReadManifest(manifest)
	require.NoError(t, err)
	require.NoError(t, VerifyManifest(records, testSigner()))
	require.Equal(t, uint64(1), records[0].Seq, "the crash file's seal must be retained")

	// The unsealed tail does not invalidate the sealed prefix.
	res, err := VerifyFile(backup, records, testSigner(), FileVerifyOptions{
		StartTime:  base.Add(-time.Second),
		RotateTime: base.Add(2 * time.Minute),
	})
	require.NoError(t, err)
	require.True(t, res.Verified)
	require.Equal(t, int64(len(sealed)), res.SealedSize)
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

	signer := testSigner()
	res, err := VerifyFile(backup, records, signer, FileVerifyOptions{
		StartTime:  base,
		RotateTime: base.Add(time.Second),
	})
	require.NoError(t, err)
	require.True(t, res.Verified, "the rotated file must use its own final seal")

	// The new file has no checkpoint yet. The previous file's seal must not be
	// applied to it, so this is reported as uncovered, not as tampering.
	res, err = VerifyFile(logPath, records, signer, FileVerifyOptions{StartTime: base.Add(time.Second)})
	require.NoError(t, err)
	require.False(t, res.Verified)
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

	signer := testSigner()
	res, err := VerifyFile(backup, records, signer, FileVerifyOptions{})
	require.NoError(t, err)
	require.True(t, res.Verified)

	f, err := os.OpenFile(backup, os.O_WRONLY|os.O_APPEND, 0)
	require.NoError(t, err)
	_, err = f.Write([]byte("injected\n"))
	require.NoError(t, err)
	require.NoError(t, f.Close())

	res, err = VerifyFile(backup, records, signer, FileVerifyOptions{})
	require.ErrorContains(t, err, "content was appended after rotation",
		"the error must explain that the sealed file grew, not just fail")
	require.False(t, res.Verified)
	require.Equal(t, int64(len("original\n")), res.SealedSize)
}

// TestActiveFileIgnoresSealsFromPreviousGeneration checks that a seal naming
// the active file is not reused for a new generation of that file.
//
//	t1: process A writes "old" to tidb-audit.log and Closes. The close seal
//	    (seq 1) names tidb-audit.log and covers 3 bytes.
//	t2: process A exits. At restart the old file is rotated aside as
//	    tidb-audit-2026-11-11T08-00-00.000.log, so seq 1 now describes that
//	    rotated file (same base name recorded, different file on disk).
//	t3: process B creates a new tidb-audit.log and writes "new" (also 3 bytes,
//	    same size as seq 1's seal).
//	t4: verifying the new active file is given StartTime = t1+1h, so seq 1 does
//	    not fall into its window; size and base name alone must not match it.
//	    The file is reported as uncovered instead of being verified or flagged
//	    as tampered.
func TestActiveFileIgnoresSealsFromPreviousGeneration(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "tidb-audit.log")
	manifest := filepath.Join(dir, "log-integrity", "tidb-audit.log.manifest")
	old := time.Date(2026, 11, 11, 8, 0, 0, 0, time.UTC)
	out := &memoryOutput{}
	w, err := NewWriter(Config{
		LogPath:      logPath,
		ManifestPath: manifest,
		Output:       out,
		Signer:       testSigner(),
		Now:          func() time.Time { return old },
	})
	require.NoError(t, err)
	_, err = w.Write([]byte("old"))
	require.NoError(t, err)
	require.NoError(t, w.Close())

	// Startup rotated the old file away and a new active file was created.
	require.NoError(t, os.WriteFile(filepath.Join(dir, "tidb-audit-2026-11-11T08-00-00.000.log"), []byte("old"), 0o600))
	require.NoError(t, os.WriteFile(logPath, []byte("new"), 0o600))

	records, err := ReadManifest(manifest)
	require.NoError(t, err)
	res, err := VerifyFile(logPath, records, testSigner(), FileVerifyOptions{
		StartTime: old.Add(time.Hour),
	})
	require.NoError(t, err)
	require.False(t, res.Verified, "an old generation's seal must not cover the new file")
}
