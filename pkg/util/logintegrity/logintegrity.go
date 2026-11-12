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

// Package logintegrity seals log files with HMAC-SM3 at file level.
//
// The writer keeps an online digest of every byte written to the active file.
// A seal record in an append-only manifest binds that digest, the file size,
// and the previous seal to an HMAC-SM3 computed by the configured key. Because
// the digest is built from the bytes the process actually writes, content
// injected into the file by another process is not covered by the seal and
// makes verification fail.
//
// A manifest is append-only: one JSON seal record per line, for example
//
//	{"v":1,"reason":"timer","file":"tidb-audit.log","file_id":"9f1c...","size":1024,"digest":"...","seq":7,"prev_mac":"...","sealed_at":"2026-11-11T08:00:00Z","key_version":1,"mac":"..."}
//
// See TestManifestRecordFormat in logintegrity_test.go for a complete,
// checked example.
//
// Log files are rotated and removed, so the manifest is bounded too: a seal is
// kept while its log file still exists next to the active one. Compaction
// rewrites the manifest atomically and keeps the remaining records, their
// sequence numbers and MAC links, so only the start of the chain moves. See
// TestManifestCompaction.
package logintegrity

import (
	"bufio"
	"bytes"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/emmansun/gmsm/sm3"
	"go.uber.org/zap/zapcore"
)

const (
	// FormatVersion is the version of the manifest record format.
	FormatVersion = 1
	// Domain is prepended to the canonical seal payload before HMAC-SM3. The
	// cluster key can sign other data too; a fixed context string binds each
	// MAC to its purpose, so a MAC produced for another use cannot be replayed
	// as an audit seal (or the reverse). V1 lets a future incompatible record
	// format use a different domain.
	Domain = "TIDB-AUDIT-LOG-INTEGRITY-V1"

	fileIDSize = 16
)

// Signer returns an HMAC-SM3 digest and the version of the key that produced
// it. The key may live in the crypto card or in the cluster keyring.
type Signer func(data []byte) (digest []byte, keyVersion uint32, err error)

// Config configures a Writer.
type Config struct {
	// LogPath is the active log file. Its directory is used to decide which
	// seals can be dropped: a seal is kept while its log file still exists.
	LogPath string
	// ManifestPath is the append-only seal manifest.
	ManifestPath string
	// Output receives the log bytes.
	Output io.Writer
	// Sync flushes the active log file. It is called before a seal is written
	// so the recorded digest only describes durable bytes.
	Sync func() error
	// Rotate rotates the active log file. The Writer calls it after sealing.
	Rotate func() error
	// Signer computes HMAC-SM3 over the record payload.
	Signer Signer
	// MaxFileSize is the soft size limit, in bytes, for the active file.
	// Rotation is attempted before a write that would exceed it. Zero disables
	// size-based rotation.
	MaxFileSize int64
	// Now returns the seal timestamp. It defaults to time.Now.
	Now func() time.Time
	// OnError receives non-fatal sealing errors, such as a temporarily
	// unavailable crypto card.
	OnError func(error)
}

// Reason says why a seal was written.
type Reason string

const (
	// ReasonTimer seals the bytes written so far at a periodic checkpoint.
	ReasonTimer Reason = "timer"
	// ReasonRotate seals the file that is about to be rotated away.
	ReasonRotate Reason = "rotate"
	// ReasonClose seals the active file when the writer is closed.
	ReasonClose Reason = "close"
)

// Payload is the authenticated part of a manifest record.
type Payload struct {
	Version int    `json:"v"`
	Reason  Reason `json:"reason"`
	// File is the base name of the log file this seal describes: the rotated
	// file name for a rotation seal, and the active file name for checkpoints
	// and the close seal. Verification uses it to bind a seal to a file without
	// depending on timestamps.
	File   string `json:"file,omitempty"`
	FileID string `json:"file_id"`
	Size   int64  `json:"size"`
	Digest string `json:"digest"`
	// Seq is the 1-based position of the record in the manifest chain: the
	// first seal ever written is 1, and 0 is never written (verifyChain rejects
	// it). Compaction may drop leading records, so the oldest retained record
	// can have Seq > 1, but the remaining numbers stay consecutive.
	Seq      uint64 `json:"seq"`
	PrevMAC  string `json:"prev_mac"`
	SealedAt string `json:"sealed_at"`
}

// Record is one append-only manifest entry. KeyVersion identifies the key used
// for MAC; verification with a different key fails, so the field is effectively
// bound to the record even though it is not in Payload.
type Record struct {
	Payload
	KeyVersion uint32 `json:"key_version"`
	MAC        string `json:"mac"`
}

// Writer seals a log file at checkpoints and rotation. It implements
// zapcore.WriteSyncer.
type Writer struct {
	mu       sync.Mutex
	cfg      Config
	manifest *os.File
	fileID   string
	digest   hash.Hash
	size     int64
	seq      uint64
	prevMAC  string
	closed   bool
}

var _ zapcore.WriteSyncer = (*Writer)(nil)

// NewWriter creates a writer and its append-only manifest.
func NewWriter(cfg Config) (*Writer, error) {
	if cfg.Output == nil {
		return nil, errors.New("logintegrity: output is required")
	}
	if cfg.Signer == nil {
		return nil, errors.New("logintegrity: signer is required")
	}
	if cfg.ManifestPath == "" {
		return nil, errors.New("logintegrity: manifest path is required")
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if err := os.MkdirAll(filepath.Dir(cfg.ManifestPath), 0o700); err != nil {
		return nil, fmt.Errorf("logintegrity: create manifest directory: %w", err)
	}
	f, err := os.OpenFile(cfg.ManifestPath, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o600)
	if err != nil {
		return nil, fmt.Errorf("logintegrity: open manifest: %w", err)
	}
	records, validEnd, err := readManifest(f)
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	if st, statErr := f.Stat(); statErr == nil && st.Size() > validEnd {
		// A crash while appending leaves an incomplete record after validEnd.
		// Drop only that tail: every complete record was already returned, and
		// truncating here lets the next append start on a clean line without
		// losing any sealed record. The log file itself is not touched; the
		// unsealed tail is handled separately by verification.
		if err := f.Truncate(validEnd); err != nil {
			_ = f.Close()
			return nil, fmt.Errorf("logintegrity: truncate partial manifest record: %w", err)
		}
	}
	w := &Writer{cfg: cfg, manifest: f}
	if len(records) > 0 {
		last := records[len(records)-1]
		w.seq = last.Seq
		w.prevMAC = last.MAC
	}
	if err := w.newFile(); err != nil {
		_ = f.Close()
		return nil, err
	}
	return w, nil
}

// newFileID returns a random identifier that links seals to one log file. It
// is not a secret and needs only uniqueness, so 16 random bytes (the same
// entropy as a UUIDv4) are sufficient without pulling in a UUID dependency.
func newFileID() (string, error) {
	var id [fileIDSize]byte
	if _, err := rand.Read(id[:]); err != nil {
		return "", fmt.Errorf("logintegrity: generate file id: %w", err)
	}
	return hex.EncodeToString(id[:]), nil
}

func (w *Writer) newFile() error {
	id, err := newFileID()
	if err != nil {
		return err
	}
	w.fileID = id
	w.digest = sm3.New()
	w.size = 0
	// The rotated file is now the one that log rotation may remove next, so
	// drop seals for files that are already gone.
	if err := w.compactLocked(); err != nil {
		w.report(err)
	}
	return nil
}

// compactLocked drops seals of log files that are no longer retained.
//
// Seals are grouped by file_id and groups are written in the order files were
// created, which is also the order in which log rotation removes them (oldest
// first). Keeping the newest len(files) groups therefore keeps every seal whose
// file still exists, including a file whose unsealed crash tail left its mtime
// later than its last seal. If there are fewer groups than files (some files
// were never sealed), nothing is dropped: the manifest may then keep seals for
// files that are already gone, which is safe and self-corrects once retention
// removes the unsealed files.
func (w *Writer) compactLocked() error {
	files, err := w.retainedFileCount()
	if err != nil || files == 0 {
		return err
	}
	if _, err := w.manifest.Seek(0, io.SeekStart); err != nil {
		return fmt.Errorf("logintegrity: seek manifest: %w", err)
	}
	records, _, err := readManifest(w.manifest)
	if err != nil {
		return err
	}
	starts := groupStarts(records)
	if len(starts) <= files {
		return nil
	}
	return w.rewriteManifest(records[starts[len(starts)-files]:])
}

// groupStarts returns the index of the first record of every file_id group.
// Records of one file are contiguous because a file is sealed in order.
func groupStarts(records []Record) []int {
	var starts []int
	for i := range records {
		if i == 0 || records[i].FileID != records[i-1].FileID {
			starts = append(starts, i)
		}
	}
	return starts
}

// retainedFileCount returns how many audit log files, including the active one,
// are currently in the log directory. A zero count means the log directory does
// not exist yet.
func (w *Writer) retainedFileCount() (int, error) {
	if w.cfg.LogPath == "" {
		return 0, nil
	}
	dir := filepath.Dir(w.cfg.LogPath)
	base := filepath.Base(w.cfg.LogPath)
	prefix := strings.TrimSuffix(base, filepath.Ext(base))
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, nil
		}
		return 0, err
	}
	n := 0
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasPrefix(entry.Name(), prefix) {
			continue
		}
		n++
	}
	return n, nil
}

// rewriteManifest replaces the manifest with records. It writes a temporary
// file in the same directory and renames it, so a crash leaves either the old
// or the new manifest, never a truncated one.
func (w *Writer) rewriteManifest(records []Record) error {
	dir := filepath.Dir(w.cfg.ManifestPath)
	tmp, err := os.CreateTemp(dir, filepath.Base(w.cfg.ManifestPath)+".compact")
	if err != nil {
		return fmt.Errorf("logintegrity: create compacted manifest: %w", err)
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	bw := bufio.NewWriter(tmp)
	for i := range records {
		line, err := json.Marshal(records[i])
		if err != nil {
			_ = tmp.Close()
			return fmt.Errorf("logintegrity: marshal seal record: %w", err)
		}
		if _, err := bw.Write(append(line, '\n')); err != nil {
			_ = tmp.Close()
			return fmt.Errorf("logintegrity: write compacted manifest: %w", err)
		}
	}
	if err := bw.Flush(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("logintegrity: flush compacted manifest: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("logintegrity: sync compacted manifest: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("logintegrity: close compacted manifest: %w", err)
	}
	if err := os.Rename(tmpName, w.cfg.ManifestPath); err != nil {
		return fmt.Errorf("logintegrity: replace manifest: %w", err)
	}
	f, err := os.OpenFile(w.cfg.ManifestPath, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o600)
	if err != nil {
		return fmt.Errorf("logintegrity: reopen manifest: %w", err)
	}
	old := w.manifest
	w.manifest = f
	return old.Close()
}

// Write implements io.Writer.
func (w *Writer) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return 0, os.ErrClosed
	}
	if w.cfg.MaxFileSize > 0 && w.size > 0 && w.size+int64(len(p)) > w.cfg.MaxFileSize {
		if err := w.rotateLocked(); err != nil {
			// Keep the audit line instead of dropping it. If sealing failed the
			// file was not rotated, so writing must continue to the current
			// one; the next checkpoint or rotation retries.
			w.report(err)
		}
	}
	n, err := w.cfg.Output.Write(p)
	if n > 0 {
		_, _ = w.digest.Write(p[:n])
		w.size += int64(n)
	}
	return n, err
}

// Checkpoint seals the bytes written so far without rotating the file.
func (w *Writer) Checkpoint(reason Reason) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return os.ErrClosed
	}
	return w.sealLocked(reason)
}

// Rotate seals the active file and then rotates it.
func (w *Writer) Rotate() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return os.ErrClosed
	}
	return w.rotateLocked()
}

// Sync implements zapcore.WriteSyncer.
func (w *Writer) Sync() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.cfg.Sync != nil {
		return w.cfg.Sync()
	}
	return nil
}

// Close seals the active file and closes the manifest and output.
func (w *Writer) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil
	}
	var firstErr error
	if err := w.sealLocked(ReasonClose); err != nil {
		firstErr = err
	}
	w.closed = true
	if err := w.manifest.Close(); err != nil && firstErr == nil {
		firstErr = err
	}
	if closer, ok := w.cfg.Output.(io.Closer); ok {
		if err := closer.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// rotateLocked finalizes the seal of the active file, rotates it and starts a
// new file. The seal record is appended to the manifest only after rotation, so
// that it can name the rotated file. Naming the file is what lets verification
// bind a seal to a file by identity; timestamps cannot do that because zap
// creates an entry's timestamp before the writer sees it, so a rotation seal can
// be newer than the next file's first line. A crash between rotation and the
// append loses only the final seal; the file's earlier checkpoints remain and
// verification reports the unsealed tail.
func (w *Writer) rotateLocked() error {
	if w.cfg.Rotate == nil {
		return errors.New("logintegrity: rotate function is required")
	}
	var pl *Payload
	if w.size > 0 {
		p, err := w.payloadLocked(ReasonRotate, "")
		if err != nil {
			return err
		}
		pl = &p
	}
	before := w.logFileNames()
	id, err := newFileID()
	if err != nil {
		return err
	}
	if err := w.cfg.Rotate(); err != nil {
		return fmt.Errorf("logintegrity: rotate log: %w", err)
	}
	rotated := w.findRotatedFile(before)
	w.fileID = id
	w.digest = sm3.New()
	w.size = 0
	if pl != nil {
		pl.File = rotated
		if err := w.appendRecordLocked(*pl); err != nil {
			return err
		}
	}
	// The rotated file is now the one that log rotation may remove next, so
	// drop seals for files that are already gone.
	if err := w.compactLocked(); err != nil {
		w.report(err)
	}
	return nil
}

// activeFileName is the base name of the active log file, or "" when LogPath is
// unset.
func (w *Writer) activeFileName() string {
	if w.cfg.LogPath == "" {
		return ""
	}
	return filepath.Base(w.cfg.LogPath)
}

// logFileNames lists the base names of the files in the log directory in
// lexical order. os.ReadDir sorts entries by name, so the result stays sorted
// and rotation can compare it with a previous listing by a linear walk.
func (w *Writer) logFileNames() []string {
	if w.cfg.LogPath == "" {
		return nil
	}
	entries, err := os.ReadDir(filepath.Dir(w.cfg.LogPath))
	if err != nil {
		return nil
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		names = append(names, entry.Name())
	}
	return names
}

// findRotatedFile returns the name of the file that appeared during rotation by
// walking the two lexically sorted listings. Rotation also recreates the active
// file, so that name is skipped.
func (w *Writer) findRotatedFile(before []string) string {
	if before == nil {
		return ""
	}
	after := w.logFileNames()
	active := w.activeFileName()
	i := 0
	for j := 0; j < len(after); j++ {
		for i < len(before) && before[i] < after[j] {
			i++
		}
		if i < len(before) && before[i] == after[j] {
			i++
			continue
		}
		if after[j] != active {
			return after[j]
		}
	}
	return ""
}

func (w *Writer) sealLocked(reason Reason) error {
	if w.size == 0 {
		return nil
	}
	pl, err := w.payloadLocked(reason, w.activeFileName())
	if err != nil {
		return err
	}
	return w.appendRecordLocked(pl)
}

// payloadLocked snapshots the current file state into a seal payload. It syncs
// the log first so the digest describes durable bytes.
func (w *Writer) payloadLocked(reason Reason, file string) (Payload, error) {
	if w.cfg.Sync != nil {
		if err := w.cfg.Sync(); err != nil {
			return Payload{}, fmt.Errorf("logintegrity: sync log: %w", err)
		}
	}
	return Payload{
		Version:  FormatVersion,
		Reason:   reason,
		File:     file,
		FileID:   w.fileID,
		Size:     w.size,
		Digest:   hex.EncodeToString(w.digest.Sum(nil)),
		Seq:      w.seq + 1,
		PrevMAC:  w.prevMAC,
		SealedAt: w.cfg.Now().UTC().Format(time.RFC3339Nano),
	}, nil
}

// appendRecordLocked signs pl, appends it to the manifest and advances the
// chain state.
func (w *Writer) appendRecordLocked(pl Payload) error {
	canonical, err := json.Marshal(pl)
	if err != nil {
		return fmt.Errorf("logintegrity: marshal seal payload: %w", err)
	}
	input := make([]byte, 0, len(Domain)+1+len(canonical))
	input = append(input, Domain...)
	input = append(input, '\n')
	input = append(input, canonical...)
	mac, keyVersion, err := w.cfg.Signer(input)
	if err != nil {
		return fmt.Errorf("logintegrity: sign seal: %w", err)
	}
	rec := Record{
		Payload:    pl,
		KeyVersion: keyVersion,
		MAC:        hex.EncodeToString(mac),
	}
	line, err := json.Marshal(rec)
	if err != nil {
		return fmt.Errorf("logintegrity: marshal seal record: %w", err)
	}
	line = append(line, '\n')
	if _, err := w.manifest.Write(line); err != nil {
		return fmt.Errorf("logintegrity: append manifest: %w", err)
	}
	w.seq++
	w.prevMAC = rec.MAC
	if err := w.manifest.Sync(); err != nil {
		return fmt.Errorf("logintegrity: sync manifest: %w", err)
	}
	return nil
}

func (w *Writer) report(err error) {
	if w.cfg.OnError != nil {
		w.cfg.OnError(err)
	}
}

// ReadManifest reads a seal manifest. A truncated final line is tolerated so a
// crash during append does not hide the records that were fully written.
func ReadManifest(path string) ([]Record, error) {
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	defer f.Close()
	records, _, err := readManifest(f)
	return records, err
}

// readManifest scans f from the beginning and returns the records and the byte
// offset just after the last complete record. It does not close f.
//
// A complete line always ends with a newline because the writer appends the
// newline together with the record and syncs it. A trailing line without a
// newline is therefore crash residue: it is not returned and validEnd stops
// before it, so the caller can truncate it before the next append.
func readManifest(f *os.File) ([]Record, int64, error) {
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return nil, 0, err
	}
	reader := bufio.NewReader(f)
	var records []Record
	var parseErr error
	var offset, validEnd int64
	for {
		line, readErr := reader.ReadBytes('\n')
		if len(line) > 0 {
			offset += int64(len(line))
			complete := line[len(line)-1] == '\n'
			if complete {
				trimmed := bytes.TrimSpace(line)
				if len(trimmed) == 0 {
					validEnd = offset
				} else {
					var rec Record
					if err := json.Unmarshal(trimmed, &rec); err != nil {
						// Do not return here: an invalid trailing line may be
						// crash residue after the last valid record. It is
						// reported only if no complete record remains or if a
						// valid record follows it, which means the corruption
						// sits in the middle of the manifest.
						parseErr = err
					} else {
						if parseErr != nil {
							return records, validEnd, fmt.Errorf("logintegrity: corrupt manifest before record %d: %w", rec.Seq, parseErr)
						}
						records = append(records, rec)
						validEnd = offset
					}
				}
			}
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return records, validEnd, readErr
		}
	}
	if parseErr != nil && len(records) == 0 {
		return nil, 0, fmt.Errorf("logintegrity: parse manifest: %w", parseErr)
	}
	return records, validEnd, nil
}

// verifyMAC checks the record against signer. The returned error has no
// "logintegrity:" prefix or file/record context so callers can add exactly one
// layer of context; the messages are shown to users when a log fails
// verification.
func (r Record) verifyMAC(signer Signer) error {
	if r.Version != FormatVersion {
		return fmt.Errorf("unsupported version %d", r.Version)
	}
	canonical, err := json.Marshal(r.Payload)
	if err != nil {
		return fmt.Errorf("marshal payload: %w", err)
	}
	input := make([]byte, 0, len(Domain)+1+len(canonical))
	input = append(input, Domain...)
	input = append(input, '\n')
	input = append(input, canonical...)
	mac, keyVersion, err := signer(input)
	if err != nil {
		return fmt.Errorf("verify signer: %w", err)
	}
	if keyVersion != r.KeyVersion {
		return fmt.Errorf("record uses key version %d, signer has %d", r.KeyVersion, keyVersion)
	}
	want, err := hex.DecodeString(r.MAC)
	if err != nil {
		return fmt.Errorf("decode mac: %w", err)
	}
	if subtle.ConstantTimeCompare(mac, want) != 1 {
		return errors.New("mac mismatch")
	}
	return nil
}

// VerifyManifest checks the record chain and every record's MAC without
// reading the log files. Use it when some sealed files may no longer exist.
// The chain may start at any sequence number after compaction.
func VerifyManifest(records []Record, signer Signer) error {
	if err := verifyChain(records); err != nil {
		return err
	}
	for i := range records {
		if err := records[i].verifyMAC(signer); err != nil {
			return fmt.Errorf("logintegrity: record %d: %w", records[i].Seq, err)
		}
	}
	return nil
}

// FileVerifyOptions selects the seal that is expected to cover path.
type FileVerifyOptions struct {
	// RotateTime is the rotation timestamp embedded in a rotated file name.
	// It is zero for the active file.
	RotateTime time.Time
	// StartTime is the creation time of the log file, usually the timestamp of
	// its first line. Only seals written at or after it are considered.
	StartTime time.Time
}

// FileVerifyResult describes the outcome of VerifyFile. Seq, SealedSize,
// SealedAt, WindowRecords and FileSize are filled in whenever they are known,
// including when verification fails, so callers can report what was expected.
type FileVerifyResult struct {
	// Verified is true when a seal matched the file content.
	Verified bool
	// Seq is the sequence number of the selected seal.
	Seq uint64
	// SealedSize is the number of bytes covered by the selected seal.
	SealedSize int64
	// SealedAt is the RFC3339Nano timestamp of the selected seal.
	SealedAt string
	// WindowRecords is the number of seals inside the selected window.
	WindowRecords int
	// FileSize is the total uncompressed size of the log file.
	FileSize int64
}

// VerifyFile checks one log file against the seals that can cover it. records
// must be the full manifest. When RotateTime is zero the file is active and may
// legitimately have an unsealed tail; otherwise the file is a rotated one.
//
// A file is bound to its seal by content, not by time: the seal selected for a
// rotated file is the one whose size equals the file size and whose digest
// matches the file. This matters because zap timestamps an entry before the
// writer sees it, so the rotation seal of a file can be written after the first
// line of the next file. Timestamps are only used to bound the fallback search
// for files whose last seal covers a prefix (the active file or a crash tail).
func VerifyFile(path string, records []Record, signer Signer, opts FileVerifyOptions) (FileVerifyResult, error) {
	if signer == nil {
		return FileVerifyResult{}, errors.New("logintegrity: signer is required")
	}
	if err := verifyChain(records); err != nil {
		return FileVerifyResult{}, err
	}
	fileSize, digest, err := fileDigest(path, -1)
	if err != nil {
		return FileVerifyResult{}, err
	}
	fileDigestHex := hex.EncodeToString(digest)
	res := FileVerifyResult{FileSize: fileSize}
	windowCount, err := countWindow(records, opts)
	if err != nil {
		return FileVerifyResult{}, err
	}
	res.WindowRecords = windowCount
	base := filepath.Base(path)

	// Prefer seals that name this file. A rotation seal names the file it
	// sealed, and checkpoints/close name the active file, so this binds a seal
	// to a file without relying on timestamps.
	if rec, ok := rotationSeal(records, base); ok {
		fillResult(&res, rec)
		if rec.Size > fileSize {
			return res, fmt.Errorf("logintegrity: %s has %d bytes, seal covers %d", path, fileSize, rec.Size)
		}
		if rec.Size < fileSize {
			return res, fmt.Errorf("logintegrity: %s has %d bytes but its final seal covers %d: content was appended after rotation", path, fileSize, rec.Size)
		}
		if rec.Digest != fileDigestHex {
			return res, fmt.Errorf("logintegrity: %s: digest mismatch", path)
		}
		if err := rec.verifyMAC(signer); err != nil {
			return res, fmt.Errorf("logintegrity: %s: %w", path, err)
		}
		res.Verified = true
		return res, nil
	}
	if rec, ok := activeSeal(records, base, fileSize, opts); ok {
		fillResult(&res, rec)
		if rec.Size > fileSize {
			return res, fmt.Errorf("logintegrity: %s has %d bytes, seal covers %d", path, fileSize, rec.Size)
		}
		if !matchesPrefix(path, rec, nil) {
			return res, fmt.Errorf("logintegrity: %s: digest mismatch", path)
		}
		if err := rec.verifyMAC(signer); err != nil {
			return res, fmt.Errorf("logintegrity: %s: %w", path, err)
		}
		res.Verified = true
		return res, nil
	}

	// A record whose sealed size equals the file size and whose digest matches
	// describes exactly this file. Normally that is the rotation seal of a
	// rotated file, but it also matches the active file when the last write
	// happened to end on a checkpoint. Newest first so the latest seal wins.
	for i := len(records) - 1; i >= 0; i-- {
		rec := records[i]
		if rec.Size != fileSize {
			continue
		}
		if rec.Digest != fileDigestHex {
			inside, err := inWindow(rec, opts)
			if err != nil {
				return FileVerifyResult{}, err
			}
			if inside {
				fillResult(&res, rec)
				return res, fmt.Errorf("logintegrity: %s: digest mismatch", path)
			}
			continue
		}
		if err := rec.verifyMAC(signer); err != nil {
			fillResult(&res, rec)
			return res, fmt.Errorf("logintegrity: %s: %w", path, err)
		}
		fillResult(&res, rec)
		res.Verified = true
		return res, nil
	}

	// A rotated file must not grow after its final seal: the rotation seal
	// covers the whole file, so extra bytes are injected content, not a crash
	// tail. The prefix still matches, which binds the seal to this file.
	for i := len(records) - 1; i >= 0; i-- {
		rec := records[i]
		if rec.Reason != ReasonRotate || rec.Size < 0 || rec.Size >= fileSize {
			continue
		}
		if !matchesPrefix(path, rec, nil) {
			continue
		}
		fillResult(&res, rec)
		return res, fmt.Errorf("logintegrity: %s has %d bytes but its final seal covers %d: content was appended after rotation", path, fileSize, rec.Size)
	}

	// Fallback for a file whose last seal only covers a prefix: the active file
	// before its next checkpoint, or a file that was rotated after a crash.
	// Restrict to the file's timestamp window so a seal from a neighbouring
	// file is not mistaken for coverage.
	cache := make(map[int64]string)
	for i := len(records) - 1; i >= 0; i-- {
		rec := records[i]
		if rec.Size < 0 || rec.Size > fileSize {
			continue
		}
		inside, err := inWindow(rec, opts)
		if err != nil {
			return FileVerifyResult{}, err
		}
		if !inside {
			continue
		}
		if !matchesPrefix(path, rec, cache) {
			continue
		}
		if err := rec.verifyMAC(signer); err != nil {
			fillResult(&res, rec)
			return res, fmt.Errorf("logintegrity: %s: %w", path, err)
		}
		fillResult(&res, rec)
		res.Verified = true
		return res, nil
	}

	// No seal matches. If a seal in the window expects more bytes than the file
	// has, the file was truncated after being sealed.
	for i := len(records) - 1; i >= 0; i-- {
		rec := records[i]
		if rec.Size <= fileSize {
			continue
		}
		inside, err := inWindow(rec, opts)
		if err != nil {
			return FileVerifyResult{}, err
		}
		if !inside {
			continue
		}
		fillResult(&res, rec)
		return res, fmt.Errorf("logintegrity: %s has %d bytes, seal covers %d", path, fileSize, rec.Size)
	}
	return res, nil
}

// rotationSeal returns the rotation seal that names the file, newest first.
func rotationSeal(records []Record, base string) (Record, bool) {
	for i := len(records) - 1; i >= 0; i-- {
		rec := records[i]
		if rec.Reason == ReasonRotate && rec.File == base {
			return rec, true
		}
	}
	return Record{}, false
}

// activeSeal returns the newest checkpoint or close seal that names the active
// file and fits within fileSize. It returns as soon as such a seal is found.
// The newest seal is not always returned: when it is larger than the file, the
// file was truncated after that seal was written, so older seals inside the
// window are still worth checking for one that covers the surviving bytes.
// Falling back to the newest seal when none fits lets the caller report the
// truncation with the seal that should have covered the file.
//
// The timestamp window matters here: a previous process may have sealed a file
// with the same base name before it was rotated away at startup, and those
// records must not be applied to the new active file.
func activeSeal(records []Record, base string, fileSize int64, opts FileVerifyOptions) (Record, bool) {
	var newest Record
	found := false
	for i := len(records) - 1; i >= 0; i-- {
		rec := records[i]
		if rec.Reason == ReasonRotate || rec.File != base {
			continue
		}
		inside, err := inWindow(rec, opts)
		if err != nil || !inside {
			continue
		}
		// Remember the newest seal first: if no seal fits the file, the caller
		// still needs it to report the truncation. Keep scanning while it does
		// not fit in case an older seal covers the bytes that remain.
		if !found {
			newest = rec
			found = true
		}
		if rec.Size <= fileSize {
			return rec, true
		}
	}
	return newest, found
}

func fillResult(res *FileVerifyResult, rec Record) {
	res.Seq = rec.Seq
	res.SealedSize = rec.Size
	res.SealedAt = rec.SealedAt
}

// matchesPrefix reports whether the first rec.Size bytes of path digest to the
// record digest. cache avoids re-hashing the same prefix size.
func matchesPrefix(path string, rec Record, cache map[int64]string) bool {
	if rec.Size < 0 {
		return false
	}
	got, ok := cache[rec.Size]
	if !ok {
		_, digest, err := fileDigest(path, rec.Size)
		if err != nil {
			return false
		}
		got = hex.EncodeToString(digest)
		if cache != nil {
			cache[rec.Size] = got
		}
	}
	return got == rec.Digest
}

func inWindow(rec Record, opts FileVerifyOptions) (bool, error) {
	sealedAt, err := time.Parse(time.RFC3339Nano, rec.SealedAt)
	if err != nil {
		return false, fmt.Errorf("logintegrity: parse record %d sealed_at: %w", rec.Seq, err)
	}
	if !opts.StartTime.IsZero() && sealedAt.Before(opts.StartTime) {
		return false, nil
	}
	if !opts.RotateTime.IsZero() && sealedAt.After(opts.RotateTime) {
		return false, nil
	}
	return true, nil
}

func countWindow(records []Record, opts FileVerifyOptions) (int, error) {
	n := 0
	for i := range records {
		inside, err := inWindow(records[i], opts)
		if err != nil {
			return 0, err
		}
		if inside {
			n++
		}
	}
	return n, nil
}

// fileDigest hashes path. A negative limit hashes the whole file; otherwise it
// hashes at most limit bytes.
func fileDigest(path string, limit int64) (int64, []byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, nil, err
	}
	defer f.Close()
	var reader io.Reader = f
	if limit >= 0 {
		reader = io.LimitReader(reader, limit)
	}
	h := sm3.New()
	n, err := io.Copy(h, reader)
	if err != nil {
		return n, nil, fmt.Errorf("logintegrity: hash %s: %w", path, err)
	}
	return n, h.Sum(nil), nil
}

// verifyChain checks sequence numbers and previous-MAC links. The first record
// may have any sequence number: compaction drops the oldest file's seals, so the
// remaining chain starts in the middle. Its prev_mac is kept as an anchor but
// cannot be checked here, which is the same trust boundary as a missing
// external anchor.
func verifyChain(records []Record) error {
	if len(records) == 0 {
		return nil
	}
	if records[0].Seq == 0 {
		return errors.New("logintegrity: record has sequence 0")
	}
	for i := 1; i < len(records); i++ {
		if records[i].Seq != records[i-1].Seq+1 {
			return fmt.Errorf("logintegrity: record %d has sequence %d", i+1, records[i].Seq)
		}
		if records[i].PrevMAC != records[i-1].MAC {
			return fmt.Errorf("logintegrity: record %d prev_mac does not match previous record", i+1)
		}
	}
	return nil
}
