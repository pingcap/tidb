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
//
// The manifest alone decides what a reader must verify: every file a seal names
// must exist and match that seal, and a file no seal covers is rejected. The
// chain has no anchor at its head, so dropping leading records verifies fine;
// what catches it is that the files they sealed are then uncovered. A writer
// that starts on a directory another writer left behind gives those bytes a
// final seal first, so a normal stop, a crash or a restart never leaves a
// legitimate file uncovered. See Writer.adoptLeftoversLocked.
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
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/pingcap/tidb/pkg/util/pkdb_smcrypto"
	smsoft "github.com/pingcap/tidb/pkg/util/pkdb_smsoft"
	"go.uber.org/zap/zapcore"
)

const (
	// FormatVersion is the version of the manifest record format.
	FormatVersion = 1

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
	// ManifestPath is the append-only seal manifest. It is created with the
	// first seal, so a directory that never held one is left alone.
	ManifestPath string
	// Output receives the log bytes.
	Output io.Writer
	// Sync flushes the active log file. It is called before a seal is written
	// so the recorded digest only describes durable bytes.
	Sync func() error
	// Rotate rotates the active log file. The Writer calls it after sealing,
	// and once before the first seal when the active file holds bytes of a
	// previous writer, so that every file is sealed from its first byte.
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
	// OnAdopt reports a file, or unsealed bytes at the end of one, that was
	// sealed as found because a previous writer left it without a final seal.
	OnAdopt func(file string, unsealed int64)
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
	// ReasonAdopt seals, as found, bytes that a previous writer left without
	// a final seal: the tail of a file that was rotated before its seal was
	// written, or a file that had no seal yet when the process stopped. No
	// seal protected those bytes while they were written, so a reader reports
	// them with a warning.
	ReasonAdopt Reason = "adopt"
)

// finalReasons are the reasons of a seal that names the file it describes and
// covers all of it: the file must exist and match the seal exactly.
var finalReasons = map[Reason]struct{}{ReasonRotate: {}, ReasonAdopt: {}}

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
	// adoptPending is set when the files a previous writer left behind could
	// not be sealed as found, for example because the signer was unavailable
	// at startup. The next seal retries.
	adoptPending bool
	// leftover is the name of the file that held the bytes of the previous
	// writer until this writer rotated it aside, or "" when there were none.
	leftover string
	// leftoverDone is set once the leftover has been sealed or rejected, so a
	// retry does not judge it again.
	leftoverDone bool
}

var _ zapcore.WriteSyncer = (*Writer)(nil)

// NewWriter creates a writer and continues the manifest of the log directory.
// The manifest file itself is created with the first seal.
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
	w := &Writer{cfg: cfg}
	if err := w.openManifest(); err != nil {
		return nil, err
	}
	if err := w.startFile(); err != nil {
		_ = w.closeManifest()
		return nil, err
	}
	return w, nil
}

// openManifest opens the manifest of a previous writer, when there is one,
// and continues its chain. A manifest that does not exist yet is not created
// here: the first seal does that.
func (w *Writer) openManifest() error {
	f, err := os.OpenFile(w.cfg.ManifestPath, os.O_RDWR|os.O_APPEND, 0o600)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("logintegrity: open manifest: %w", err)
	}
	records, validEnd, err := readManifest(f)
	if err != nil {
		_ = f.Close()
		return err
	}
	if st, statErr := f.Stat(); statErr == nil && st.Size() > validEnd {
		// A crash while appending leaves an incomplete record after validEnd.
		// Drop only that tail: every complete record was already returned, and
		// truncating here lets the next append start on a clean line without
		// losing any sealed record. The log file itself is not touched; the
		// unsealed tail is handled separately by verification.
		if err := f.Truncate(validEnd); err != nil {
			_ = f.Close()
			return fmt.Errorf("logintegrity: truncate partial manifest record: %w", err)
		}
	}
	w.manifest = f
	if len(records) > 0 {
		last := records[len(records)-1]
		w.seq = last.Seq
		w.prevMAC = last.MAC
	}
	return nil
}

// createManifest opens the manifest for appending, creating it and its
// directory. The caller holds w.mu.
func (w *Writer) createManifest() error {
	if err := os.MkdirAll(filepath.Dir(w.cfg.ManifestPath), 0o700); err != nil {
		return fmt.Errorf("logintegrity: create manifest directory: %w", err)
	}
	f, err := os.OpenFile(w.cfg.ManifestPath, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o600)
	if err != nil {
		return fmt.Errorf("logintegrity: open manifest: %w", err)
	}
	w.manifest = f
	return nil
}

func (w *Writer) closeManifest() error {
	if w.manifest == nil {
		return nil
	}
	err := w.manifest.Close()
	w.manifest = nil
	return err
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

// startFile begins a new active file when the writer starts: it moves the bytes
// of a previous writer to a file of their own, resets the digest, drops the
// seals of files that are gone and seals, as found, what the previous writer
// left without a final seal.
func (w *Writer) startFile() error {
	id, err := newFileID()
	if err != nil {
		return err
	}
	w.fileID = id
	w.digest = smsoft.NewSM3()
	w.size = 0
	if w.leftover, err = w.rotateLeftover(); err != nil {
		return err
	}
	if err := w.compactLocked(); err != nil {
		w.report(err)
	}
	if err := w.adoptLeftoversLocked(); err != nil {
		w.report(err)
		w.adoptPending = true
	}
	return nil
}

// rotateLeftover moves the bytes a previous writer left in the active file to
// a file of their own and returns its name, or "" when there were none.
func (w *Writer) rotateLeftover() (string, error) {
	st, err := os.Stat(w.cfg.LogPath)
	if os.IsNotExist(err) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	if st.Size() == 0 {
		return "", nil
	}
	return w.rotateFile()
}

// compactLocked drops the seals of log files that are no longer in the log
// directory.
//
// A group is identified by the file its final rotation or adoption seal names,
// never by counting files: a file that was removed by the retention policy is
// gone together with its group, while a file that disappeared in any other way
// keeps its group, so a reader reports it as missing. A group whose final seal
// is a checkpoint or the close seal of what was the active file names the
// active file and is kept; the writer that starts next gives that file a seal
// with its rotated name.
func (w *Writer) compactLocked() error {
	if w.manifest == nil {
		return nil
	}
	if _, err := w.manifest.Seek(0, io.SeekStart); err != nil {
		return fmt.Errorf("logintegrity: seek manifest: %w", err)
	}
	records, _, err := readManifest(w.manifest)
	if err != nil {
		return err
	}
	retained, err := w.retainedFileNames()
	if err != nil || retained == nil {
		// Without a listing nothing is known to be gone.
		return err
	}
	gone := make(map[string]struct{})
	for name, rec := range FinalSeals(records) {
		if _, ok := retained[name]; !ok {
			gone[rec.FileID] = struct{}{}
		}
	}
	if len(gone) == 0 {
		return nil
	}
	kept := make([]Record, 0, len(records))
	for _, rec := range records {
		if _, drop := gone[rec.FileID]; !drop {
			kept = append(kept, rec)
		}
	}
	if len(kept) == len(records) {
		return nil
	}
	return w.rewriteManifest(kept)
}

// FinalSeals returns, for every file that a rotation or adoption seal names,
// the newest seal that names it. These are the files the manifest promises:
// each must exist and match its seal.
func FinalSeals(records []Record) map[string]Record {
	final := make(map[string]Record)
	for _, rec := range records {
		if _, ok := finalReasons[rec.Reason]; !ok || rec.File == "" {
			continue
		}
		if last, ok := final[rec.File]; !ok || rec.Seq > last.Seq {
			final[rec.File] = rec
		}
	}
	return final
}

// UnsealedBytes returns how many bytes of the file an adoption seal describes
// were covered by no earlier seal of the same file: the bytes beyond the
// previous seal of that file, or the whole file when there is none.
func UnsealedBytes(records []Record, adopt Record) int64 {
	for i := len(records) - 1; i >= 0; i-- {
		if records[i].Seq != adopt.Seq {
			continue
		}
		for j := i - 1; j >= 0; j-- {
			if records[j].FileID != adopt.FileID {
				continue
			}
			return max(adopt.Size-records[j].Size, 0)
		}
	}
	return adopt.Size
}

// retainedFileNames lists the base names of the log files in the log
// directory, the active one included. A directory that does not exist yet
// yields no listing, and so does an empty LogPath.
func (w *Writer) retainedFileNames() (map[string]struct{}, error) {
	if w.cfg.LogPath == "" {
		return nil, nil
	}
	dir := filepath.Dir(w.cfg.LogPath)
	base := filepath.Base(w.cfg.LogPath)
	prefix := strings.TrimSuffix(base, filepath.Ext(base))
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	names := make(map[string]struct{}, len(entries))
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasPrefix(entry.Name(), prefix) {
			continue
		}
		names[entry.Name()] = struct{}{}
	}
	return names, nil
}

// adoptCand is a rotated file that no rotation or adoption seal names yet,
// with the newest seal whose digest matches a prefix of the file.
type adoptCand struct {
	name   string
	size   int64
	digest string
	match  Record
	found  bool
}

// adoptLeftoversLocked gives a final seal to the bytes that a previous writer
// left without one. It runs when a writer starts on a directory that already
// holds log files: after a restart, a crash or a change of the audit log
// configuration. Only files that no rotation or adoption seal names are looked
// at. The leftover is the file the active one was moved to when this writer
// started; its bytes are known to be what the previous writer left, while of
// any other file that can only be told from its content.
//
//   - A file that matches a checkpoint or the close seal of the active file
//     exactly gets a rotation seal with its name. This is the usual case after
//     a clean stop: the close seal named the active file, which is now the
//     leftover.
//   - A file that extends such a seal gets an adoption seal for the tail. The
//     process stopped between a checkpoint and its next seal, or between a
//     rotation and the rotation seal.
//   - The leftover that has no seal at all, written after the last rotation
//     and before the first checkpoint, gets an adoption seal for the whole
//     file.
//   - The leftover that contradicts the last seal, shorter than it or with
//     other bytes where it should match, is not sealed: it was cut or changed,
//     and a reader rejects it. The error is reported once.
//   - Any other file is left alone, and a reader rejects it: a copy of a sealed
//     file, or a file no seal ever covered.
//
// The returned error is for what could not be decided, such as a signer that
// is unavailable at startup; the caller retries at the next seal.
func (w *Writer) adoptLeftoversLocked() error {
	dir := filepath.Dir(w.cfg.LogPath)
	base := filepath.Base(w.cfg.LogPath)
	prefix := strings.TrimSuffix(base, filepath.Ext(base))
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	var records []Record
	if w.manifest != nil {
		if _, err := w.manifest.Seek(0, io.SeekStart); err != nil {
			return fmt.Errorf("logintegrity: seek manifest: %w", err)
		}
		records, _, err = readManifest(w.manifest)
		if err != nil {
			return err
		}
	}
	named := FinalSeals(records)
	sizes := make([]int64, 0, len(records))
	seen := make(map[int64]struct{}, len(records))
	for _, rec := range records {
		if rec.Size <= 0 {
			continue
		}
		if _, ok := seen[rec.Size]; ok {
			continue
		}
		seen[rec.Size] = struct{}{}
		sizes = append(sizes, rec.Size)
	}
	slices.Sort(sizes)

	cands := make([]adoptCand, 0, len(entries))
	for _, entry := range entries {
		name := entry.Name()
		if name == base || entry.IsDir() || !strings.HasPrefix(name, prefix) {
			continue
		}
		if _, ok := named[name]; ok {
			continue
		}
		c, err := matchSeal(filepath.Join(dir, name), records, sizes)
		if err != nil {
			// An unreadable file is left to the reader, which reports it.
			w.report(err)
			continue
		}
		if c.size == 0 {
			continue
		}
		c.name = name
		cands = append(cands, c)
	}

	// The last seal of the manifest, when it is a checkpoint or the close seal
	// of the active file, describes the leftover active file, unless another
	// unnamed file matches it: the process crashed between rotating that file
	// and writing its rotation seal.
	var last Record
	lastNamesActive := false
	if len(records) > 0 {
		last = records[len(records)-1]
		lastNamesActive = last.File == base && !isFinal(last)
	}
	lastOwned := ""
	// Two files that match the same seal are copies of one file. The product
	// writes a file once, so none of them is vouched for but the leftover, whose
	// rotation the caller saw.
	shares := make(map[uint64]int)
	for _, c := range cands {
		if !c.found {
			continue
		}
		shares[c.match.Seq]++
		if c.match.Seq == last.Seq {
			lastOwned = c.name
		}
	}

	var errs []error
	for _, c := range cands {
		leftover := c.name == w.leftover
		if leftover && w.leftoverDone {
			continue
		}
		// A file continues the active file when the seal it matches is a
		// checkpoint or the close seal of the active file. A file that matches
		// the seal of a rotated file is a copy of it, and is left alone.
		continues := c.found && c.match.File == base && !isFinal(c.match)
		switch {
		case continues && (leftover || shares[c.match.Seq] == 1) && (!leftover || !lastNamesActive || lastOwned != "" || c.match.Seq == last.Seq):
			if c.match.Size == c.size {
				err = w.appendSeal(ReasonRotate, c, c.match.FileID)
			} else {
				err = w.appendSeal(ReasonAdopt, c, c.match.FileID)
				w.adopted(c.name, c.size-c.match.Size)
			}
		case !leftover:
			continue
		case !c.found && (!lastNamesActive || lastOwned != ""):
			var id string
			if id, err = newFileID(); err != nil {
				break
			}
			err = w.appendSeal(ReasonAdopt, c, id)
			w.adopted(c.name, c.size)
		default:
			// The leftover contradicts the seal that should cover it.
			w.leftoverDone = true
			w.report(fmt.Errorf("logintegrity: %s does not match its last seal (seq %d covers %d bytes, the file has %d); it is left unsealed and audit log readers will reject it", filepath.Join(dir, c.name), last.Seq, last.Size, c.size))
			continue
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("logintegrity: seal %s as found: %w", filepath.Join(dir, c.name), err))
		}
	}
	return errors.Join(errs...)
}

func isFinal(rec Record) bool {
	_, ok := finalReasons[rec.Reason]
	return ok
}

// appendSeal writes a seal that describes the bytes of c, found on disk, as
// opposed to bytes this writer wrote.
func (w *Writer) appendSeal(reason Reason, c adoptCand, fileID string) error {
	return w.appendRecordLocked(Payload{
		Version:  FormatVersion,
		Reason:   reason,
		File:     c.name,
		FileID:   fileID,
		Size:     c.size,
		Digest:   c.digest,
		Seq:      w.seq + 1,
		PrevMAC:  w.prevMAC,
		SealedAt: w.cfg.Now().UTC().Format(time.RFC3339Nano),
	})
}

func (w *Writer) adopted(file string, unsealed int64) {
	if w.cfg.OnAdopt != nil {
		w.cfg.OnAdopt(file, unsealed)
	}
}

// matchSeal finds the newest seal whose digest matches a prefix of the file at
// path. The file is read once whatever the number of sizes.
func matchSeal(path string, records []Record, sizes []int64) (adoptCand, error) {
	digests, size, err := prefixDigests(path, sizes)
	if err != nil {
		return adoptCand{}, err
	}
	c := adoptCand{size: size, digest: digests[size]}
	for i := len(records) - 1; i >= 0; i-- {
		if got, ok := digests[records[i].Size]; ok && got == records[i].Digest {
			c.match = records[i]
			c.found = true
			break
		}
	}
	return c, nil
}

// prefixDigests hashes path from the start and returns the digest of its first
// n bytes for every size in sizes, which must be sorted, that is not larger
// than the file. The digest of everything read is stored under the number of
// bytes read, which is the file size unless the file changed while being read,
// so a caller that passes no sizes still gets the digest of the whole file.
func prefixDigests(path string, sizes []int64) (map[int64]string, int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, 0, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return nil, 0, fmt.Errorf("logintegrity: stat %s: %w", path, err)
	}
	digests := make(map[int64]string, len(sizes)+1)
	h := smsoft.NewSM3()
	buf := make([]byte, 64*1024)
	var offset int64
	var readErr error
	for _, size := range sizes {
		if size > st.Size() {
			break
		}
		for offset < size && readErr == nil {
			n, err := f.Read(buf[:min(int64(len(buf)), size-offset)])
			offset += int64(n)
			h.Write(buf[:n])
			readErr = err
		}
		if offset < size {
			// The file changed while it was read. Its size is not trusted
			// beyond this point.
			break
		}
		digests[size] = hex.EncodeToString(h.Sum(nil))
	}
	if readErr == nil {
		n, err := io.Copy(h, f)
		offset += n
		if err != nil {
			return nil, 0, fmt.Errorf("logintegrity: hash %s: %w", path, err)
		}
	}
	digests[offset] = hex.EncodeToString(h.Sum(nil))
	return digests, offset, nil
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
	if err := w.closeManifest(); err != nil && firstErr == nil {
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
	var pl *Payload
	if w.size > 0 {
		p, err := w.payloadLocked(ReasonRotate, "")
		if err != nil {
			return err
		}
		pl = &p
	}
	id, err := newFileID()
	if err != nil {
		return err
	}
	rotated, err := w.rotateFile()
	if err != nil {
		return err
	}
	w.fileID = id
	w.digest = smsoft.NewSM3()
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

// rotateFile rotates the active log file and returns the name of the file it
// was moved to, or "" when rotation gave it no new name.
func (w *Writer) rotateFile() (string, error) {
	if w.cfg.Rotate == nil {
		return "", errors.New("logintegrity: rotate function is required")
	}
	before := w.logFileNames()
	if err := w.cfg.Rotate(); err != nil {
		return "", fmt.Errorf("logintegrity: rotate log: %w", err)
	}
	return w.findRotatedFile(before), nil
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
	if w.adoptPending {
		// The files a previous writer left behind could not be sealed when
		// this writer started. Try again before every seal.
		if err := w.adoptLeftoversLocked(); err != nil {
			w.report(err)
		} else {
			w.adoptPending = false
		}
	}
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
	if w.manifest == nil {
		if err := w.createManifest(); err != nil {
			return err
		}
	}
	canonical, err := json.Marshal(pl)
	if err != nil {
		return fmt.Errorf("logintegrity: marshal seal payload: %w", err)
	}
	input := make([]byte, 0, len(smcrypto.DomainAuditLog)+1+len(canonical))
	input = append(input, smcrypto.DomainAuditLog...)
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
	input := make([]byte, 0, len(smcrypto.DomainAuditLog)+1+len(canonical))
	input = append(input, smcrypto.DomainAuditLog...)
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
//
// TODO: The cost grows with the number of records and every audit log query
// pays it, with one HMAC call on the crypto card per record (about 0.6 ms).
// With the default settings the manifest holds up to about 16000 records, so
// a query can spend about 9 s here. Either cache the verified prefix of the
// manifest across queries or drop superseded seals when compacting.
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

// VerifyFile checks one log file against the seals in records, which must be
// the whole manifest; their MACs are what VerifyManifest checks. A file is
// bound to its seals by name, never by time:
//
//   - A rotation or adoption seal names the file. It must match that seal
//     exactly.
//   - No seal names it, and the last record is a checkpoint or the close seal
//     of the active file. The active file must then start with the bytes that
//     seal covers, as the bytes after the last checkpoint are not sealed yet.
//     Any other file is covered only when it starts with them: it is being
//     rotated, or the process stopped between the rotation and its seal.
//   - Any other file is not covered. That is not an error here: whether it
//     may be read is for the caller to decide.
func VerifyFile(path string, records []Record) (bool, error) {
	if err := verifyChain(records); err != nil {
		return false, err
	}
	fileSize, digest, err := fileDigest(path, -1)
	if err != nil {
		return false, err
	}
	if rec, ok := finalSeal(records, filepath.Base(path)); ok {
		switch {
		case fileSize > rec.Size:
			return false, fmt.Errorf("logintegrity: %s has %d bytes, but seal seq %d covers %d: content was appended after the file was sealed", path, fileSize, rec.Seq, rec.Size)
		case fileSize < rec.Size:
			return false, fmt.Errorf("logintegrity: %s has %d bytes, but seal seq %d covers %d: bytes were removed after the seal was written", path, fileSize, rec.Seq, rec.Size)
		case hex.EncodeToString(digest) != rec.Digest:
			return false, fmt.Errorf("logintegrity: %s: digest mismatch", path)
		}
		return true, nil
	}
	if len(records) == 0 || isFinal(records[len(records)-1]) {
		return false, nil
	}
	last := records[len(records)-1]
	active := last.File == filepath.Base(path)
	if fileSize < last.Size {
		if active {
			return false, fmt.Errorf("logintegrity: %s has %d bytes, but seal seq %d covers %d: bytes were removed after the seal was written", path, fileSize, last.Seq, last.Size)
		}
		return false, nil
	}
	if fileSize != last.Size {
		if _, digest, err = fileDigest(path, last.Size); err != nil {
			return false, err
		}
	}
	if hex.EncodeToString(digest) != last.Digest {
		if active {
			return false, fmt.Errorf("logintegrity: %s: digest mismatch", path)
		}
		return false, nil
	}
	return true, nil
}

// finalSeal returns the newest rotation or adoption seal that names the file.
func finalSeal(records []Record, base string) (Record, bool) {
	for i := len(records) - 1; i >= 0; i-- {
		rec := records[i]
		if rec.File == base && isFinal(rec) {
			return rec, true
		}
	}
	return Record{}, false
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
	h := smsoft.NewSM3()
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
