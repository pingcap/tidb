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

// Package logcrypt encrypts log files with the crypto card.
//
// A file starts with Magic followed by one IV, and then holds the SM4-CBC
// ciphertext of the bytes the caller wrote. Nothing is authenticated here: the
// logintegrity package already seals the file bytes with HMAC-SM3 and detects
// any change, so this layer only keeps the content unreadable.
//
// The IV is written once per file and the ciphertext is a chain across the whole
// file, so a file can only be read sequentially from its beginning. Writes are
// passed through in whole SM4 blocks so the ciphertext stays block aligned: a
// seal taken at a block boundary covers a whole number of blocks. At most one
// partial block is buffered inside the writer.
package logcrypt

import (
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/util/logutil"
	pkdb_smcrypto "github.com/pingcap/tidb/pkg/util/pkdb_smcrypto"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

// Magic identifies an encrypted log file.
const Magic = "TIDBAUD1"

// BlockSize is the SM4 block and per-file IV size.
const BlockSize = pkdb_smcrypto.SM4BlockSize

// headerSize is Magic followed by the IV.
const headerSize = len(Magic) + BlockSize

// Writer encrypts the bytes it receives. It implements zapcore.WriteSyncer.
type Writer struct {
	mu sync.Mutex
	// out receives the encrypted bytes.
	out io.Writer
	iv  []byte
	// lastBlock is the ciphertext of the last block written, which CBC needs as
	// the IV of the next one.
	lastBlock []byte
	// encrypt encrypts whole blocks in CBC from iv. It is the crypto card in
	// production; a test builds a Writer with a key of its own so the framing can
	// be covered without a card.
	encrypt func(iv, data []byte) ([]byte, error)
	// headerWritten records that the file already holds its header.
	headerWritten bool
	buf           []byte
	closed        bool
}

var _ zapcore.WriteSyncer = (*Writer)(nil)

// NewWriter creates a writer that encrypts with the crypto card. The first
// Write of a file emits the header, so the header always starts a freshly
// created or rotated file.
func NewWriter(out io.Writer) (*Writer, error) {
	// The card needs its key created before the first byte is encrypted. Doing it
	// here, once, keeps the card out of the write path and reports a missing key
	// before the file is created instead of leaving a file that cannot be read.
	keyIndex := config.GetGlobalConfig().Security.SMCrypto.FisecCryptoCard.AuditLogKeyIndex
	if err := pkdb_smcrypto.EnsureSM4Key(keyIndex); err != nil {
		return nil, fmt.Errorf("logcrypt: prepare SM4 key: %w", err)
	}
	return NewWriterWith(out, func(iv, data []byte) ([]byte, error) {
		return pkdb_smcrypto.EncryptSM4CBC(keyIndex, iv, data)
	}), nil
}

// NewWriterWith is NewWriter with an explicit CBC encryption function.
func NewWriterWith(out io.Writer, encrypt func(iv, data []byte) ([]byte, error)) *Writer {
	return &Writer{out: out, encrypt: encrypt}
}

// Write implements io.Writer. It reports the whole input as written even when
// the encryption fails: the bytes stay buffered, an audit record is never
// dropped, and the next Write, Flush or rotation retries them.
func (w *Writer) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return 0, os.ErrClosed
	}
	w.buf = append(w.buf, p...)
	w.emitLocked()
	return len(p), nil
}

// emitLocked encrypts and writes the whole blocks in the buffer, keeping the
// partial tail.
func (w *Writer) emitLocked() {
	whole := len(w.buf) - len(w.buf)%pkdb_smcrypto.SM4BlockSize
	if whole < pkdb_smcrypto.SM4BlockSize {
		return
	}
	if err := w.writeLocked(w.buf[:whole]); err != nil {
		// Keep the whole buffer, including the blocks that were not written
		// yet, so they are retried later instead of being lost.
		w.report(err)
		return
	}
	w.buf = append([]byte(nil), w.buf[whole:]...)
}

// startFileLocked gives the file its IV, which the first write of a file does
// before anything is encrypted under it.
func (w *Writer) startFileLocked() error {
	if w.iv != nil {
		return nil
	}
	iv, err := newFileIV()
	if err != nil {
		return err
	}
	w.iv = iv
	return nil
}

// newFileIV returns the IV that starts a file. It is random and never reused,
// so two files encrypted with the same key do not share a keystream.
func newFileIV() ([]byte, error) {
	iv := make([]byte, BlockSize)
	if _, err := rand.Read(iv); err != nil {
		return nil, fmt.Errorf("logcrypt: generate IV: %w", err)
	}
	return iv, nil
}

func (w *Writer) writeLocked(p []byte) error {
	// The IV is created by the first write that carries bytes, so an empty write
	// leaves the file exactly as it was.
	if len(p) == 0 {
		return nil
	}
	if err := w.startFileLocked(); err != nil {
		return err
	}
	// The card keeps no state between calls, but CBC only mixes a block with the
	// one before it, so the ciphertext of the previous block is the whole input
	// it needs besides the new bytes.
	//
	// The chain is committed only once the bytes reached the file: a write the
	// output rejected leaves the buffer to be retried, and a retry must chain
	// from the same block as the first attempt, or every block after it would
	// decrypt to noise.
	iv := w.iv
	if w.lastBlock != nil {
		iv = w.lastBlock
	}
	out, err := w.encrypt(iv, p)
	if err != nil {
		return err
	}
	if err = w.writeOutLocked(out); err != nil {
		return err
	}
	w.lastBlock = out[len(out)-pkdb_smcrypto.SM4BlockSize:]
	return nil
}

// writeOutLocked writes the ciphertext of a block, with the header when the file
// does not hold one yet.
func (w *Writer) writeOutLocked(out []byte) error {
	if w.headerWritten {
		// The file already holds its header.
		if _, err := w.out.Write(out); err != nil {
			return err
		}
		return nil
	}
	// The header travels with the first ciphertext block, so a file cannot keep
	// a header without any content.
	block := make([]byte, 0, headerSize+len(out))
	block = w.appendHeaderBytes(block)
	if _, err := w.out.Write(append(block, out...)); err != nil {
		return err
	}
	w.headerWritten = true
	return nil
}

// appendHeaderBytes appends the file header, the magic and the file IV, to dst.
func (w *Writer) appendHeaderBytes(dst []byte) []byte {
	dst = append(dst, Magic...)
	return append(dst, w.iv...)
}

// writeHeaderLocked writes the header of a file that does not hold one yet, so
// the reader recognizes the file as encrypted. It is called once, before the
// first block of content, and returns at once when the header is already there.
func (w *Writer) writeHeaderLocked() error {
	if w.headerWritten {
		return nil
	}
	if err := w.startFileLocked(); err != nil {
		return err
	}
	if _, err := w.out.Write(w.appendHeaderBytes(nil)); err != nil {
		return err
	}
	w.headerWritten = true
	return nil
}

// Flush encrypts and writes the buffered partial block, padded with zeros, and
// reports how many bytes of it carry real content. The padding is part of the
// ciphertext, so the file size stays a whole number of blocks and a seal taken
// after a flush covers the tail. The padding stays on disk: the block it is in
// also holds content, and cutting it off would leave a short final block that no
// cipher of this package can decrypt.
//
// Flush belongs to the lifetime of one file and only to it: it writes the tail
// of the file it was called for, so calling it on a file that is not about to be
// rotated or closed leaves padding in the middle of a file that keeps growing,
// and the reader cannot tell it from content. The callers that rotate and close
// are the only ones that may call it.
func (w *Writer) Flush() (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.flushLocked()
}

func (w *Writer) flushLocked() (int, error) {
	// A file with no content stays empty: the header names an encrypted file, and
	// an empty file holds nothing to name. A checkpoint can flush a file before
	// its first record reaches it, and writing the header then would leave those
	// bytes in a file that has no content to carry them.
	if len(w.buf) == 0 {
		return 0, nil
	}
	// A file that holds content gets its header with the first block.
	if err := w.writeHeaderLocked(); err != nil {
		return 0, err
	}
	// A write that failed leaves its whole blocks in the buffer: write all of
	// them, not only the first one, or the rest is dropped with the buffer. The
	// buffer is handed over as it stands, without a copy of its whole blocks; the
	// padding of the tail is the only bytes built here.
	pending := len(w.buf)
	tail := pending % pkdb_smcrypto.SM4BlockSize
	whole := pending - tail
	if whole > 0 {
		if err := w.writeLocked(w.buf[:whole]); err != nil {
			return 0, err
		}
	}
	if tail > 0 {
		// The tail chains from the last block written, which writeLocked has just
		// committed, so the padded block continues the same chain the whole
		// blocks started.
		block := make([]byte, pkdb_smcrypto.SM4BlockSize)
		copy(block, w.buf[whole:])
		if err := w.writeLocked(block); err != nil {
			return 0, err
		}
	}
	w.buf = nil
	return tail, nil
}

// Rotate flushes the buffered block and makes the next Write start a new file
// with a new IV. The caller rotates the output file itself and must flush before
// doing so, so that the last block is written under the old IV.
func (w *Writer) Rotate() (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return 0, os.ErrClosed
	}
	n, err := w.flushLocked()
	// The next file chains from its own first block and gets an IV. The IV goes
	// even when the flush failed: the caller rotates the file anyway, and the
	// bytes that could not be written stay buffered for the new file. Keeping
	// the IV would encrypt them under the IV of the file that is rotated away,
	// which no reader can decrypt.
	w.iv = nil
	w.headerWritten = false
	w.lastBlock = nil
	return n, err
}

// Close flushes the buffered block. The output is not closed.
func (w *Writer) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil
	}
	_, err := w.flushLocked()
	w.closed = true
	return err
}

// Sync implements zapcore.WriteSyncer. It only syncs the output: a partial block
// stays buffered so the ciphertext never ends in a short block.
func (w *Writer) Sync() error {
	if s, ok := w.out.(zapcore.WriteSyncer); ok {
		return s.Sync()
	}
	return nil
}

func (w *Writer) report(err error) {
	logutil.BgLogger().Error("Fail to encrypt audit log", zap.Error(err))
}

// IsEncrypted reports whether the file at path starts with Magic. A missing file
// is not encrypted, and neither is an empty one: the writer gives the header to
// the first block of content, so a file with no content holds no header and
// reports false here. A reader that gets false reads the file as it stands, and
// a file with no content reads as nothing, which is what it holds.
func IsEncrypted(path string) (bool, error) {
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return false, nil
		}
		return false, err
	}
	defer f.Close()
	magic := make([]byte, len(Magic))
	if _, err = io.ReadFull(f, magic); err != nil {
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			return false, nil
		}
		return false, err
	}
	return string(magic) == Magic, nil
}

// NewReader consumes the header of src and returns a reader that decrypts the
// rest of it with the crypto card key at keyIndex. src is read sequentially from
// its current position.
func NewReader(src io.Reader, keyIndex uint32) (io.Reader, error) {
	return NewReaderWith(src, func(iv, data []byte) ([]byte, error) {
		return pkdb_smcrypto.DecryptSM4CBC(keyIndex, iv, data)
	})
}

// NewReaderWith is NewReader with an explicit decrypt function.
//
// src must hold a header, so an empty file is not a source: the writer gives the
// header to the first block of content, which makes a file with no content
// report false from IsEncrypted. A caller that reads every file the way
// IsEncrypted reports it therefore never hands an empty file here, and the error
// this returns for one is a caller that skipped that check, not a file it should
// read as nothing.
//
// decrypt is given the ciphertext from the start of the file up to the block the
// reader wants, and it must decrypt it at that position. This is a contract and
// not an accident of the card: the card holds no state between calls, so it gets
// the chaining value of a block only from the buffer it decrypts, and a block
// can therefore never be decrypted on its own. A cipher that takes the position
// of the buffer as an argument, like the card does, reads the block it wants
// from the tail of what it is handed. Random access would need a seek to a block
// boundary plus a way to obtain that chaining value, which the card does not
// offer.
func NewReaderWith(src io.Reader, decrypt func(iv, data []byte) ([]byte, error)) (io.Reader, error) {
	header := make([]byte, headerSize)
	if _, err := io.ReadFull(src, header); err != nil {
		return nil, fmt.Errorf("logcrypt: read header: %w", err)
	}
	if string(header[:len(Magic)]) != Magic {
		return nil, errors.New("logcrypt: not an encrypted log file")
	}
	return &blockReader{src: src, decrypt: decrypt, iv: header[len(Magic):]}, nil
}

// blockReader decrypts whole blocks of src.
type blockReader struct {
	src     io.Reader
	decrypt func(iv, data []byte) ([]byte, error)
	// iv is the chaining value of the next block: the file IV before the first
	// block, and the last ciphertext block after it.
	iv      []byte
	pending []byte
	err     error
}

func (b *blockReader) Read(p []byte) (int, error) {
	if len(b.pending) == 0 {
		if b.err != nil {
			return 0, b.err
		}
		n, err := b.fill(len(p))
		if err != nil {
			return n, err
		}
	}
	n := copy(p, b.pending)
	b.pending = b.pending[n:]
	return n, nil
}

// fill reads at least one whole block from src and decrypts every whole block it
// got, which is as many blocks as p needs: the cipher takes a run of blocks in
// one call, so a caller that asks for a large p is served in one call as well.
func (b *blockReader) fill(size int) (int, error) {
	blockSize := pkdb_smcrypto.SM4BlockSize
	want := (size + blockSize - 1) / blockSize
	if want < 1 {
		want = 1
	}
	buf := make([]byte, want*blockSize)
	n, err := io.ReadFull(b.src, buf)
	if err == io.ErrUnexpectedEOF {
		// The writer gives every file a whole number of blocks, so a file that
		// ends inside a block was cut short after it was written. Reading on
		// gains nothing: the block is the unit of the cipher, and the bytes that
		// are there are all that is left of it. They are decrypted rather than
		// dropped, which is what the caller sees of a truncated file.
		err = io.EOF
	}
	if n == 0 {
		// io.ReadFull reports EOF, and only EOF, when it read nothing: it turns
		// EOF into ErrUnexpectedEOF for a partial read alone.
		b.err = io.EOF
		return 0, b.err
	}
	plain, decErr := b.decryptBlocks(buf[:n])
	if decErr != nil {
		return 0, decErr
	}
	b.pending = plain
	b.err = err
	return len(plain), nil
}

// decryptBlocks decrypts the run of blocks at the current offset and returns one
// plaintext byte for each ciphertext byte it was given. It also moves the reader
// on by the run: the ciphertext of the last block it decrypts becomes the
// chaining value of the next call.
//
// The chaining value is what CBC needs and all it needs. A file of three blocks
// is read as: decrypt the first with the file IV, decrypt the second with the
// ciphertext of the first, decrypt the third with the ciphertext of the second.
// No call needs a block older than the one in front of its own, so the reader
// carries one block between calls instead of the file. A call that hands in
// several blocks leaves the same state as one call per block, at one call to the
// cipher instead of several.
func (b *blockReader) decryptBlocks(blocks []byte) ([]byte, error) {
	plain, err := b.decrypt(b.iv, blocks)
	if err != nil {
		return nil, err
	}
	if len(plain) < len(blocks) {
		return nil, fmt.Errorf("logcrypt: decrypt %d bytes, want %d", len(plain), len(blocks))
	}
	if last := len(blocks) - pkdb_smcrypto.SM4BlockSize; last >= 0 {
		// The file IV is kept as it is until the first block arrives, so a reader
		// that never reaches a block still holds the IV of the file.
		b.iv = append(b.iv[:0], blocks[last:]...)
	}
	return plain[:len(blocks)], nil
}
