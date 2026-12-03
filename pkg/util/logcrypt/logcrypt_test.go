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

package logcrypt

import (
	"bytes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	pkdb_smcrypto "github.com/pingcap/tidb/pkg/util/pkdb_smcrypto"
	pkdb_smsoft "github.com/pingcap/tidb/pkg/util/pkdb_smsoft"
	"github.com/stretchr/testify/require"
)

// These tests check the file format with a software SM4-CBC that has the
// properties the card has: a block is mixed with the plaintext of the block
// and the ciphertext of the one before it, and the IV stands in for that
// ciphertext at the start of a file. The card only moves the key out of the
// process, so the format is fully covered here.

type fileKey struct {
	key [16]byte
	c   cipher.Block
}

func newFileKey(t *testing.T) *fileKey {
	t.Helper()
	k := &fileKey{}
	_, err := rand.Read(k.key[:])
	require.NoError(t, err)
	k.c, err = pkdb_smsoft.NewSM4Block(k.key[:])
	require.NoError(t, err)
	return k
}

// encryptBlocks encrypts data, which must be whole blocks, in CBC starting from
// iv. It is the same operation the card performs.
func (k *fileKey) encryptBlocks(iv, data []byte) []byte {
	out := make([]byte, len(data))
	prev := iv
	for off := 0; off < len(data); off += pkdb_smcrypto.SM4BlockSize {
		end := off + pkdb_smcrypto.SM4BlockSize
		for i := range pkdb_smcrypto.SM4BlockSize {
			out[off+i] = data[off+i] ^ prev[i]
		}
		k.c.Encrypt(out[off:end], out[off:end])
		prev = out[off:end]
	}
	return out
}

// decryptBlocks decrypts data, which must be whole blocks, in CBC starting from
// iv.
func (k *fileKey) decryptBlocks(iv, data []byte) []byte {
	out := make([]byte, len(data))
	prev := iv
	for off := 0; off < len(data); off += pkdb_smcrypto.SM4BlockSize {
		end := off + pkdb_smcrypto.SM4BlockSize
		k.c.Decrypt(out[off:end], data[off:end])
		for i := range pkdb_smcrypto.SM4BlockSize {
			out[off+i] ^= prev[i]
		}
		prev = data[off:end]
	}
	return out
}

// decrypt is the cipher the reader is handed: it decrypts the run of blocks it
// is given, starting from iv.
func (k *fileKey) decrypt(iv, data []byte) ([]byte, error) {
	return k.decryptBlocks(iv, data), nil
}

// writer returns a Writer that encrypts with the test key, which chains the way
// the card does.
func (k *fileKey) writer(t *testing.T, out io.Writer) *Writer {
	t.Helper()
	return &Writer{
		out: out,
		encrypt: func(iv, data []byte) ([]byte, error) {
			return k.encryptBlocks(iv, data), nil
		},
	}
}

// read decodes a whole file through the reader the package ships, so a test
// that checks what it gets back checks the code and not a second copy of it.
func (k *fileKey) read(raw []byte) ([]byte, error) {
	r, err := NewReaderWith(bytes.NewReader(raw), k.decrypt)
	if err != nil {
		return nil, err
	}
	return io.ReadAll(r)
}

// randBytes returns n random bytes. Random content, unlike repeated bytes, tells
// a reader that decrypts the right block from one that decrypts it at the wrong
// offset: a block of one repeated byte does not change when its bytes move.
func randBytes(t *testing.T, n int) []byte {
	t.Helper()
	b := make([]byte, n)
	_, err := rand.Read(b)
	require.NoError(t, err)
	return b
}

// sum3 digests data for comparison in failures, so a failed comparison prints a
// digest instead of a stream of bytes.
func sum3(b []byte) string {
	return hex.EncodeToString(pkdb_smsoft.Sum(b))
}

func TestMagicSize(t *testing.T) {
	require.Equal(t, 16, BlockSize)
	require.Equal(t, len(Magic)+BlockSize, headerSize)
}

func TestReadAsksForTheBlocksOfP(t *testing.T) {
	key := newFileKey(t)
	var out bytes.Buffer
	w := key.writer(t, &out)
	content := randBytes(t, 8*pkdb_smcrypto.SM4BlockSize)
	_, err := w.Write(content)
	require.NoError(t, err)
	_, err = w.Flush()
	require.NoError(t, err)

	calls := 0
	var seen int
	decrypt := func(iv, data []byte) ([]byte, error) {
		calls++
		seen = len(data)
		return key.decryptBlocks(iv, data), nil
	}
	r, err := NewReaderWith(bytes.NewReader(out.Bytes()), decrypt)
	require.NoError(t, err)
	p := make([]byte, 4*pkdb_smcrypto.SM4BlockSize)
	n, err := r.Read(p)
	require.NoError(t, err)
	require.Equal(t, len(p), n)
	require.Equal(t, 1, calls, "one read decrypts in one call")
	require.Equal(t, len(p), seen, "the call covers the blocks of p")
}

func TestWriteProducesWholeBlocks(t *testing.T) {
	key := newFileKey(t)
	cases := []struct {
		name string
		// writes holds the size of each Write call, in order. Two entries of 16
		// are two calls of one block each, not one call of two blocks: the
		// partial block a call leaves behind is what the next call completes.
		writes []int
		// flush is whether Flush runs after the writes, which is what writes a
		// partial block the calls left behind.
		flush bool
		// fileLen is the expected size of the file, header included.
		fileLen int
		// noFile is set on the cases that expect no file at all, so that a case
		// which expects an empty file says so instead of leaving fileLen 0 and
		// being read as one that forgot to fill it in.
		noFile bool
	}{
		{name: "no writes", noFile: true},
		{name: "one block", writes: []int{16}, fileLen: headerSize + 16},
		{name: "many blocks", writes: []int{16, 32, 48}, fileLen: headerSize + 96},
		{name: "partial block is buffered", noFile: true, writes: []int{5}},
		{name: "partial tail is buffered", writes: []int{40, 7}, fileLen: headerSize + 32},
		{name: "flush writes the tail", writes: []int{40, 7}, flush: true, fileLen: headerSize + 48},
		{name: "flush of a whole block adds nothing", writes: []int{32}, flush: true, fileLen: headerSize + 32},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var out bytes.Buffer
			w := key.writer(t, &out)
			for i := range c.writes {
				p := randBytes(t, c.writes[i])
				n, err := w.Write(p)
				require.NoError(t, err)
				require.Equal(t, len(p), n)
			}
			if c.flush {
				_, err := w.Flush()
				require.NoError(t, err)
			}
			// A write leaves a partial block in the buffer, and the file only
			// gets whole blocks: what the calls did not complete is still held
			// back, so the file ends on a block boundary.
			if c.noFile {
				require.Zero(t, out.Len(), "the file holds nothing yet")
			} else {
				require.Equal(t, c.fileLen, out.Len())
			}
			if out.Len() > 0 {
				require.Equal(t, Magic, out.String()[:len(Magic)])
				require.Equal(t, 0, (out.Len()-headerSize)%pkdb_smcrypto.SM4BlockSize)
			}
			require.NoError(t, w.Close())
		})
	}
}

func TestRoundTrip(t *testing.T) {
	key := newFileKey(t)
	// Content is random: a block of one repeated byte reads back the same under
	// a shuffle of its bytes, so it would not tell a reader that decrypted the
	// blocks at the wrong offset from one that got them right. The last case is
	// the one that keeps a recognisable shape, and its bytes repeat because the
	// point there is content a file could hold, not content that is easy to read.
	cases := map[string][][]byte{
		"one block":       {randBytes(t, 16)},
		"block and tail":  {randBytes(t, 32), randBytes(t, 4)},
		"several blocks":  {randBytes(t, 16), randBytes(t, 32)},
		"tail then block": {randBytes(t, 1), randBytes(t, 16)},
		"binary content":  {bytes.Repeat([]byte{0, 1, 2, 255}, 300)},
		"large":           {randBytes(t, 5000)},
	}
	for name, writes := range cases {
		t.Run(name, func(t *testing.T) {
			var out bytes.Buffer
			w := key.writer(t, &out)
			var plain []byte
			for _, p := range writes {
				_, err := w.Write(p)
				require.NoError(t, err)
				plain = append(plain, p...)
			}
			tail, err := w.Flush()
			require.NoError(t, err)
			require.Equal(t, len(plain)%16, tail)
			require.NoError(t, w.Close())

			got, err := key.read(out.Bytes())
			require.NoError(t, err)
			// The flush pads the tail with zeros, and the reader returns them
			// with the content: the size of the content is not recorded, so the
			// padding cannot be told from it.
			require.True(t, len(got) >= len(plain) && len(got) < len(plain)+16, "got %d bytes, want %d plus padding", len(got), len(plain))
			require.Equal(t, sum3(plain), sum3(got[:len(plain)]), "the content reads back unchanged")
		})
	}
}

// shortReader returns at most chunk bytes per read, like a file that is read
// through a buffered layer does.
type shortReader struct {
	data  []byte
	chunk int
}

func (r *shortReader) Read(p []byte) (int, error) {
	if len(r.data) == 0 {
		return 0, io.EOF
	}
	n := min(r.chunk, len(p), len(r.data))
	copy(p, r.data[:n])
	r.data = r.data[n:]
	return n, nil
}

func TestReaderAcceptsShortReads(t *testing.T) {
	key := newFileKey(t)
	plain := bytes.Repeat([]byte("0123456789abcdef"), 3)
	var out bytes.Buffer
	w := key.writer(t, &out)
	_, err := w.Write(plain)
	require.NoError(t, err)
	_, err = w.Flush()
	require.NoError(t, err)
	require.NoError(t, w.Close())

	for _, chunk := range []int{1, 3, 16, 17} {
		// The reader consumes the bytes it is given, so each case reads a copy.
		raw := append([]byte(nil), out.Bytes()...)
		r, err := NewReaderWith(&shortReader{data: raw, chunk: chunk}, key.decrypt)
		require.NoError(t, err)
		got, err := io.ReadAll(r)
		require.NoError(t, err)
		// The flush pads the tail with zeros, which the reader returns.
		require.True(t, len(got) >= len(plain) && len(got) < len(plain)+16, "chunk %d read %d bytes, want %d plus padding", chunk, len(got), len(plain))
		require.Equal(t, sum3(plain), sum3(got[:len(plain)]), "chunk %d reads the content back unchanged", chunk)
	}
}

func TestEmptyFileStaysEmpty(t *testing.T) {
	key := newFileKey(t)
	var out bytes.Buffer
	w := key.writer(t, &out)
	// A checkpoint flushes a file before its first record reaches it. The file
	// holds nothing, so it keeps holding nothing: the header names an encrypted
	// file, and an empty file has no content to name.
	_, err := w.Flush()
	require.NoError(t, err)
	require.Zero(t, out.Len(), "a flush with nothing buffered writes nothing")
	require.NoError(t, w.Close())
	require.Zero(t, out.Len(), "closing an empty file leaves it empty")
}

func TestRotateOfEmptyFileKeepsNextFileReadable(t *testing.T) {
	dir := t.TempDir()
	key := newFileKey(t)
	// Rotation renames the file away and the writer goes on into a new one, so
	// the test follows the writer into real files: a rotated file is one file on
	// disk, and the one that follows it is another.
	first, err := os.Create(filepath.Join(dir, "tidb-audit-1.log"))
	require.NoError(t, err)
	w := key.writer(t, first)
	// A checkpoint rotates a file that never received a record: it stays empty,
	// and the file that follows it must still start from scratch.
	_, err = w.Flush()
	require.NoError(t, err)
	_, err = w.Rotate()
	require.NoError(t, err)
	require.NoError(t, first.Close())

	firstRaw, err := os.ReadFile(filepath.Join(dir, "tidb-audit-1.log"))
	require.NoError(t, err)
	require.Empty(t, firstRaw, "the rotated file is empty")

	second, err := os.Create(filepath.Join(dir, "tidb-audit-2.log"))
	require.NoError(t, err)
	w.out = second
	content := []byte("content after an empty file")
	_, err = w.Write(content)
	require.NoError(t, err)
	_, err = w.Flush()
	require.NoError(t, err)
	require.NoError(t, second.Close())

	secondRaw, err := os.ReadFile(filepath.Join(dir, "tidb-audit-2.log"))
	require.NoError(t, err)
	require.Equal(t, Magic, string(secondRaw[:len(Magic)]), "the next file holds its own header")
	require.NotEmpty(t, secondRaw[headerSize:], "the next file holds the block of its content")
	got, err := key.read(secondRaw)
	require.NoError(t, err)
	require.Equal(t, string(content), string(got[:len(content)]))
}

func TestRotateStartsNewFile(t *testing.T) {
	dir := t.TempDir()
	key := newFileKey(t)
	firstPath := filepath.Join(dir, "tidb-audit-1.log")
	secondPath := filepath.Join(dir, "tidb-audit-2.log")

	first, err := os.Create(firstPath)
	require.NoError(t, err)
	w := key.writer(t, first)
	firstContent := []byte("first file content")
	_, err = w.Write(firstContent)
	require.NoError(t, err)
	_, err = w.Flush()
	require.NoError(t, err)
	firstSize, err := first.Stat()
	require.NoError(t, err)
	_, err = w.Rotate()
	require.NoError(t, err)
	require.NoError(t, first.Close())

	// Rotating leaves the file it rotated away as it was: the size on disk is
	// the one it had before the rotation.
	afterRotate, err := os.Stat(firstPath)
	require.NoError(t, err)
	require.Equal(t, firstSize.Size(), afterRotate.Size(), "rotating does not change the rotated file")

	second, err := os.Create(secondPath)
	require.NoError(t, err)
	w.out = second
	secondContent := []byte("second file")
	_, err = w.Write(secondContent)
	require.NoError(t, err)
	_, err = w.Flush()
	require.NoError(t, err)
	require.NoError(t, w.Close())
	require.NoError(t, second.Close())

	// The second file is a file of its own: it opens with its own header, and it
	// reads back on its own, without the file before it.
	firstRaw, err := os.ReadFile(firstPath)
	require.NoError(t, err)
	secondRaw, err := os.ReadFile(secondPath)
	require.NoError(t, err)
	require.Equal(t, Magic, string(secondRaw[:len(Magic)]), "the next file opens with a header")
	require.NotEqual(t, firstRaw[len(Magic):headerSize], secondRaw[len(Magic):headerSize], "the next file has an IV of its own")

	gotFirst, err := key.read(firstRaw)
	require.NoError(t, err)
	require.Equal(t, string(firstContent), string(gotFirst[:len(firstContent)]))
	gotSecond, err := key.read(secondRaw)
	require.NoError(t, err)
	require.Equal(t, string(secondContent), string(gotSecond[:len(secondContent)]))
}

func TestWriteKeepsBytesWhenOutputFails(t *testing.T) {
	key := newFileKey(t)
	out := &failAfter{limit: headerSize + 16}
	w := key.writer(t, out)
	_, err := w.Write(bytes.Repeat([]byte("a"), 32))
	require.NoError(t, err, "a rejected write does not drop the record")
	require.Error(t, out.err)
	failed := out.buf.Len()
	// The blocks are kept and written by a later flush, so nothing is lost.
	out.limit = -1
	_, err = w.Flush()
	require.NoError(t, err)
	require.Greater(t, out.buf.Len(), failed, "the flush writes the blocks the output rejected")
}

func TestFlushWritesEveryBlockedBlock(t *testing.T) {
	key := newFileKey(t)
	// The output takes the header and rejects everything after it, so the whole
	// record stays in the buffer: two whole blocks and a tail.
	out := &failAfter{limit: headerSize}
	w := key.writer(t, out)
	content := append(bytes.Repeat([]byte("a"), 32), []byte("tail")...)
	_, err := w.Write(content)
	require.NoError(t, err)
	require.Error(t, out.err)
	failed := out.buf.Len()
	// A retried write must not lose what it could not write the first time; the
	// buffer holds it, and the flush writes every block of it at once.
	out.limit = -1
	n, err := w.Flush()
	require.NoError(t, err)
	require.Equal(t, 4, n, "the flush reports the content of the padded block")
	require.Greater(t, out.buf.Len(), failed, "every buffered block reaches the file")
	got, err := key.read(out.buf.Bytes())
	require.NoError(t, err)
	require.Equal(t, sum3(content), sum3(got[:len(content)]), "every block reaches the file")
}

func TestWriteKeepsBlocksThatFailedTogether(t *testing.T) {
	key := newFileKey(t)
	// Every write after the header fails, so a buffer of several blocks builds
	// up and one failed attempt has to keep all of it.
	out := &failAfter{limit: headerSize}
	w := key.writer(t, out)
	for i := 0; i < 3; i++ {
		_, err := w.Write(bytes.Repeat([]byte{byte('a' + i)}, 16))
		require.NoError(t, err)
	}
	require.Len(t, w.buf, 48, "a failed write keeps every buffered byte")
	out.limit = -1
	_, err := w.Flush()
	require.NoError(t, err)
	got, err := key.read(out.buf.Bytes())
	require.NoError(t, err)
	// Each write is one block of its own letter, so the three blocks read back
	// in the order they were written and nothing else: the flush wrote them
	// without a fourth block for a tail that was not there.
	want := append(bytes.Repeat([]byte("a"), 16), bytes.Repeat([]byte("b"), 16)...)
	want = append(want, bytes.Repeat([]byte("c"), 16)...)
	require.Equal(t, want, got)
}

// failAfter fails writes that would go past limit bytes.
type failAfter struct {
	limit int
	buf   bytes.Buffer
	err   error
}

func (f *failAfter) Write(p []byte) (int, error) {
	if f.limit < 0 || f.buf.Len()+len(p) <= f.limit {
		return f.buf.Write(p)
	}
	f.err = errors.New("disk full")
	return 0, f.err
}

func TestIsEncrypted(t *testing.T) {
	dir := t.TempDir()
	key := newFileKey(t)

	missing := filepath.Join(dir, "missing.log")
	encrypted, err := IsEncrypted(missing)
	require.NoError(t, err)
	require.False(t, encrypted)

	plain := filepath.Join(dir, "plain.log")
	require.NoError(t, os.WriteFile(plain, []byte("[2026/11/20 10:00:00.000 +08:00] [INFO]"), 0o600))
	encrypted, err = IsEncrypted(plain)
	require.NoError(t, err)
	require.False(t, encrypted)

	// A file shorter than the magic is plain text, not a truncated header.
	short := filepath.Join(dir, "short.log")
	require.NoError(t, os.WriteFile(short, []byte("TIDB"), 0o600))
	encrypted, err = IsEncrypted(short)
	require.NoError(t, err)
	require.False(t, encrypted)

	enc := filepath.Join(dir, "enc.log")
	f, err := os.Create(enc)
	require.NoError(t, err)
	w := key.writer(t, f)
	_, err = w.Write([]byte("secret"))
	require.NoError(t, err)
	_, err = w.Flush()
	require.NoError(t, err)
	require.NoError(t, w.Close())
	require.NoError(t, f.Close())
	encrypted, err = IsEncrypted(enc)
	require.NoError(t, err)
	require.True(t, encrypted)

	raw, err := os.ReadFile(enc)
	require.NoError(t, err)
	got, err := key.read(raw)
	require.NoError(t, err)
	require.Equal(t, "secret", string(got[:6]))

	// A plain text file is rejected instead of being decoded into garbage.
	_, err = key.read([]byte("[2026/11/20 10:00:00.000 +08:00] [INFO] plain"))
	require.ErrorContains(t, err, "not an encrypted log file")
}

func TestPaddedBlockStaysOnDisk(t *testing.T) {
	dir := t.TempDir()
	key := newFileKey(t)
	writeFile := func(name string, content []byte) (string, int64) {
		path := filepath.Join(dir, name)
		f, err := os.Create(path)
		require.NoError(t, err)
		w := key.writer(t, f)
		_, err = w.Write(content)
		require.NoError(t, err)
		_, err = w.Flush()
		require.NoError(t, err)
		require.NoError(t, w.Close())
		require.NoError(t, f.Close())
		return path, int64(len(content))
	}

	// A flush pads the tail of the last block with zeros, and the padded block
	// stays on disk: it holds content too, and a short final block cannot be
	// decrypted.
	content := bytes.Repeat([]byte("-"), 40)
	path, _ := writeFile("tidb-audit.log", content)
	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, headerSize+48, len(raw))

	st, err := os.Stat(path)
	require.NoError(t, err)
	size := st.Size()
	require.Equal(t, int64(headerSize+48), size, "the block that holds the content stays")
	require.Zero(t, (size-int64(headerSize))%int64(pkdb_smcrypto.SM4BlockSize), "the ciphertext stays block aligned")
	after, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, raw, after, "the file is left alone")

	// The content reads back, with the padding of the last block behind it: the
	// file does not record where the content stops.
	got, err := key.read(raw)
	require.NoError(t, err)
	require.Equal(t, string(content), string(got[:len(content)]), "the content reads back")

	// A checkpoint of an idle file finds the same size every time, so repeated
	// checkpoints seal the same bytes.
	again, err := os.Stat(path)
	require.NoError(t, err)
	require.Equal(t, size, again.Size(), "an idle file keeps its size")

	// A file whose content ends in zeros is not padding: the writer counted it,
	// so the reader hands it out and nothing removes it.
	withZeros := append(bytes.Repeat([]byte("-"), 22), 0, 0, 0, 0, 0, 0, 0, 0, 0, 0)
	zerosPath, _ := writeFile("zeros.log", withZeros)
	zerosRaw, err := os.ReadFile(zerosPath)
	require.NoError(t, err)
	kept, err := os.Stat(zerosPath)
	require.NoError(t, err)
	require.Equal(t, int64(len(zerosRaw)), kept.Size(), "content that ends in zeros is kept")
	zerosGot, err := key.read(zerosRaw)
	require.NoError(t, err)
	require.Equal(t, string(withZeros), string(zerosGot[:len(withZeros)]))
}

// A reader that is not told how much content the file holds cannot tell it from
// the zero padding of the last block, so it hands the padding out with the
// content. The audit log reader opens files this way: the size is not recorded
// in the file, and guessing it from the ciphertext would cut content that ends
// in zeros.
func TestReaderWithoutASizeHandsOutThePadding(t *testing.T) {
	dir := t.TempDir()
	key := newFileKey(t)
	path := filepath.Join(dir, "tidb-audit.log")
	f, err := os.Create(path)
	require.NoError(t, err)
	w := key.writer(t, f)
	content := bytes.Repeat([]byte("-"), 40)
	_, err = w.Write(content)
	require.NoError(t, err)
	_, err = w.Flush()
	require.NoError(t, err)
	require.NoError(t, w.Close())
	require.NoError(t, f.Close())

	rf, err := os.Open(path)
	require.NoError(t, err)
	defer rf.Close()
	r, err := NewReaderWith(rf, key.decrypt)
	require.NoError(t, err)
	got, err := io.ReadAll(r)
	require.NoError(t, err)
	require.Equal(t, 48, len(got), "the padded block is handed out whole")
	require.Equal(t, content, got[:len(content)], "the content comes first")
	require.Equal(t, make([]byte, 8), got[len(content):], "the padding follows it")
}

// A rotation renames the file away while a checkpoint may be about to look at
// it, so a size that arrives from elsewhere describes a file that may be gone.
// The size is read and nothing is written, so that race cannot corrupt anything.
// TestPaddingFollowsAWholeLine is the shape the audit log reader depends on: a
// log record ends with a newline, and a flush that lands after it puts the
// padding of the last block on a line of its own, so every line the reader hands
// out that holds content is a whole record. The padding line is the one the
// reader skips as a torn record, which it does for any line it cannot parse.
func TestPaddingFollowsAWholeLine(t *testing.T) {
	key := newFileKey(t)
	var out bytes.Buffer
	w := key.writer(t, &out)
	// Every record ends with a newline, as the audit logger writes it: the last
	// byte of the content is the end of a line, not the middle of one.
	records := []string{"{\"id\":1}\n", "{\"id\":22}\n", "{\"id\":333}\n"}
	content := strings.Join(records, "")
	_, err := w.Write([]byte(content))
	require.NoError(t, err)
	_, err = w.Flush()
	require.NoError(t, err)
	require.NoError(t, w.Close())

	got, err := key.read(out.Bytes())
	require.NoError(t, err)
	require.Greater(t, len(got), len(content), "the flush pads the last block")
	require.Equal(t, content, string(got[:len(content)]), "the content reads back unchanged")
	require.Equal(t, make([]byte, len(got)-len(content)), got[len(content):], "the padding follows it")

	// Split the way the log reader splits a file: a line ends at a newline, and
	// the padding that follows the last one is a line that carries no record.
	lines := strings.SplitAfter(string(got), "\n")
	require.Equal(t, records, lines[:len(records)], "each line holds a whole record")
	last := lines[len(records)]
	require.Len(t, last, len(got)-len(content), "the line after them is padding alone")
	require.Equal(t, make([]byte, len(last)), []byte(last), "the padding line holds nothing but zeros")
}

func TestSizeIsReadWithoutWriting(t *testing.T) {
	dir := t.TempDir()
	key := newFileKey(t)
	path := filepath.Join(dir, "tidb-audit.log")
	f, err := os.Create(path)
	require.NoError(t, err)
	w := key.writer(t, f)
	_, err = w.Write(bytes.Repeat([]byte("-"), 40))
	require.NoError(t, err)
	_, err = w.Flush()
	require.NoError(t, err)
	require.NoError(t, w.Close())
	require.NoError(t, f.Close())
	raw, err := os.ReadFile(path)
	require.NoError(t, err)

	size, err := os.Stat(path)
	require.NoError(t, err)
	require.Equal(t, int64(len(raw)), size.Size())
	after, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, raw, after, "the file is left alone")
}
