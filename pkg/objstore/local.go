// Copyright 2020 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package objstore

import (
	"bufio"
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/log"
	berrors "github.com/pingcap/tidb/br/pkg/errors"
	"github.com/pingcap/tidb/br/pkg/logutil"
	"github.com/pingcap/tidb/pkg/objstore/objectio"
	"github.com/pingcap/tidb/pkg/objstore/storeapi"
	"go.uber.org/zap"
)

const (
	localDirPerm  os.FileMode = 0o777
	localFilePerm os.FileMode = 0o644
	// localCopyChunkSize is the size of the chunks in which a file is copied.
	localCopyChunkSize int64 = 64 * 1024 * 1024
	// LocalURIPrefix represents the local storage prefix.
	LocalURIPrefix = "file://"
)

// LocalStorage represents local file system storage.
//
// export for using in tests.
type LocalStorage struct {
	base string
	// Whether ignoring ENOINT while deleting.
	// Don't fail when deleting an unexist file is more like
	// a normal Storage implementation does.
	IgnoreEnoentForDelete bool
}

// Base returns the base dir used by this local storage.
func (l *LocalStorage) Base() string {
	return l.base
}

// Features implements FeatureProvider.
func (*LocalStorage) Features() storeapi.Features {
	return storeapi.FeatureSupportsStartAfter
}

// DeleteFile deletes the file.
func (l *LocalStorage) DeleteFile(_ context.Context, name string) error {
	failpoint.Inject("local_delete_file_err", func(v failpoint.Value) {
		failpoint.Return(errors.New(v.(string)))
	})
	path := filepath.Join(l.base, name)
	err := os.Remove(path)
	if err != nil &&
		l.IgnoreEnoentForDelete &&
		os.IsNotExist(err) {
		return nil
	}
	return errors.Annotatef(err, "failed to delete file %v", name)
}

// DeleteFiles deletes the files.
func (l *LocalStorage) DeleteFiles(ctx context.Context, names []string) error {
	for _, name := range names {
		err := l.DeleteFile(ctx, name)
		if err != nil {
			return err
		}
	}
	return nil
}

// WriteFile writes data to a file to storage.
func (l *LocalStorage) WriteFile(_ context.Context, name string, data []byte) error {
	failpoint.Inject("local_write_file_err", func(v failpoint.Value) {
		failpoint.Return(errors.New(v.(string)))
	})

	// because `os.WriteFile` is not atomic, directly write into it may reset the file
	// to an empty file if write is not finished.
	tmpPath := filepath.Join(l.base, name) + ".tmp." + uuid.NewString()
	if err := os.WriteFile(tmpPath, data, localFilePerm); err != nil {
		path := filepath.Dir(tmpPath)
		log.Info("failed to write file, try to mkdir the path", zap.String("path", path))
		exists, existErr := pathExists(path)
		if existErr != nil {
			return errors.Annotatef(err, "after failed to write file, failed to check path exists : %v", existErr)
		}
		if exists {
			return errors.Trace(err)
		}
		if mkdirErr := mkdirAll(path); mkdirErr != nil {
			return errors.Annotatef(err, "after failed to write file, failed to mkdir : %v", mkdirErr)
		}
		if err := os.WriteFile(tmpPath, data, localFilePerm); err != nil {
			return errors.Trace(err)
		}
	}
	if err := os.Rename(tmpPath, filepath.Join(l.base, name)); err != nil {
		return errors.Trace(err)
	}
	return nil
}

// ReadFile reads the file from the storage and returns the contents.
func (l *LocalStorage) ReadFile(_ context.Context, name string) ([]byte, error) {
	path := filepath.Join(l.base, name)
	return os.ReadFile(path)
}

// FileExists implement Storage.FileExists.
func (l *LocalStorage) FileExists(_ context.Context, name string) (bool, error) {
	path := filepath.Join(l.base, name)
	return pathExists(path)
}

// WalkDir traverse all the files in a dir.
//
// fn is the function called for each regular file visited by WalkDir.
// The first argument is the file path that can be used in `Open`
// function; the second argument is the size in byte of the file determined
// by path.
func (l *LocalStorage) WalkDir(_ context.Context, opt *storeapi.WalkOption, fn func(string, int64) error) error {
	if opt == nil {
		opt = &storeapi.WalkOption{}
	}
	base := filepath.Join(l.base, opt.SubDir)
	return filepath.Walk(base, func(path string, f os.FileInfo, err error) error {
		if os.IsNotExist(err) {
			log.Info("Local Storage Hint: WalkDir yields a tomestone, a race may happen.", zap.String("path", path))
			if !opt.IncludeTombstone {
				// if path not exists and the client doesn't require its tombstone,
				// we should return nil to continue.
				return nil
			}
			relativeToBase, err := filepath.Rel(base, path)
			if err != nil {
				log.Panic("filepath.Walk returns a path that isn't a subdir of the base dir.",
					zap.String("path", path), zap.String("base", base), logutil.ShortError(err))
			}
			if !strings.HasPrefix(relativeToBase, opt.ObjPrefix) {
				return nil
			}

			// Convert to relative path from l.base for consistency with cloud storage
			path, err = filepath.Rel(l.base, path)
			if err != nil {
				log.Panic("filepath.Walk returns a path that isn't a subdir of the base dir.",
					zap.String("path", path), zap.String("base", l.base), logutil.ShortError(err))
			}
			if opt.StartAfter != "" && filepath.ToSlash(path) <= filepath.ToSlash(opt.StartAfter) {
				return nil
			}
			// NOTE: This may cause a tombstone of the dir emit to the caller when
			// call `Walk` in a non-exist dir.
			return fn(path, TombstoneSize)
		}
		if err != nil {
			return errors.Trace(err)
		}

		if f == nil {
			return nil
		}
		if f.IsDir() {
			// walk will call this for base itself.
			if path != base && opt.SkipSubDir {
				return filepath.SkipDir
			}
			if path != base {
				relativeDir, relErr := filepath.Rel(l.base, path)
				if relErr != nil {
					log.Panic("filepath.Walk returns a path that isn't a subdir of the base dir.",
						zap.String("path", path), zap.String("base", l.base), logutil.ShortError(relErr))
				}
				if shouldSkipLocalSubtree(relativeDir, opt.StartAfter) {
					return filepath.SkipDir
				}
			}
			return nil
		}
		// in mac osx, the path parameter is absolute path; in linux, the path is relative path to execution base dir,
		// so use Rel to convert to relative path to the directory being walked (base)
		relativeToBase, _ := filepath.Rel(base, path)
		if !strings.HasPrefix(relativeToBase, opt.ObjPrefix) {
			return nil
		}

		// Convert to relative path from l.base for consistency with cloud storage
		path, _ = filepath.Rel(l.base, path)
		if opt.StartAfter != "" && filepath.ToSlash(path) <= filepath.ToSlash(opt.StartAfter) {
			return nil
		}

		size := f.Size()
		// if not a regular file, we need to use os.stat to get the real file size
		if !f.Mode().IsRegular() {
			stat, err := os.Stat(filepath.Join(l.base, path))
			if err != nil {
				// error may happen because of file deleted after walk started, or other errors
				// like #49423. We just return 0 size and let the caller handle it in later
				// logic.
				log.Warn("failed to get file size", zap.String("path", path), zap.Error(err))
				return fn(path, 0)
			}
			size = stat.Size()
		}
		return fn(path, size)
	})
}

func shouldSkipLocalSubtree(dir, startAfter string) bool {
	if startAfter == "" {
		return false
	}
	dir = filepath.ToSlash(dir)
	startAfter = filepath.ToSlash(startAfter)
	prefix := dir + "/"
	if strings.HasPrefix(startAfter, prefix) {
		return false
	}
	return prefix <= startAfter
}

// URI returns the base path as an URI with a file:/// prefix.
func (l *LocalStorage) URI() string {
	return LocalURIPrefix + l.base
}

// Open a Reader by file path, path is a relative path to base path.
func (l *LocalStorage) Open(_ context.Context, path string, o *storeapi.ReaderOption) (objectio.Reader, error) {
	//nolint: gosec
	f, err := os.Open(filepath.Join(l.base, path))
	if err != nil {
		return nil, errors.Trace(err)
	}
	pos, endPos := int64(0), int64(-1)
	if o != nil {
		if o.EndOffset != nil {
			endPos = *o.EndOffset
		}
		if o.StartOffset != nil {
			_, err = f.Seek(*o.StartOffset, io.SeekStart)
			if err != nil {
				return nil, errors.Trace(err)
			}
			pos = *o.StartOffset
		}
	}
	return &localFile{File: f, pos: pos, endPos: endPos}, nil
}

type localFile struct {
	*os.File
	pos    int64
	endPos int64
}

func (f *localFile) Read(p []byte) (n int, err error) {
	if f.endPos == -1 {
		return f.File.Read(p)
	}

	pEnd := f.endPos - f.pos
	if pEnd <= 0 {
		return 0, io.EOF
	}
	if pEnd > int64(len(p)) {
		pEnd = int64(len(p))
	}
	p = p[:pEnd]
	n, err = f.File.Read(p)
	f.pos += int64(n)
	return n, err
}

func (f *localFile) Seek(offset int64, whence int) (int64, error) {
	n, err := f.File.Seek(offset, whence)
	if err != nil {
		return 0, errors.Trace(err)
	}
	f.pos, _ = f.File.Seek(0, io.SeekCurrent)
	return n, nil
}

func (f *localFile) GetFileSize() (int64, error) {
	stat, err := f.Stat()
	if err != nil {
		return 0, errors.Trace(err)
	}
	return stat.Size(), nil
}

// Create implements Storage interface.
func (l *LocalStorage) Create(_ context.Context, name string, option *storeapi.WriterOption) (objectio.Writer, error) {
	filename := filepath.Join(l.base, name)
	dir := filepath.Dir(filename)
	err := os.MkdirAll(dir, 0750)
	if err != nil {
		return nil, errors.Trace(err)
	}
	if option != nil && option.DirectIO {
		return newLocalDirectWriter(filename, option.PartSize)
	}
	var partSize int64
	if option != nil {
		partSize = option.PartSize
	}
	return newLocalBufferedWriter(filename, partSize)
}

func newLocalBufferedWriter(filename string, partSize int64) (objectio.Writer, error) {
	file, err := os.Create(filename)
	if err != nil {
		return nil, errors.Trace(err)
	}
	// Size the write buffer from PartSize when set, matching the object-store
	// backends, so per-row streaming does not cost one syscall per write.
	buf := bufio.NewWriter(file)
	if partSize > 0 {
		buf = bufio.NewWriterSize(file, int(partSize))
	}
	return newFlushStorageWriter(buf, buf, file, nil), nil
}

// Rename implements Storage interface.
func (l *LocalStorage) Rename(_ context.Context, oldFileName, newFileName string) error {
	return errors.Trace(os.Rename(filepath.Join(l.base, oldFileName), filepath.Join(l.base, newFileName)))
}

// PresignFile implements storeapi.Storage interface.
// For local storage, returns the file name only (basename) since presigned URL is not applicable.
func (l *LocalStorage) PresignFile(_ context.Context, fileName string, _ time.Duration) (string, error) {
	_, fileNameOnly := filepath.Split(fileName)
	return fileNameOnly, nil
}

// Close implements Storage interface.
func (*LocalStorage) Close() {}

// CopyFrom implements Storage interface.
func (l *LocalStorage) CopyFrom(ctx context.Context, e storeapi.Storage, spec storeapi.CopySpec) error {
	sl, ok := e.(*LocalStorage)
	if !ok {
		return errors.Annotatef(berrors.ErrInvalidArgument, "expect source to be LocalStorage, got %T", e)
	}
	from := filepath.Join(sl.base, spec.From)
	to := filepath.Join(l.base, spec.To)
	if err := mkdirAll(filepath.Dir(to)); err != nil {
		return errors.Trace(err)
	}
	err := linkFile(from, to)
	if linkErr, ok := err.(*os.LinkError); ok && linkErr.Err == syscall.EXDEV {
		// A hard link cannot cross file systems, copy the content instead.
		return copyFile(ctx, from, to)
	}
	return err
}

func linkFile(from, to string) error {
	failpoint.Inject("local_link_cross_device", func() {
		failpoint.Return(&os.LinkError{Op: "link", Old: from, New: to, Err: syscall.EXDEV})
	})
	return os.Link(from, to)
}

// copyFile copies the content of `from` to `to`. Like os.Link, it fails if `to` exists.
// The content is written to a temporary file in the same directory first and then
// hard linked to `to`, so `to` never holds a partial copy and a file created at `to`
// in the meantime is not replaced. The copy stops when ctx is done.
func copyFile(ctx context.Context, from, to string) (err error) {
	if _, err = os.Lstat(to); err == nil {
		return &os.LinkError{Op: "link", Old: from, New: to, Err: syscall.EEXIST}
	} else if !os.IsNotExist(err) {
		return errors.Trace(err)
	}
	src, err := os.Open(from)
	if err != nil {
		return errors.Trace(err)
	}
	defer src.Close()

	// The temporary name does not contain the target name, so it does not shorten
	// the longest target name the file system accepts.
	tmpPath := filepath.Join(filepath.Dir(to), ".tmp."+uuid.NewString())
	dst, err := os.OpenFile(tmpPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, localFilePerm)
	if err != nil {
		return errors.Trace(err)
	}
	defer func() {
		_ = os.Remove(tmpPath)
	}()
	if err = copyContent(ctx, dst, src, localCopyChunkSize); err != nil {
		_ = dst.Close()
		return errors.Trace(err)
	}
	if err = dst.Sync(); err != nil {
		_ = dst.Close()
		return errors.Trace(err)
	}
	if err = dst.Close(); err != nil {
		return errors.Trace(err)
	}
	failpoint.InjectCall("local_copy_before_publish", to)
	if err = ctx.Err(); err != nil {
		return errors.Trace(err)
	}
	// Unlike a rename, a hard link fails if the target was created in the meantime.
	return errors.Trace(os.Link(tmpPath, to))
}

// copyContent copies src to dst in chunks of chunkSize bytes and checks ctx between the chunks,
// so a large copy can be interrupted.
func copyContent(ctx context.Context, dst io.Writer, src io.Reader, chunkSize int64) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		_, err := io.CopyN(dst, src, chunkSize)
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

func pathExists(_path string) (bool, error) {
	_, err := os.Stat(_path)
	if err != nil {
		if os.IsNotExist(err) {
			return false, nil
		}
		return false, errors.Trace(err)
	}
	return true, nil
}

// NewLocalStorage return a LocalStorage at directory `base`.
//
// export for test.
func NewLocalStorage(base string) (*LocalStorage, error) {
	ok, err := pathExists(base)
	if err != nil {
		return nil, errors.Trace(err)
	}
	if !ok {
		err := mkdirAll(base)
		if err != nil {
			return nil, errors.Trace(err)
		}
	}
	return &LocalStorage{base: base}, nil
}
