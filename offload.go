// Package offload moves finished files (backups, rotated logs, daily archives) from a server to cloud storage:
// upload, confirm the stored copy is byte-identical, and only then delete the local file.
//
// A Storage backend does the upload and the check (see the yadisk and s3 subpackages).
// Send ships one file synchronously; an Offloader ships files in the background and sweeps
// directories for files that were not shipped yet (network down, restart, a backlog).
package offload

import (
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"
)

// ErrMismatch means the stored copy differs from the local file: either a different file already sits
// at the remote path (it is never overwritten), or the copy just uploaded failed the check.
// The local file is kept.
var ErrMismatch = errors.New("remote copy does not match the local file")

// Digest identifies a file's content.
type Digest struct {
	Size   int64
	MD5    string // lowercase hex
	SHA256 string // lowercase hex
}

// DigestFile reads the file once and returns its size, MD5 and SHA-256.
func DigestFile(localPath string) (Digest, error) {
	file, err := os.Open(localPath)
	if err != nil {
		return Digest{}, err
	}
	defer file.Close()

	md5Hash, sha256Hash := md5.New(), sha256.New()
	size, err := io.Copy(io.MultiWriter(md5Hash, sha256Hash), file)
	if err != nil {
		return Digest{}, fmt.Errorf("read %s: %w", localPath, err)
	}
	return Digest{Size: size, MD5: hex.EncodeToString(md5Hash.Sum(nil)), SHA256: hex.EncodeToString(sha256Hash.Sum(nil))}, nil
}

// Storage is a cloud storage backend.
type Storage interface {
	// Put stores the local file at remotePath and confirms the stored copy matches digest.
	// When remotePath already holds an identical file it returns uploaded=false and no error;
	// a different file there gives ErrMismatch. Transient failures are retried inside.
	Put(ctx context.Context, localPath, remotePath string, digest Digest) (uploaded bool, err error)
}

// File is one local file to ship.
type File struct {
	Local  string        // path of a finished, never-again-written local file
	Remote string        // full remote folder, e.g. "disk:/backups/app"; the file keeps its name
	Keep   bool          // copy only: leave the local file in place after the upload, forever
	Retain time.Duration // without Keep: once shipped, delete the local file only when it is this old (modification time)
}

// due reports whether a shipped file may be deleted now: Retain is zero or the file is at least Retain old.
func (f File) due(now time.Time) (bool, error) {
	if f.Retain <= 0 {
		return true, nil
	}
	info, err := os.Stat(f.Local)
	if err != nil {
		return false, err
	}
	return !now.Before(info.ModTime().Add(f.Retain)), nil
}

// RemotePath is where the file lands: the remote folder plus the local file name.
func (f File) RemotePath() string {
	return path.Join(strings.TrimSuffix(f.Remote, "/"), filepath.Base(f.Local))
}

// Result describes one shipped (or failed) file.
type Result struct {
	File     File
	Bytes    int64
	Uploaded bool // false: an identical copy was already stored, or the local file was gone
	Duration time.Duration
	Err      error
}

// Send ships one file synchronously: digest, upload and check, then delete the local file unless Keep is set
// or the file is younger than Retain (an Offloader deletes such a file later; see Options).
// A local file that no longer exists is not an error (it was shipped earlier).
func Send(ctx context.Context, storage Storage, file File) Result {
	started := time.Now()
	result := Result{File: file}
	finish := func(err error) Result {
		result.Err = err
		result.Duration = time.Since(started)
		return result
	}

	digest, err := DigestFile(file.Local)
	if errors.Is(err, fs.ErrNotExist) {
		return finish(nil)
	}
	if err != nil {
		return finish(err)
	}
	result.Bytes = digest.Size

	result.Uploaded, err = storage.Put(ctx, file.Local, file.RemotePath(), digest)
	if err != nil {
		return finish(fmt.Errorf("ship %s to %s: %w", file.Local, file.RemotePath(), err))
	}
	if !file.Keep {
		due, err := file.due(time.Now())
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return finish(fmt.Errorf("check age of shipped %s: %w", file.Local, err))
		}
		if due {
			if err := os.Remove(file.Local); err != nil && !errors.Is(err, fs.ErrNotExist) {
				return finish(fmt.Errorf("remove shipped %s: %w", file.Local, err))
			}
		}
	}
	return finish(nil)
}
