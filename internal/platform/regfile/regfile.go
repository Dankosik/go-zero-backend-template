package regfile

import (
	"errors"
	"io"
	"math"
	"os"
)

var (
	ErrNotRegular = errors.New("file must be a regular file")
	ErrTooLarge   = errors.New("file exceeds maximum size")
	ErrRead       = errors.New("file cannot be read")
)

func regularSize(info os.FileInfo, maxBytes int64) (int64, error) {
	if !info.Mode().IsRegular() {
		return 0, ErrNotRegular
	}
	size := info.Size()
	if size < 0 {
		return 0, ErrRead
	}
	if size > maxBytes {
		return 0, ErrTooLarge
	}
	return size, nil
}

func Read(path string, maxBytes int64) ([]byte, error) {
	if path == "" || maxBytes <= 0 {
		return nil, ErrRead
	}
	info, err := os.Stat(path)
	if err != nil {
		return nil, ErrRead
	}
	if _, err := regularSize(info, maxBytes); err != nil {
		return nil, err
	}
	f, err := os.Open(path) //nolint:gosec // G304: operator-configured regular file path
	if err != nil {
		return nil, ErrRead
	}
	defer func() { _ = f.Close() }()
	info, err = f.Stat()
	if err != nil {
		return nil, ErrRead
	}
	size, err := regularSize(info, maxBytes)
	if err != nil {
		return nil, err
	}
	limit := size
	if limit < math.MaxInt64 {
		limit++
	}
	data, err := io.ReadAll(io.LimitReader(f, limit))
	if err != nil {
		return nil, ErrRead
	}
	if int64(len(data)) > maxBytes {
		return nil, ErrTooLarge
	}
	if int64(len(data)) != size {
		return nil, ErrRead
	}
	return data, nil
}
