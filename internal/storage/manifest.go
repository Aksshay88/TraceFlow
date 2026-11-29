// Package storage defines the Parquet manifest shared by the writer and reader.
package storage

import (
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
)

type Manifest struct {
	TraceIDs                    []string
	Signal, Service, Date, Path string
	Count, MinTimeNS, MaxTimeNS int64
}

type FileFilter struct {
	Signal, Service, TraceID string
	StartNS, EndNS           int64
	Limit                    int
}

var (
	serviceName = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,79}$`)
	partition   = regexp.MustCompile(`^(spans|logs)/date=[0-9]{4}-[0-9]{2}-[0-9]{2}/service=([a-z0-9][a-z0-9._-]{0,79}|~[0-9a-f]{64})$`)
	fileName    = regexp.MustCompile(`^part-[0-9a-f]{32}\.parquet$`)
)

func ServiceDirectory(service string) string {
	if serviceName.MatchString(service) {
		return service
	}
	return fmt.Sprintf("~%x", sha256.Sum256([]byte(service)))
}

func IsPartition(path string) bool {
	return partition.MatchString(path)
}

func IsParquetPath(path string) bool {
	return IsPartition(filepath.ToSlash(filepath.Dir(path))) && fileName.MatchString(filepath.Base(path)) &&
		path == filepath.ToSlash(filepath.Clean(path))
}

// ResolveParquetPath only permits regular, non-symlink files within the
// canonical storage root and the managed partition layout.
func ResolveParquetPath(root, relative string) (string, error) {
	if !IsParquetPath(relative) {
		return "", fmt.Errorf("invalid registered Parquet path %q", relative)
	}
	path := filepath.Join(root, filepath.FromSlash(relative))
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil {
		return "", fmt.Errorf("resolve registered Parquet file %q: %w", relative, err)
	}
	if resolved != path {
		return "", fmt.Errorf("registered Parquet file %q traverses a symlink", relative)
	}
	info, err := os.Stat(path)
	if err != nil {
		return "", fmt.Errorf("stat registered Parquet file %q: %w", relative, err)
	}
	if !info.Mode().IsRegular() {
		return "", fmt.Errorf("registered Parquet file %q is not a regular file", relative)
	}
	return path, nil
}
