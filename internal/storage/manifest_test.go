package storage

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestResolveParquetPath(t *testing.T) {
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(root, "logs", "date=2026-11-23", "service="+ServiceDirectory("../inventory"))
	if err := os.MkdirAll(dir, 0750); err != nil {
		t.Fatal(err)
	}
	name := "part-" + strings.Repeat("a", 32) + ".parquet"
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, nil, 0600); err != nil {
		t.Fatal(err)
	}
	relative, err := filepath.Rel(root, path)
	if err != nil {
		t.Fatal(err)
	}
	if resolved, err := ResolveParquetPath(root, relative); err != nil || resolved != path {
		t.Fatalf("resolve path = %q, %v", resolved, err)
	}
	link := filepath.Join(dir, "part-"+strings.Repeat("b", 32)+".parquet")
	if err := os.Symlink(path, link); err != nil {
		t.Fatal(err)
	}
	linkRelative, err := filepath.Rel(root, link)
	if err != nil {
		t.Fatal(err)
	}
	for _, invalid := range []string{path, "../" + relative, strings.Replace(relative, name, "*.parquet", 1), linkRelative} {
		if _, err := ResolveParquetPath(root, invalid); err == nil {
			t.Errorf("accepted unsafe path %q", invalid)
		}
	}
}
