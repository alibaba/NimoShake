package recovery

import (
	"crypto/sha256"
	"fmt"
	"io/ioutil"
	"os"
	"path/filepath"
	"testing"
)

func TestID(t *testing.T) {
	got := ID(map[string]string{"b": "2", "a": "1"})
	want := fmt.Sprintf("%x", sha256.Sum256([]byte(`{"a":"1","b":"2"}`)))
	if got != want {
		t.Fatalf("ID = %s, want %s", got, want)
	}
	defer func() {
		if recover() == nil {
			t.Fatal("expected panic for unmarshalable value")
		}
	}()
	ID(make(chan int))
}

func TestPrivate(t *testing.T) {
	if err := Private("relative/dir"); err == nil {
		t.Fatal("accepted relative directory")
	}
	if err := Private("/"); err == nil {
		t.Fatal("accepted root directory")
	}
	if err := Private("/.."); err == nil {
		t.Fatal("accepted cleaned root directory")
	}

	// MkdirAll failure: parent path component is a regular file.
	file := filepath.Join(t.TempDir(), "file")
	if err := ioutil.WriteFile(file, []byte("x"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := Private(filepath.Join(file, "sub")); err == nil {
		t.Fatal("accepted directory under regular file")
	}

	// Success creates a private directory.
	dir := filepath.Join(t.TempDir(), "private")
	if err := Private(dir); err != nil {
		t.Fatalf("Private(%q): %v", dir, err)
	}
	info, err := os.Stat(dir)
	if err != nil || info.Mode().Perm() != 0700 {
		t.Fatalf("unexpected mode: %v %v", info, err)
	}

	// Non-private permissions are rejected.
	if err := os.Chmod(dir, 0755); err != nil {
		t.Fatal(err)
	}
	if err := Private(dir); err == nil {
		t.Fatal("accepted world-accessible directory")
	}
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}

	// A symlink pointing at a private directory is rejected by Lstat.
	link := filepath.Join(t.TempDir(), "link")
	if err := os.Symlink(dir, link); err != nil {
		t.Fatal(err)
	}
	if err := Private(link); err == nil {
		t.Fatal("accepted symlink directory")
	}
}

func TestLock(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("permission-based assertions require a non-root user")
	}
	if _, err := Lock("relative"); err == nil {
		t.Fatal("locked relative directory")
	}

	dir := filepath.Join(t.TempDir(), "lockdir")
	f, err := Lock(dir)
	if err != nil {
		t.Fatalf("Lock: %v", err)
	}
	// A second owner must not be able to lock the same directory.
	if f2, err := Lock(dir); err == nil {
		f2.Close()
		f.Close()
		t.Fatal("acquired lock twice")
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	// Open error after Private passes: owner has no permissions at all.
	noPerm := filepath.Join(t.TempDir(), "noperm")
	if err := os.Mkdir(noPerm, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(noPerm, 0000); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(noPerm, 0700)
	if _, err := Lock(noPerm); err == nil {
		t.Fatal("locked unreadable directory")
	}
}

func TestSaveCommitRead(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("permission-based assertions require a non-root user")
	}
	dir := filepath.Join(t.TempDir(), "store")
	if err := Private(dir); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "state.json")
	type payload struct {
		Name  string
		Count int
	}
	want := payload{Name: "job", Count: 3}
	n, err := Save(path, want)
	if err != nil {
		t.Fatalf("Save: %v", err)
	}
	if n == 0 {
		t.Fatal("Save returned zero bytes")
	}
	var got payload
	if err := Read(path, &got); err != nil {
		t.Fatalf("Read: %v", err)
	}
	if got != want {
		t.Fatalf("read %+v, want %+v", got, want)
	}
	// Commit replaces an existing file.
	if err := Commit(path, []byte(`{"Hash":"h","Data":"x"}`)); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	// Save marshal error.
	if _, err := Save(path, make(chan int)); err == nil {
		t.Fatal("saved unmarshalable value")
	}
	// Save/Commit temp file creation error.
	if _, err := Save(filepath.Join(dir, "missing", "state.json"), want); err == nil {
		t.Fatal("saved into missing directory")
	}
	if err := Commit(filepath.Join(dir, "missing", "state.json"), []byte("x")); err == nil {
		t.Fatal("committed into missing directory")
	}
	// Commit rename error: target path is a directory.
	target := filepath.Join(dir, "targetdir")
	if err := os.Mkdir(target, 0700); err != nil {
		t.Fatal(err)
	}
	if err := Commit(target, []byte("x")); err == nil {
		t.Fatal("replaced directory with file")
	}
	// Commit directory sync error: directory is not readable.
	syncDir := filepath.Join(t.TempDir(), "unreadable")
	if err := os.Mkdir(syncDir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(syncDir, 0300); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(syncDir, 0700)
	if err := Commit(filepath.Join(syncDir, "state.json"), []byte("x")); err == nil {
		t.Fatal("synced unreadable directory")
	}

	// Read error paths.
	if err := Read(filepath.Join(dir, "absent"), &got); err == nil {
		t.Fatal("read missing file")
	}
	bad := filepath.Join(dir, "bad.json")
	if err := ioutil.WriteFile(bad, []byte("{bad"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := Read(bad, &got); err == nil {
		t.Fatal("read invalid json")
	}
	empty := filepath.Join(dir, "empty.json")
	if err := ioutil.WriteFile(empty, []byte(`{"Hash":"","Data":null}`), 0600); err != nil {
		t.Fatal(err)
	}
	if err := Read(empty, &got); err == nil {
		t.Fatal("read empty data")
	}
	tampered := filepath.Join(dir, "tampered.json")
	if err := ioutil.WriteFile(tampered, []byte(`{"Hash":"deadbeef","Data":{"Name":"x"}}`), 0600); err != nil {
		t.Fatal(err)
	}
	if err := Read(tampered, &got); err == nil {
		t.Fatal("read tampered data")
	}
	// Valid envelope whose data cannot decode into the requested type.
	var bogus int
	good := filepath.Join(dir, "string.json")
	if _, err := Save(good, "text"); err != nil {
		t.Fatal(err)
	}
	if err := Read(good, &bogus); err == nil {
		t.Fatal("decoded string into int")
	}
}
