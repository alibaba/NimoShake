// Package recovery stores private, per-job local files. Only one owner may use a directory.
package recovery

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io/ioutil"
	"os"
	"path/filepath"
	"syscall"
)

func ID(v interface{}) string {
	b, e := json.Marshal(v)
	if e != nil {
		panic(e)
	}
	return fmt.Sprintf("%x", sha256.Sum256(b))
}
func Private(dir string) error {
	if !filepath.IsAbs(dir) || filepath.Clean(dir) == "/" {
		return fmt.Errorf("absolute recovery directory required")
	}
	if e := os.MkdirAll(dir, 0700); e != nil {
		return e
	}
	info, e := os.Lstat(dir)
	if e != nil || !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		return fmt.Errorf("recovery directory must be private (0700)")
	}
	return nil
}
func Lock(dir string) (*os.File, error) {
	if e := Private(dir); e != nil {
		return nil, e
	}
	f, e := os.Open(dir)
	if e != nil {
		return nil, e
	}
	if e = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); e != nil {
		f.Close()
		return nil, fmt.Errorf("cannot lock recovery directory")
	}
	return f, nil
}

type envelope struct {
	Hash string
	Data json.RawMessage
}

func Save(path string, v interface{}) (int64, error) {
	b, e := json.Marshal(v)
	if e != nil {
		return 0, e
	}
	payload, e := json.Marshal(envelope{ID(json.RawMessage(b)), b})
	if e != nil {
		return 0, e
	}
	return int64(len(payload)), Commit(path, payload)
}

// Commit atomically replaces one file, preserving the previous file on write errors.
func Commit(path string, payload []byte) error {
	dir := filepath.Dir(path)
	f, e := ioutil.TempFile(dir, ".pending-")
	if e != nil {
		return e
	}
	defer os.Remove(f.Name())
	if _, e = f.Write(payload); e == nil {
		e = f.Sync()
	}
	if closeErr := f.Close(); e == nil {
		e = closeErr
	}
	if e != nil {
		return e
	}
	if e = os.Rename(f.Name(), path); e != nil {
		return e
	}
	d, e := os.Open(dir)
	if e != nil {
		return e
	}
	defer d.Close()
	return d.Sync()
}
func Read(path string, v interface{}) error {
	b, e := ioutil.ReadFile(path)
	if e != nil {
		return e
	}
	var env envelope
	if json.Unmarshal(b, &env) != nil || len(env.Data) == 0 || env.Hash != ID(env.Data) || json.Unmarshal(env.Data, v) != nil {
		return fmt.Errorf("invalid recovery data")
	}
	return nil
}
