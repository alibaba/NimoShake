package checkpoint

import (
	"fmt"
	"io/ioutil"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
)

func crashMessage(t *testing.T, fn func()) string {
	t.Helper()
	var msg string
	panicked := false
	func() {
		defer func() {
			if r := recover(); r != nil {
				msg = fmt.Sprint(r)
				panicked = true
			}
		}()
		fn()
	}()
	if !panicked {
		t.Fatal("expected crash panic")
	}
	return msg
}

func writeRawFile(t *testing.T, path, content string) {
	t.Helper()
	assert.NoError(t, ioutil.WriteFile(path, []byte(content), 0600))
}

func TestNewFileWriterErrorPaths(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("permission-based assertions require a non-root user")
	}
	// Missing child under a read-only parent: Stat says not exist, Mkdir fails.
	ro := t.TempDir()
	assert.NoError(t, os.Chmod(ro, 0500))
	defer os.Chmod(ro, 0700)
	msg := crashMessage(t, func() { NewFileWriter(filepath.Join(ro, "sub")) })
	assert.Contains(t, msg, "create dir")

	// Stat error that is not IsNotExist: NUL in path.
	msg = crashMessage(t, func() { NewFileWriter(filepath.Join(t.TempDir(), "bad\x00dir")) })
	assert.Contains(t, msg, "stat dir")

	// Stat error when a parent component is a regular file.
	file := filepath.Join(t.TempDir(), "file")
	writeRawFile(t, file, "x")
	msg = crashMessage(t, func() { NewFileWriter(filepath.Join(file, "sub")) })
	assert.Contains(t, msg, "stat dir")
}

func TestFileWriterStatusErrors(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("permission-based assertions require a non-root user")
	}
	// Open error.
	dir := t.TempDir()
	w := NewFileWriter(dir)
	statusPath := filepath.Join(dir, CheckpointStatusTable)
	writeRawFile(t, statusPath, `{"Key":"x"}`)
	assert.NoError(t, os.Chmod(statusPath, 0000))
	_, err := w.FindStatus()
	assert.Error(t, err)
	assert.NoError(t, os.Chmod(statusPath, 0600))

	// ReadAll error: status file path is a directory.
	dir2 := t.TempDir()
	w2 := NewFileWriter(dir2)
	assert.NoError(t, os.Mkdir(filepath.Join(dir2, CheckpointStatusTable), 0700))
	_, err = w2.FindStatus()
	assert.Error(t, err)

	// Unmarshal error.
	dir3 := t.TempDir()
	w3 := NewFileWriter(dir3)
	writeRawFile(t, filepath.Join(dir3, CheckpointStatusTable), "{bad\n")
	_, err = w3.FindStatus()
	assert.Error(t, err)
}

func TestFileWriterExtractCheckpointWalkError(t *testing.T) {
	w := NewFileWriter(t.TempDir())
	assert.NoError(t, os.RemoveAll(w.dir))
	_, err := w.ExtractCheckpoint()
	assert.Error(t, err)
}

func TestFileWriterDropAllErrors(t *testing.T) {
	w := NewFileWriter(t.TempDir())
	assert.NoError(t, os.RemoveAll(w.dir))
	assert.Error(t, w.DropAll())

	// Removing a non-empty nested directory fails.
	w2 := NewFileWriter(t.TempDir())
	sub := filepath.Join(w2.dir, "sub")
	assert.NoError(t, os.Mkdir(sub, 0700))
	writeRawFile(t, filepath.Join(sub, "child"), "x")
	assert.Error(t, w2.DropAll())
}

func TestFileWriterExtractSingleCheckpointReadError(t *testing.T) {
	w := NewFileWriter(t.TempDir())
	assert.NoError(t, os.Mkdir(filepath.Join(w.dir, "astable"), 0700))
	_, err := w.ExtractSingleCheckpoint("astable")
	assert.Error(t, err)
}

func TestFileWriterInsertErrors(t *testing.T) {
	w := NewFileWriter(t.TempDir())
	assert.Error(t, w.Insert(nil, "tbl"))
	assert.Error(t, w.Insert(&Checkpoint{}, "tbl"))

	// Truncated existing checkpoint list.
	trunc := NewFileWriter(t.TempDir())
	writeRawFile(t, filepath.Join(trunc.dir, "tbl"), `{"ShardId":"s"}`)
	assert.Error(t, trunc.Insert(&Checkpoint{ShardId: "s2"}, "tbl"))

	// Table path is a directory.
	asDir := NewFileWriter(t.TempDir())
	assert.NoError(t, os.Mkdir(filepath.Join(asDir.dir, "tbl"), 0700))
	assert.Error(t, asDir.Insert(&Checkpoint{ShardId: "s"}, "tbl"))
}

func TestFileWriterUpdatePaths(t *testing.T) {
	// Open error: table path is a directory.
	asDir := NewFileWriter(t.TempDir())
	assert.NoError(t, os.Mkdir(filepath.Join(asDir.dir, "tbl"), 0700))
	assert.Error(t, asDir.Update("s", &Checkpoint{ShardId: "s"}, "tbl"))

	// Read error: truncated file.
	trunc := NewFileWriter(t.TempDir())
	writeRawFile(t, filepath.Join(trunc.dir, "tbl"), `{"ShardId":"s"}`)
	assert.Error(t, trunc.Update("s", &Checkpoint{ShardId: "s"}, "tbl"))

	w := NewFileWriter(t.TempDir())
	insertCkpt(t, w, "tbl", "s1", "10", StatusInProcessing)
	assert.Error(t, w.Update("missing", &Checkpoint{ShardId: "missing"}, "tbl"))
	assert.NoError(t, w.Update("s1", &Checkpoint{
		ShardId: "s1", SequenceNumber: "20", Status: StatusDone,
	}, "tbl"))
	got, err := w.Query("s1", "tbl")
	assert.NoError(t, err)
	assert.Equal(t, "20", got.SequenceNumber)
	assert.Equal(t, StatusDone, got.Status)
}

func TestFileWriterUpdateWithSetErrors(t *testing.T) {
	// Open error.
	asDir := NewFileWriter(t.TempDir())
	assert.NoError(t, os.Mkdir(filepath.Join(asDir.dir, "tbl"), 0700))
	assert.Error(t, asDir.UpdateWithSet("s", map[string]interface{}{FieldStatus: StatusDone}, "tbl"))

	// Read error.
	trunc := NewFileWriter(t.TempDir())
	writeRawFile(t, filepath.Join(trunc.dir, "tbl"), `{"ShardId":"s"}`)
	assert.Error(t, trunc.UpdateWithSet("s", map[string]interface{}{FieldStatus: StatusDone}, "tbl"))

	w := NewFileWriter(t.TempDir())
	insertCkpt(t, w, "tbl", "s1", "1", StatusInProcessing)
	// Invalid field name.
	err := w.UpdateWithSet("s1", map[string]interface{}{"NoSuchField": "x"}, "tbl")
	if assert.Error(t, err) {
		assert.Contains(t, err.Error(), "invalid field")
	}
	// Non-string value on a string field.
	assert.Error(t, w.UpdateWithSet("s1", map[string]interface{}{FieldSeqNum: 42}, "tbl"))
	// Missing shard.
	assert.Error(t, w.UpdateWithSet("missing", map[string]interface{}{FieldStatus: StatusDone}, "tbl"))
}

func TestFileWriterQueryErrors(t *testing.T) {
	asDir := NewFileWriter(t.TempDir())
	assert.NoError(t, os.Mkdir(filepath.Join(asDir.dir, "tbl"), 0700))
	_, err := asDir.Query("s", "tbl")
	assert.Error(t, err)

	trunc := NewFileWriter(t.TempDir())
	writeRawFile(t, filepath.Join(trunc.dir, "tbl"), `{"ShardId":"s"}`)
	_, err = trunc.Query("s", "tbl")
	assert.Error(t, err)
}
