package incr_sync

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"nimo-shake/writer"

	streams "github.com/aws/aws-sdk-go/service/dynamodbstreams"
	"go.mongodb.org/mongo-driver/bson"
)

func pendingBatch(t *testing.T, d *Dispatcher, dir string, create bool) {
	t.Helper()
	s, err := openSpool(dir, "", 1)
	if err != nil {
		t.Fatal(err)
	}
	if create {
		if err := s.add([]*streams.Record{streamRow("9")}); err != nil {
			t.Fatal(err)
		}
		s.notify()
	}
	rows, _, err := s.next()
	if err != nil || len(rows) != 1 || seqOf(rows[0]) != "9" {
		t.Fatal("missing pending record", err)
	}
	d.log = s
	key := []interface{}{bson.M{"pk": "9"}}
	d.executorChan = make(chan *ExecuteNode, 1)
	d.executorChan <- &ExecuteNode{tp: EventInsert, lastSequenceNumber: seqOf(rows[0]), index: key, operate: key}
	close(d.executorChan)
}

type targetResult struct {
	writer.Writer
	err error
}

func (r targetResult) Insert([]interface{}, []interface{}) error { return r.err }

func TestDurableAmbiguousWriteReplay(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "events")
	file := filepath.Join(dir, "9.page")
	cp := &checkpointStub{failures: 1}
	for attempt := 0; attempt < 3; attempt++ {
		d := testStreamShard(t)
		d.ckptWriter = cp
		pendingBatch(t, d, dir, attempt == 0)
		w := targetResult{}
		if attempt == 0 {
			w.err = context.DeadlineExceeded
		}
		err := d.executeBatches(w)
		_, stat := os.Stat(file)
		switch attempt {
		case 0:
			if !errors.Is(err, context.DeadlineExceeded) || cp.calls != 0 || stat != nil {
				t.Fatal("target timeout advanced position or removed page", err, stat)
			}
		case 1:
			if !errors.Is(err, os.ErrPermission) || cp.calls != 1 || cp.saved != "" || stat != nil {
				t.Fatal("checkpoint failure did not retain page", err, stat)
			}
		case 2:
			if err != nil || cp.saved != "9" || !os.IsNotExist(stat) {
				t.Fatal("acknowledged replay did not retire page", err, stat)
			}
		}
	}
}
