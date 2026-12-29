package checkpoint

import (
	"errors"
	"testing"
)

func TestBaselineParents(t *testing.T) {
	end := "9"
	child := func(id, parent string) map[string]interface{} {
		s := newShard(id, "1", &end)
		s["ParentShardId"] = parent
		return s
	}
	arn := streamARN("t1")
	cursor := "shardId-000000000000000000000003"
	first := newDescribe("t1", "ENABLED", child("a", "expired"), child("b", "expired"), child(cursor, "later"))
	first["LastEvaluatedShardId"] = cursor
	f := &fakeDynamo{
		tables:  []string{"t1"},
		streams: []map[string]interface{}{newStream("t1", "ENABLED")},
		describe: map[string]map[string]interface{}{
			arn:                first,
			arn + "/" + cursor: newDescribe("t1", "ENABLED", newShard("later", "1", &end)),
		},
	}
	db, streams, closeFn := newFakeDynamoClients(t, f)
	defer closeFn()
	w := newFileCkpt(t)
	streamMap, err := PrepareFullSyncCkpt(w, db, streams)
	if err != nil {
		t.Fatal(err)
	}
	saved, err := w.ExtractCheckpoint()
	if err != nil {
		t.Fatal(err)
	}
	rows := saved["t1"]
	// Two siblings share one pre-baseline parent. The third parent
	// appears on a later page and must get its real checkpoint.
	if len(rows) != 5 || rows["expired"] == nil || rows["expired"].Status != StatusNoNeedProcess ||
		rows["expired"].StreamArn != arn || rows["later"] == nil || rows["later"].IteratorType != IteratorTypeAtSequence {
		t.Fatalf("unexpected baseline checkpoints: %v", rows)
	}
	check := func(want bool) {
		t.Helper()
		ok, err := CheckSingleStream(streamMap["t1"], streams, saved)
		if ok != want || (err == nil) != want {
			t.Fatalf("resume = %t, err = %v, want %t", ok, err, want)
		}
	}
	check(true)
	rows["expired"].StreamArn = arn + "-previous"
	check(false)
	rows["expired"].StreamArn = arn
	rows["expired"].Status = StatusInProcessing
	check(false)
	rows["expired"].Status = StatusDone
	check(true)
	delete(rows, "expired")
	check(false)
	delete(saved, "t1")
	check(false)
}

type rejectBaseline struct{ Writer }

func (rejectBaseline) Insert(*Checkpoint, string) error { return errors.New("checkpoint unavailable") }

func TestBaselineParentInsertFailure(t *testing.T) {
	child := newShard("child", "1", nil)
	child["ParentShardId"] = "expired"
	f := &fakeDynamo{
		tables:  []string{"t1"},
		streams: []map[string]interface{}{newStream("t1", "ENABLED")},
		describe: map[string]map[string]interface{}{
			streamARN("t1"): newDescribe("t1", "ENABLED", child),
		},
	}
	db, streams, closeFn := newFakeDynamoClients(t, f)
	defer closeFn()
	if _, err := PrepareFullSyncCkpt(rejectBaseline{}, db, streams); err == nil {
		t.Fatal("accepted a baseline without durable parent evidence")
	}
}
