package incr_sync

import (
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"nimo-shake/checkpoint"
	utils "nimo-shake/common"
	conf "nimo-shake/configure"
	"nimo-shake/writer"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/dynamodbstreams"
)

type countingTarget struct {
	writer.Writer
	writes int
}

func (w *countingTarget) Insert([]interface{}, []interface{}) error {
	w.writes++
	return nil
}

func TestMissingParentOnResume(t *testing.T) {
	f, _, cleanup := setupIncrEnv(t)
	defer cleanup()
	arn := streamARN()
	childID := "shardId-000000000000000000000002"
	child := shardJSON(childID, "1")
	child["ParentShardId"] = fsShardID
	f.shards[arn] = []map[string]interface{}{child}
	stream := &dynamodbstreams.Stream{StreamArn: aws.String(arn), TableName: aws.String(fsTable)}

	for _, spool := range []bool{false, true} {
		t.Run(fmt.Sprintf("journal=%t", spool), func(t *testing.T) {
			conf.Options.Spool = spool
			w := checkpoint.NewFileWriter(t.TempDir())
			ch := make(chan *utils.ShardNode, 1)
			fetcher := NewFetcher(fsTable, stream, ch, w, new(utils.ReplicationMetric))
			q := newTestQos()
			defer q.Close()
			// On restart the child may be new, with only an unrelated
			// completed shard in the checkpoint store.
			old := &checkpoint.Checkpoint{ShardId: "shardId-000000000000000000000000", Status: checkpoint.StatusDone}
			if err := w.Insert(old, fsTable); err != nil {
				t.Fatal(err)
			}
			blocked := func() {
				t.Helper()
				saved, err := w.ExtractCheckpoint()
				if err != nil {
					t.Fatal(err)
				}
				ok, err := checkpoint.CheckSingleStream(stream, fetcher.dynamoClient, saved)
				if ok || err == nil || !strings.Contains(err.Error(), fsShardID) {
					t.Fatalf("startup did not report a missing parent: %t, %v", ok, err)
				}
				if err := fetcher.runOnce(map[string]uint64{}, map[string]int{}, q); err == nil || len(ch) != 0 {
					t.Fatalf("dispatched child without its parent: %v", err)
				}

			}
			blocked()
			rows, err := w.ExtractSingleCheckpoint(fsTable)
			if err != nil || len(rows) != 1 || rows[old.ShardId] == nil {
				t.Fatal("discovery changed the checkpoint store", err)
			}

			// A previously discovered child knows its parent ID. That alone
			// does not establish whether the parent was ever processed.
			initial := &checkpoint.Checkpoint{ShardId: childID, FatherId: fsShardID,
				Status: checkpoint.StatusInProcessing, SequenceNumber: "5"}
			if err := w.Insert(initial, fsTable); err != nil {
				t.Fatal(err)
			}
			blocked()

			// Also cover lost evidence between discovery and execution.
			d := testStreamShard(t)
			d.shard = newTestShard(fsTable)
			d.shard.Shard.ShardId = aws.String(childID)
			d.shard.Shard.ParentShardId = aws.String(fsShardID)
			d.ns.Collection, d.ckptWriter, d.checkpointPosition = fsTable, w, "5"
			if spool {
				pendingBatch(t, d, filepath.Join(t.TempDir(), "journal"), true)
			} else {
				d.executorChan = make(chan *ExecuteNode, 1)
				d.executorChan <- &ExecuteNode{tp: EventInsert, lastSequenceNumber: "9", index: []interface{}{"k"}}
				close(d.executorChan)
			}
			target := new(countingTarget)
			if err := d.executeBatches(target); err == nil || !strings.Contains(err.Error(), fsShardID) {
				t.Fatalf("missing parent accepted at apply: %v", err)
			}
			cp, err := w.Query(childID, fsTable)
			if err != nil || cp.SequenceNumber != "5" || d.checkpointPosition != "5" ||
				target.writes != 0 || len(d.executorChan) != 1 || spool && len(d.log.pages) != 1 {
				t.Fatal("missing parent consumed a batch, moved the checkpoint or retired a page", err)
			}

			if err := w.Insert(&checkpoint.Checkpoint{ShardId: fsShardID, StreamArn: arn, Status: checkpoint.StatusDone}, fsTable); err != nil {
				t.Fatal(err)
			}
			if err := fetcher.runOnce(map[string]uint64{}, map[string]int{}, q); err != nil || len(ch) != 1 {
				t.Fatalf("completed parent prevented dispatch: %v", err)
			}
			if err := d.executeBatches(target); err != nil || target.writes != 1 ||
				d.checkpointPosition != "9" || spool && len(d.log.pages) != 0 {
				t.Fatal("completed parent did not release exactly one batch", err)
			}
		})
	}
}
