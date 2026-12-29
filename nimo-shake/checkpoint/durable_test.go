package checkpoint

import (
	"fmt"
	"io/ioutil"
	"path/filepath"
	"sync"
	"testing"
)

func TestDurableFileCheckpoints(t *testing.T) {
	dir := t.TempDir()
	store := NewFileWriter(dir)
	const table = "orders"
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			if err := store.Insert(&Checkpoint{ShardId: id, SequenceNumber: "1"}, table); err != nil {
				t.Error(err)
				return
			}
			if err := store.UpdateWithSet(id, map[string]interface{}{FieldSeqNum: "2"}, table); err != nil {
				t.Error(err)
			}
		}(fmt.Sprint(i))
	}
	wg.Wait()
	reloaded := NewFileWriter(dir)
	rows, err := reloaded.ExtractSingleCheckpoint(table)
	if err != nil || len(rows) != 8 {
		t.Fatal(rows, err)
	}
	for _, row := range rows {
		if row.SequenceNumber != "2" {
			t.Fatal(row)
		}
	}
	if reloaded.Insert(&Checkpoint{ShardId: "1"}, table) == nil || reloaded.UpdateWithSet("missing", map[string]interface{}{FieldSeqNum: "3"}, table) == nil {
		t.Fatal("invalid write accepted")
	}
	if reloaded.UpdateWithSet("1", map[string]interface{}{FieldSeqNum: 3}, table) == nil {
		t.Fatal("non-string sequence silently cleared the checkpoint")
	}
	if row, err := NewFileWriter(dir).Query("1", table); err != nil || row.SequenceNumber != "2" {
		t.Fatal("invalid update changed durable position", row, err)
	}
	for _, input := range []string{"{\"ShardId\":\"one\"}", "{\"ShardId\":\"one\"}\n{\"ShardId\":\"one\"}\n"} {
		if err := ioutil.WriteFile(filepath.Join(dir, table), []byte(input), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := reloaded.ExtractSingleCheckpoint(table); err == nil {
			t.Fatal("damaged checkpoint accepted")
		}
	}
}
