package incr_sync

import (
	"io/ioutil"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"nimo-shake/checkpoint"
	utils "nimo-shake/common"
	conf "nimo-shake/configure"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/dynamodb"
	streams "github.com/aws/aws-sdk-go/service/dynamodbstreams"
)

type imageMap = map[string]*dynamodb.AttributeValue

func streamRow(n string) *streams.Record {
	key := imageMap{"pk": {S: &n}}
	return &streams.Record{EventName: aws.String("INSERT"), Dynamodb: &streams.StreamRecord{SequenceNumber: &n, Keys: key, NewImage: key}}
}

func TestDurableSpoolReplay(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "cdc")
	s, e := openSpool(dir, "", 1)
	if e != nil {
		t.Fatal(e)
	}
	if e = s.add([]*streams.Record{streamRow("8"), streamRow("9")}); e != nil {
		t.Fatal(e)
	}
	if e = s.add([]*streams.Record{streamRow("10")}); e != nil {
		t.Fatal(e)
	}
	if e = s.add([]*streams.Record{streamRow("9")}); e == nil {
		t.Fatal("regression")
	}
	s, e = openSpool(dir, "8", 1)
	if e != nil || s.high != "10" {
		t.Fatal(e, s)
	}
	for _, n := range []string{"9", "10"} {
		rows, done, e := s.next()
		if e != nil || done || len(rows) != 1 || seqOf(rows[0]) != n || *rows[0].Dynamodb.Keys["pk"].S != n {
			t.Fatal(e, rows)
		}
	}
	if s.bytes == 0 {
		t.Fatal("premature eviction")
	}
	if e = s.ack("9"); e != nil || len(s.pages) != 1 {
		t.Fatal(e)
	}
	s, e = openSpool(dir, "9", 1)
	if e != nil || s.high != "10" {
		t.Fatal(e)
	}
	if e = ioutil.WriteFile(s.pages[0].file, []byte("bad"), 0600); e != nil {
		t.Fatal(e)
	}
	if _, e = openSpool(dir, "9", 1); e == nil {
		t.Fatal("corrupt page accepted")
	}
}

func TestDurableSpoolBoundary(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "log")
	s, e := openSpool(dir, "", 1)
	if e != nil {
		t.Fatal(e)
	}
	for _, v := range []string{"", "-1", "1.5", strings.Repeat("9", 129)} {
		if s.add([]*streams.Record{streamRow(v)}) == nil {
			t.Fatal("invalid position")
		}
	}
	// One batch crosses the threshold. The next must block without losing an offset.
	rows := make([]*streams.Record, 4)
	for i := range rows {
		r := streamRow(string(rune('1' + i)))
		v := strings.Repeat("a", 300*1024)
		r.Dynamodb.NewImage["blob"] = &dynamodb.AttributeValue{S: &v}
		rows[i] = r
	}
	if e = s.add(rows); e != nil || s.bytes <= s.limit {
		t.Fatal(e, s.bytes)
	}
	if e = s.add([]*streams.Record{streamRow("5")}); e == nil || s.high != "4" {
		t.Fatal("spool not bounded")
	}
	s.notify()
	if got, _, e := s.next(); e != nil || len(got) != 4 {
		t.Fatal("failed read")
	}
	if e = s.ack("4"); e != nil || s.bytes != 0 {
		t.Fatal(e)
	}
	for _, n := range []string{"5", "6", "7"} {
		if e = s.add([]*streams.Record{streamRow(n)}); e != nil {
			t.Fatal(e)
		}
	}
	if e = os.Remove(s.pages[1].file); e != nil {
		t.Fatal(e)
	}
	if _, e = openSpool(dir, "4", 1); e == nil || !strings.Contains(e.Error(), "gap") {
		t.Fatal("gap not detected", e)
	}
}

func TestDurableJournalScope(t *testing.T) {
	before := conf.Options
	defer func() { conf.Options = before }()
	dir := filepath.Join(t.TempDir(), "journal")
	conf.Options = conf.Configuration{Spool: true, IncreasePersistDir: dir, IncreaseExecutorUpsert: true, IncreaseExecutorInsertOnDupUpdate: true,
		SyncMode: utils.SyncModeAll, TargetType: utils.TargetTypeMongo, IncrSyncParallel: true, TargetAddress: "synthetic"}
	lock, err := LockSpool()
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()
	if second, err := LockSpool(); err == nil {
		second.Close()
		t.Fatal("second owner admitted")
	}
	streamsByTable := map[string]*streams.Stream{"table": {StreamArn: aws.String("first")}}
	if err := CheckSpool(false, nil); err != nil {
		t.Fatal(err)
	}
	if err := bindSpool(streamsByTable, true); err != nil {
		t.Fatal(err)
	}
	if err := CheckSpool(true, streamsByTable); err != nil {
		t.Fatal(err)
	}
	if err := CheckSpool(false, nil); err == nil {
		t.Fatal("reused old journal for new full copy")
	}
	conf.Options.FullFilterExpression = "changed"
	if err := CheckSpool(true, streamsByTable); err == nil {
		t.Fatal("changed filter accepted")
	}
	conf.Options.FullFilterExpression = ""
	streamsByTable["table"].StreamArn = aws.String("second")
	if err := CheckSpool(true, streamsByTable); err == nil {
		t.Fatal("changed stream accepted")
	}
	conf.Options.TargetDBExist = "drop"
	conf.Options.IncreasePersistDir = filepath.Join(t.TempDir(), "other")
	if _, err := LockSpool(); err == nil {
		t.Fatal("unsafe settings accepted")
	}
	conf.Options.TargetDBExist = ""
	conf.Options.CheckpointType = checkpoint.CheckpointWriterTypeFile
	conf.Options.CheckpointDb = filepath.Join(conf.Options.IncreasePersistDir, "nested")
	if _, err := LockSpool(); err == nil {
		t.Fatal("nested checkpoint accepted")
	}
}
