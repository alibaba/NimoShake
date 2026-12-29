package full_sync

import (
	"context"
	"fmt"
	"io/ioutil"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	utils "nimo-shake/common"
	conf "nimo-shake/configure"
	"nimo-shake/recovery"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/dynamodb"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo/integration/mtest"
	"go.mongodb.org/mongo-driver/mongo/options"
	"go.mongodb.org/mongo-driver/mongo/writeconcern"
)

func resumeOptions(t *testing.T) conf.Configuration {
	return conf.Configuration{
		FullResume: true, FullResumeDir: filepath.Join(t.TempDir(), "state"),
		SyncMode: utils.SyncModeFull, TargetType: utils.TargetTypeMongo,
		TargetMongoDBType: utils.TargetMongoDBTypeReplica, ConvertType: utils.ConvertMTypeChange,
		ConvertId: "pre", FullEnableIndexPrimary: true, FullExecutorInsertOnDupUpdate: true,
		FullDocumentWriteBatch: 1, FullReadConcurrency: 2, FullDocumentConcurrency: 1, QpsFull: 100,
		FilterCollectionWhite: "products;orders",
	}
}

func TestResumableScope(t *testing.T) {
	o := resumeOptions(t)
	if names, err := resumeTables(o); err != nil || !reflect.DeepEqual(names, []string{"orders", "products"}) {
		t.Fatal(names, err)
	}
	for _, change := range []func(*conf.Configuration){
		func(c *conf.Configuration) { c.SyncMode = utils.SyncModeAll },
		func(c *conf.Configuration) { c.TargetDBExist = "drop" },
		func(c *conf.Configuration) { c.FilterCollectionWhite = "orders; orders" },
		func(c *conf.Configuration) { c.FilterCollectionWhite = "orders;orders" },
		func(c *conf.Configuration) { c.FullResumeDir = "." },
		func(c *conf.Configuration) { c.FullResume = false },
		func(c *conf.Configuration) { c.FullExecutorInsertOnDupUpdate = false },
	} {
		x := o
		change(&x)
		if _, err := resumeTables(x); err == nil {
			t.Fatal("accepted unsafe configuration")
		}
	}
	tables := []*dynamodb.TableDescription{{TableName: aws.String("orders"), TableId: aws.String("original")}}
	target := map[string]string{"orders": "uuid"}
	scope := scanScope(o, tables, target)
	for _, change := range []func(*conf.Configuration){
		func(c *conf.Configuration) { c.FullReadConcurrency++ },
		func(c *conf.Configuration) { c.FullFilterAttributeValues = "changed" },
		func(c *conf.Configuration) { c.ConvertId = "new" },
		func(c *conf.Configuration) { c.TargetAddress = "another" },
		func(c *conf.Configuration) { c.Id = "other" },
	} {
		x := o
		change(&x)
		if scanScope(x, tables, target) == scope {
			t.Fatal("configuration drift")
		}
	}
	if scanScope(o, tables, map[string]string{"orders": "other"}) == scope {
		t.Fatal("target recreated")
	}
	tables[0].TableId = aws.String("recreated")
	if scanScope(o, tables, target) == scope {
		t.Fatal("source recreated")
	}
}

func TestResumableCheckpoint(t *testing.T) {
	o := resumeOptions(t)
	lock, err := recovery.Lock(o.FullResumeDir)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()
	if f, err := recovery.Lock(o.FullResumeDir); err == nil {
		f.Close()
		t.Fatal("concurrent owner")
	}
	p := pageState{Scope: "one", Table: "orders", Segment: 1}
	path := p.path(o.FullResumeDir)
	if _, err := readPage(path, p); err == nil {
		t.Fatal("missing state accepted")
	}
	out := &dynamodb.ScanOutput{Count: aws.Int64(0), ScannedCount: aws.Int64(10),
		LastEvaluatedKey: scanItem{"pk": {B: []byte{0, 1, 2}}}}
	ok := func([]scanItem) error { return nil }
	if p.commit(path, out, false, ok) == nil {
		t.Fatal("incomplete page accepted")
	}
	if err := p.commit(path, out, true, ok); err != nil {
		t.Fatal(err)
	}
	saved, err := readPage(path, p)
	if err != nil || saved.Done || !reflect.DeepEqual(saved.Key, out.LastEvaluatedKey) {
		t.Fatal("empty filtered page", err)
	}
	if p.commit(path, out, true, ok) == nil {
		t.Fatal("repeated continuation key accepted")
	}
	if p.commit(filepath.Join(path, "missing"), &dynamodb.ScanOutput{Count: aws.Int64(0), ScannedCount: aws.Int64(0)}, false, ok) == nil || p.Done {
		t.Fatal("advanced despite checkpoint failure")
	}
	info, err := os.Stat(path)
	if err != nil || info.Mode().Perm() != 0600 {
		t.Fatal("checkpoint permissions")
	}
	changed := saved
	changed.Segment++
	if _, err := readPage(path, changed); err == nil {
		t.Fatal("wrong segment accepted")
	}
	if err := ioutil.WriteFile(path, []byte("truncated"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := readPage(path, saved); err == nil {
		t.Fatal("truncated state accepted")
	}
}

func TestResumableReplay(t *testing.T) {
	old := conf.Options
	defer func() { conf.Options = old }()
	conf.Options = resumeOptions(t)
	keys := []*dynamodb.KeySchemaElement{{AttributeName: aws.String("_id")}, {AttributeName: aws.String("sk")}}
	rows := []scanItem{
		{"_id": {S: aws.String("partition")}, "sk": {S: aws.String("1")}, "amount": {N: aws.String("9007199254740993")}},
		{"_id": {S: aws.String("partition")}, "sk": {S: aws.String("2")}},
	}
	if _, err := replacement(rows[0], append(keys, &dynamodb.KeySchemaElement{AttributeName: aws.String("missing")})); err == nil {
		t.Fatal("incomplete selector")
	}
	out := &dynamodb.ScanOutput{Items: rows, Count: aws.Int64(2), ScannedCount: aws.Int64(2)}
	p := pageState{Scope: "scope", Table: "orders", Key: scanItem{"sk": {S: aws.String("0")}}}
	path := p.path(t.TempDir())
	if _, err := recovery.Save(path, p); err != nil {
		t.Fatal(err)
	}
	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))
	mt.Run("second batch fails then entire page replays", func(mt *mtest.T) {
		matched := mtest.CreateSuccessResponse(bson.E{Key: "n", Value: 1}, bson.E{Key: "nModified", Value: 0})
		upsert := mtest.CreateSuccessResponse(bson.E{Key: "n", Value: 1}, bson.E{Key: "upserted", Value: bson.A{bson.M{"index": 0, "_id": "new"}}})
		mt.AddMockResponses(upsert, mtest.CreateSuccessResponse(bson.E{Key: "n", Value: 0}), matched, upsert)
		write := func(items []scanItem) error { return writePage(context.Background(), mt.Coll, keys, items) }
		if p.commit(path, out, false, write) == nil {
			mt.Fatal("missing acknowledgement accepted")
		}
		restored, err := readPage(path, p)
		if err != nil || restored.Rows != 0 || restored.Done || !reflect.DeepEqual(p.Key, restored.Key) {
			mt.Fatal("failed batch advanced page")
		}
		if err := restored.commit(path, out, false, write); err != nil {
			mt.Fatal(err)
		}
		done, err := readPage(path, p)
		if err != nil || !done.Done || done.Rows != 2 || len(done.Key) > 0 {
			mt.Fatal("missing final checkpoint")
		}
		events := mt.GetAllStartedEvents()
		if len(events) != 4 {
			mt.Fatalf("got %d writes", len(events))
		}
		for i, event := range events {
			update := event.Command.Lookup("updates", "0").Document()
			query := update.Lookup("q").Document()
			if !update.Lookup("upsert").Boolean() || query.Lookup("pre_id").StringValue() != "partition" ||
				query.Lookup("sk").StringValue() != *rows[i%2]["sk"].S {
				mt.Fatal("incorrect replay selector")
			}
			// The first row is acknowledged before the second batch fails.
			// Check its BSON payload both on insert and on replay.
			if i == 0 || i == 2 {
				amount := update.Lookup("u", "amount")
				if n, ok := amount.Int64OK(); !ok || n != 9007199254740993 {
					mt.Errorf("write %d: expected exact BSON int64, got %v (%s)", i, amount, amount.Type)
				}
			}
		}
	})
}

func TestResumableWriteConcern(t *testing.T) {
	old := conf.Options
	defer func() { conf.Options = old }()
	conf.Options = resumeOptions(t)
	// Even a weaker client default must not let a page advance without journaling.
	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock).
		ClientOptions(options.Client().SetWriteConcern(writeconcern.W1())))
	mt.Run("second batch returns a write concern error", func(mt *mtest.T) {
		coll := resumeDatabase(mt.Client, mt.DB.Name()).Collection("orders")
		key := func(id string) scanItem { return scanItem{"pk": {S: aws.String(id)}} }
		keys := []*dynamodb.KeySchemaElement{{AttributeName: aws.String("pk")}}
		write := func(items []scanItem) error { return writePage(context.Background(), coll, keys, items) }
		p := pageState{Scope: "scope", Table: "orders", Key: key("a"), Rows: 1}
		path := p.path(mt.TempDir())
		if _, err := recovery.Save(path, p); err != nil {
			mt.Fatal(err)
		}
		before, err := readPage(path, p)
		if err != nil {
			mt.Fatal(err)
		}
		out := &dynamodb.ScanOutput{Items: []scanItem{key("b"), key("c")}, Count: aws.Int64(2),
			ScannedCount: aws.Int64(2), LastEvaluatedKey: key("c")}
		// Both updates matched. Only the write concern error prevents this commit.
		matched := mtest.CreateSuccessResponse(bson.E{Key: "n", Value: 1})
		timeout := mtest.CreateWriteConcernErrorResponse(mtest.WriteConcernError{Code: 64, Message: "timeout"})
		timeout = append(timeout, bson.E{Key: "n", Value: 1})
		mt.AddMockResponses(matched, timeout, matched, matched)
		if err := p.commit(path, out, false, write); err == nil {
			mt.Fatal("write concern error accepted")
		}
		restored, err := readPage(path, before)
		if err != nil || !reflect.DeepEqual(p, before) || !reflect.DeepEqual(restored, before) {
			mt.Fatal("write concern error changed the in-memory or persisted cursor", err)
		}
		if err := restored.commit(path, out, false, write); err != nil {
			mt.Fatal(err)
		}
		saved, err := readPage(path, before)
		if err != nil || saved.Rows != 3 || saved.Done || !reflect.DeepEqual(saved.Key, out.LastEvaluatedKey) {
			mt.Fatal("successful replay did not advance the cursor exactly once", err)
		}
		events := mt.GetAllStartedEvents()
		if len(events) != 4 {
			mt.Fatalf("expected two batches and two replays, got %d commands", len(events))
		}
		for i, event := range events {
			w, _ := event.Command.Lookup("writeConcern", "w").StringValueOK()
			j, _ := event.Command.Lookup("writeConcern", "j").BooleanOK()
			if event.CommandName != "update" || w != "majority" || !j {
				mt.Errorf("command %d: %s writeConcern = %v", i, event.CommandName, event.Command.Lookup("writeConcern"))
			}
		}
	})
}

func TestResumableRejectLegacyFormat(t *testing.T) {
	old := conf.Options
	defer func() { conf.Options = old }()
	conf.Options = resumeOptions(t)
	dir := conf.Options.FullResumeDir
	if err := recovery.Private(dir); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "scan.json")
	for _, manifest := range []interface{}{
		// The previous manifest had no conversion format field.
		map[string]interface{}{"Scope": "scope", "Complete": false},
		scanJob{Scope: "scope", Format: "mchange-double-v1"},
	} {
		if _, err := recovery.Save(path, manifest); err != nil {
			t.Fatal(err)
		}
		if err := Resume(); err == nil || !strings.Contains(err.Error(), "missing or incompatible mchange format") {
			t.Fatalf("expected format rejection before connecting to either database, got %v", err)
		}
	}
}

func TestResumableRejectCompletedJob(t *testing.T) {
	old := conf.Options
	defer func() { conf.Options = old }()
	o := resumeOptions(t)
	conf.Options = o
	if err := recovery.Private(o.FullResumeDir); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(o.FullResumeDir, "scan.json")
	if _, err := recovery.Save(path, scanJob{Scope: "scope", Complete: true}); err != nil {
		t.Fatal(err)
	}
	if err := Resume(); err == nil || err.Error() != "corrupt or completed scan manifest" {
		t.Fatal("completed job accepted", err)
	}
	if err := os.Rename(path, path+".old"); err != nil {
		t.Fatal(err)
	}
	if err := Resume(); err == nil || err.Error() != "missing scan manifest in existing recovery directory" {
		t.Fatal("orphaned state accepted", err)
	}
}

func TestResumableRestart(t *testing.T) {
	old := conf.Options
	defer func() { conf.Options = old }()
	o := resumeOptions(t)
	o.FullReadConcurrency = 2
	o.FullDocumentConcurrency = 2
	o.FullFilterExpression = "amount > :min"
	o.FullFilterAttributeValues = "min```N```0"
	conf.Options = o
	if err := recovery.Private(o.FullResumeDir); err != nil {
		t.Fatal(err)
	}
	table := &dynamodb.TableDescription{TableName: aws.String("orders"), KeySchema: []*dynamodb.KeySchemaElement{{AttributeName: aws.String("pk")}}}
	for n := int64(0); n < 2; n++ {
		p := pageState{Scope: "scope", Table: "orders", Segment: n, Done: n == 0}
		if _, err := recovery.Save(p.path(o.FullResumeDir), p); err != nil {
			t.Fatal(err)
		}
	}
	key := scanItem{"pk": {S: aws.String("first")}}
	expected := []scanItem{nil, key, key}
	calls := 0
	scan := func(ctx context.Context, in *dynamodb.ScanInput) (*dynamodb.ScanOutput, error) {
		if *in.Segment != 1 || *in.TotalSegments != 2 || !*in.ConsistentRead || *in.FilterExpression != o.FullFilterExpression ||
			len(in.ExpressionAttributeValues) != 1 || calls >= len(expected) || !reflect.DeepEqual(in.ExclusiveStartKey, expected[calls]) {
			return nil, fmt.Errorf("unexpected segment, filter or continuation")
		}
		calls++
		if calls == 1 {
			return &dynamodb.ScanOutput{Count: aws.Int64(0), ScannedCount: aws.Int64(1), LastEvaluatedKey: key}, nil
		}
		return &dynamodb.ScanOutput{Count: aws.Int64(1), ScannedCount: aws.Int64(1), Items: []scanItem{{"pk": {S: aws.String("last")}}}}, nil
	}
	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))
	mt.Run("resume at the last committed key", func(mt *mtest.T) {
		mt.AddMockResponses(mtest.CreateWriteErrorsResponse(mtest.WriteError{Code: 11000, Message: "duplicate key"}),
			mtest.CreateSuccessResponse(bson.E{Key: "n", Value: 1}))
		if err := copyTable(scan, mt.Coll, table, "scope"); err == nil || calls != 2 {
			mt.Fatalf("failed to stop on write error: %v", err)
		}
		if err := copyTable(scan, mt.Coll, table, "scope"); err != nil || calls != 3 {
			mt.Fatalf("failed to resume: %v", err)
		}
		if err := copyTable(scan, mt.Coll, table, "scope"); err != nil || calls != 3 {
			mt.Fatalf("completed segment scanned again: %v", err)
		}
	})
}
