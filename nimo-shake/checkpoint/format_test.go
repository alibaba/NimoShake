package checkpoint

import (
	"context"
	"io/ioutil"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	utils "nimo-shake/common"
	conf "nimo-shake/configure"
	"nimo-shake/protocol"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/credentials"
	"github.com/aws/aws-sdk-go/aws/request"
	"github.com/aws/aws-sdk-go/aws/session"
	"github.com/aws/aws-sdk-go/service/dynamodbstreams"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo/integration/mtest"
)

func exactJob(t *testing.T) {
	prev := conf.Options
	t.Cleanup(func() { conf.Options = prev })
	conf.Options = conf.Configuration{TargetType: utils.TargetTypeMongo, SyncMode: utils.SyncModeAll, ConvertType: utils.ConvertMTypeChange}
}

func TestConversionFormatRejectsLegacy(t *testing.T) {
	exactJob(t)
	for _, tc := range []struct{ name, data string }{
		{"legacy", `{"Key":"status_key","StatusValue":"incr_sync"}`},
		{"legacy-full", `{"Key":"status_key","StatusValue":"full_sync"}`},
		{"mismatch", `{"Key":"status_key","StatusValue":"incr_sync","ConversionFormat":"mchange-exact-v2"}`},
		{"orphaned-shard", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			store := NewFileWriter(dir)
			if tc.data != "" {
				if err := ioutil.WriteFile(filepath.Join(dir, CheckpointStatusTable), []byte(tc.data), 0600); err != nil {
					t.Fatal(err)
				}
			}
			path := filepath.Join(dir, "orders")
			if err := ioutil.WriteFile(path, []byte("untouched"), 0600); err != nil {
				t.Fatal(err)
			}
			for _, mode := range []string{utils.ConvertMTypeChange, utils.ConvertTypeChange} {
				conf.Options.ConvertType = mode
				// A nil stream client also proves rejection happens before stream enumeration.
				ok, _, err := CheckCkpt(store, nil)
				if ok || err == nil || !strings.Contains(err.Error(), "clean target with a new checkpoint store") {
					t.Fatalf("unsafe %s resume: %v, %v", mode, ok, err)
				}
			}
			if b, err := ioutil.ReadFile(path); err != nil || string(b) != "untouched" {
				t.Fatal("shard was modified")
			}
			if b, _ := ioutil.ReadFile(filepath.Join(dir, CheckpointStatusTable)); string(b) != tc.data {
				t.Fatal("status was modified")
			}
		})
	}
}

func TestConversionFormatResume(t *testing.T) {
	exactJob(t)
	dir := t.TempDir()
	store := NewFileWriter(dir)
	if resume, _, err := CheckCkpt(store, nil); resume || err != nil {
		t.Fatal("fresh store rejected", err)
	}
	if err := store.UpdateStatus(CheckpointStatusValueFullSync); err != nil {
		t.Fatal(err)
	}
	if err := store.Insert(&Checkpoint{ShardId: "shard", SequenceNumber: "2", Status: StatusInProcessing}, "orders"); err != nil {
		t.Fatal(err)
	}
	if err := store.UpdateStatus(CheckpointStatusValueIncrSync); err != nil {
		t.Fatal(err)
	}

	client := dynamodbstreams.New(session.Must(session.NewSession(&aws.Config{
		Region: aws.String("us-east-1"), Credentials: credentials.AnonymousCredentials,
	})))
	client.Handlers.Send.Clear()
	client.Handlers.Send.PushBack(func(r *request.Request) {
		body := `{"Streams":[{"TableName":"orders","StreamArn":"arn:aws:dynamodb:us-east-1:000000000000:table/orders/stream/test"}]}`
		if r.Operation.Name == "DescribeStream" {
			body = `{"StreamDescription":{"StreamStatus":"ENABLED","Shards":[{"ShardId":"shard","SequenceNumberRange":{"StartingSequenceNumber":"1"}}]}}`
		}
		r.HTTPResponse = &http.Response{StatusCode: 200, Header: http.Header{}, Body: ioutil.NopCloser(strings.NewReader(body))}
	})
	resume, streams, err := CheckCkpt(NewFileWriter(dir), client)
	if err != nil || !resume || streams["orders"] == nil {
		t.Fatalf("matching resume: %v %v", resume, err)
	}
	conf.Options.ConvertType = utils.ConvertTypeChange
	if _, err := store.FindStatus(); err == nil {
		t.Fatal("used mchange checkpoint for change")
	}
	if err := store.UpdateStatus(CheckpointStatusValueIncrSync); err != nil {
		t.Fatal(err)
	}
	if s, err := NewFileWriter(dir).FindStatus(); err != nil || s != CheckpointStatusValueIncrSync {
		t.Fatal(s, err)
	}
}

func TestConversionFormatMongo(t *testing.T) {
	exactJob(t)
	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))
	mt.Run("check stored format before resume", func(mt *mtest.T) {
		w := &MongoWriter{nconn: &utils.MongoCommunityConn{Client: mt.Client}, db: "state"}
		const ns = "state.status_table"
		doc := bson.D{{Key: "Key", Value: CheckpointStatusKey}, {Key: "StatusValue", Value: CheckpointStatusValueIncrSync}}
		mt.AddMockResponses(mtest.CreateCursorResponse(0, ns, mtest.FirstBatch, doc))
		if _, _, err := CheckCkpt(w, nil); err == nil || !strings.Contains(err.Error(), "fresh full copy") {
			mt.Fatal(err)
		}
		if events := mt.GetAllStartedEvents(); len(events) != 1 || events[0].CommandName != "find" {
			mt.Fatal("legacy checkpoint was modified")
		}
		mt.ClearEvents()
		mt.AddMockResponses(mtest.CreateSuccessResponse(bson.E{Key: "n", Value: 1}))
		if err := w.UpdateStatus(CheckpointStatusValueIncrSync); err != nil {
			mt.Fatal(err)
		}
		if got := mt.GetStartedEvent().Command.Lookup("updates", "0", "u", "$set", "ConversionFormat").StringValue(); got != protocol.MChangeFormat {
			mt.Fatal(got)
		}
		doc = append(doc, bson.E{Key: "ConversionFormat", Value: protocol.MChangeFormat})
		mt.AddMockResponses(mtest.CreateCursorResponse(0, ns, mtest.FirstBatch, doc))
		if s, err := w.FindStatus(); err != nil || s != CheckpointStatusValueIncrSync {
			mt.Fatal(s, err)
		}
	})
}

// Exercise the rollback hazard from the README against an isolated test database.
// The conversion marker identifies a format, not every binary that used the job.
func TestConversionFormatLegacyMongoUpdate(t *testing.T) {
	url := os.Getenv("NIMO_TEST_CHECKPOINT_TARGET")
	if url == "" {
		t.Skip("set NIMO_TEST_CHECKPOINT_TARGET to a disposable MongoDB fixture")
	}
	exactJob(t)
	w := NewMongoWriter(url, "test_rollback_"+primitive.NewObjectID().Hex())
	if w == nil {
		t.Fatal("cannot connect to checkpoint fixture")
	}
	defer w.nconn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	db := w.nconn.Client.Database(w.db)
	defer func() {
		if err := db.Drop(ctx); err != nil {
			t.Error(err)
		}
	}()
	if err := w.UpdateStatus(CheckpointStatusValueFullSync); err != nil {
		t.Fatal(err)
	}

	// Pre-upgrade writers used $set with only Key and StatusValue.
	status := db.Collection(CheckpointStatusTable)
	key := bson.M{"Key": CheckpointStatusKey}
	legacy := bson.M{"Key": CheckpointStatusKey, "StatusValue": CheckpointStatusValueIncrSync}
	result, err := status.UpdateOne(ctx, key, bson.M{"$set": legacy})
	if err != nil || result.ModifiedCount != 1 {
		t.Fatalf("legacy update: %v, %v", result, err)
	}
	var stored Status
	if err := status.FindOne(ctx, key).Decode(&stored); err != nil {
		t.Fatal(err)
	}
	if stored.Value != CheckpointStatusValueIncrSync || stored.ConversionFormat != protocol.MChangeFormat {
		t.Fatalf("expected legacy status with retained format, got %+v", stored)
	}

	// Restoring only an unversioned status cannot make a mixed target safe.
	if _, err := status.ReplaceOne(ctx, key, legacy); err != nil {
		t.Fatal(err)
	}
	if _, err := w.FindStatus(); err == nil || !strings.Contains(err.Error(), "fresh full copy") {
		t.Fatalf("unversioned status should require a fresh copy, got %v", err)
	}
}
