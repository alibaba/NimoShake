package writer

import (
	"testing"

	utils "nimo-shake/common"
	conf "nimo-shake/configure"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/dynamodb"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/integration/mtest"
	"go.mongodb.org/mongo-driver/mongo/options"
)

func TestCommunityWriterReplacements(t *testing.T) {
	old := conf.Options
	defer func() { conf.Options = old }()
	conf.Options.ConvertId = "pre"
	conf.Options.FullExecutorInsertOnDupUpdate = true
	conf.Options.IncreaseExecutorUpsert = false

	writer := func(mt *mtest.T) *MongoCommunityWriter {
		return &MongoCommunityWriter{
			ns:           utils.NS{Database: "sample", Collection: "items"},
			conn:         &utils.MongoCommunityConn{Client: mt.Client},
			upsertOption: options.Replace().SetUpsert(true),
			primaryIndexes: []*dynamodb.KeySchemaElement{
				{AttributeName: aws.String("_id")},
				{AttributeName: aws.String("sort")},
			},
		}
	}
	doc := map[string]interface{}{"pre_id": "A", "sort": "1", "value": "data"}
	docs := []interface{}{doc}
	keys := []interface{}{bson.M{"pre_id": "A", "sort": "1"}}
	duplicate := mtest.CreateWriteErrorsResponse(mtest.WriteError{Code: 11000, Message: "duplicate key error"})
	matched := mtest.CreateSuccessResponse(bson.E{Key: "n", Value: 1}, bson.E{Key: "nModified", Value: 0})

	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))
	mt.Run("full retry uses the converted composite key", func(mt *mtest.T) {
		mt.AddMockResponses(duplicate, matched)
		if err := writer(mt).WriteBulk(docs); err != nil {
			mt.Fatal(err)
		}
		events := mt.GetAllStartedEvents()
		if len(events) != 2 || events[1].CommandName != "update" {
			mt.Fatal("expected insert followed by a replacement")
		}
		key := events[1].Command.Lookup("updates", "0", "q").Document()
		id, _ := key.Lookup("pre_id").StringValueOK()
		sort, _ := key.Lookup("sort").StringValueOK()
		if id != "A" || sort != "1" {
			mt.Fatalf("incorrect selector %v", key)
		}
	})
	mt.Run("incomplete full key stops the whole retry", func(mt *mtest.T) {
		mt.AddMockResponses(duplicate, matched, matched)
		err := writer(mt).WriteBulk([]interface{}{doc, bson.M{"pre_id": "B"}})
		if err == nil || len(mt.GetAllStartedEvents()) != 1 {
			mt.Fatal("a partial replacement selector must abort the retry before any updates")
		}
	})
	mt.Run("second duplicate is a failure", func(mt *mtest.T) {
		mt.AddMockResponses(duplicate, duplicate)
		if err := writer(mt).WriteBulk(docs); !mongo.IsDuplicateKeyError(err) {
			mt.Fatalf("expected the replacement error, got %v", err)
		}
	})
	mt.Run("missing target is not a successful update", func(mt *mtest.T) {
		mt.AddMockResponses(mtest.CreateSuccessResponse(bson.E{Key: "n", Value: 0}))
		if err := writer(mt).Update(docs, keys); err == nil {
			mt.Fatal("expected unmatched replacement to fail")
		}
	})
	mt.Run("unchanged target counts as matched", func(mt *mtest.T) {
		mt.AddMockResponses(matched)
		if err := writer(mt).Update(docs, keys); err != nil {
			mt.Fatal(err)
		}
	})
	mt.Run("upsert counts as applied", func(mt *mtest.T) {
		conf.Options.IncreaseExecutorUpsert = true
		mt.AddMockResponses(mtest.CreateSuccessResponse(bson.E{Key: "n", Value: 1},
			bson.E{Key: "upserted", Value: bson.A{bson.M{"index": 0, "_id": "generated"}}}))
		if err := writer(mt).Update(docs, keys); err != nil {
			mt.Fatal(err)
		}
	})
}
