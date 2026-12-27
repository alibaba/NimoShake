package writer

import (
	"testing"

	utils "nimo-shake/common"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo/integration/mtest"
)

func TestDurableReplayWrites(t *testing.T) {
	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))
	mt.Run("ordered replacements and repeatable deletes", func(mt *mtest.T) {
		w := JournalWriter{&MongoCommunityWriter{ns: utils.NS{Database: "sample", Collection: "items"}, conn: &utils.MongoCommunityConn{Client: mt.Client}}}
		key := []interface{}{bson.M{"pk": "a", "sk": "b"}}
		doc := []interface{}{bson.M{"pk": "a", "sk": "b", "value": "changed"}}
		miss := mtest.CreateSuccessResponse(bson.E{Key: "n", Value: 0})
		mt.AddMockResponses(mtest.CreateSuccessResponse(bson.E{Key: "n", Value: 1}), miss, miss, mtest.CreateWriteErrorsResponse(mtest.WriteError{Code: 11000, Message: "duplicate key"}))
		if err := w.Insert(doc, key); err != nil {
			mt.Fatal(err)
		}
		command := mt.GetStartedEvent().Command
		if !command.Lookup("ordered").Boolean() || !command.Lookup("updates", "0", "upsert").Boolean() || command.Lookup("updates", "0", "q", "sk").StringValue() != "b" {
			mt.Fatal("invalid replacement command")
		}
		if w.Update(doc, key) == nil {
			mt.Fatal("missing acknowledgement accepted")
		}
		if err := w.Delete(key); err != nil {
			mt.Fatal(err)
		}
		if w.Insert(doc, key) == nil {
			mt.Fatal("duplicate key swallowed")
		}
	})
}
