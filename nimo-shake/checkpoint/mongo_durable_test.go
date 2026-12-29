package checkpoint

import (
	"testing"

	utils "nimo-shake/common"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo/integration/mtest"
)

func TestDurableCheckpointTimeout(t *testing.T) {
	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))
	mt.Run("ambiguous acknowledgements", func(mt *mtest.T) {
		mw := MongoWriter{db: "checkpoint", nconn: &utils.MongoCommunityConn{Client: mt.Client}}
		timeout := mtest.CreateWriteConcernErrorResponse(mtest.WriteConcernError{Code: 64, Message: "timeout"})
		timeout = append(timeout, bson.E{Key: "n", Value: 1})
		mt.AddMockResponses(timeout, timeout, timeout)
		if mw.Insert(&Checkpoint{ShardId: "s"}, "items") == nil {
			mt.Fatal("insert succeeded on timeout")
		}
		if mw.UpdateWithSet("s", map[string]interface{}{FieldSeqNum: "9"}, "items") == nil {
			mt.Fatal("position advanced on timeout")
		}
		if mw.UpdateStatus(CheckpointStatusValueIncrSync) == nil {
			mt.Fatal("status advanced on timeout")
		}
	})
}
