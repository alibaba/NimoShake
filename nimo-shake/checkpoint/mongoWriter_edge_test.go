package checkpoint

import (
	"testing"

	utils "nimo-shake/common"

	"github.com/stretchr/testify/assert"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo/integration/mtest"
)

func newMockMongoWriter(mt *mtest.T, db string) *MongoWriter {
	return &MongoWriter{nconn: &utils.MongoCommunityConn{Client: mt.Client}, db: db}
}

func TestNewMongoWriterConnectionFailure(t *testing.T) {
	assert.Nil(t, NewMongoWriter("://bad", "db"))
}

func TestMongoWriterConnectAndClose(t *testing.T) {
	url := ckptMongoURL(t)
	w := NewMongoWriter(url, "test_close_"+freshRunID)
	if w == nil {
		t.Skip("checkpoint fixture unavailable")
	}
	w.Close()
}

func TestMongoWriterIncrCacheFileInsert(t *testing.T) {
	w := &MongoWriter{}
	assert.NoError(t, w.IncrCacheFileInsert("tbl", "s1", "file", "seq", "now"))
}

func TestMongoWriterMockErrors(t *testing.T) {
	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))

	mt.Run("find status error", func(mt *mtest.T) {
		w := newMockMongoWriter(mt, "state")
		mt.AddMockResponses(mtest.CreateCommandErrorResponse(mtest.CommandError{Code: 13, Message: "denied"}))
		_, err := w.FindStatus()
		assert.Error(mt, err)
	})

	mt.Run("update status unconfirmed", func(mt *mtest.T) {
		w := newMockMongoWriter(mt, "state")
		mt.AddMockResponses(mtest.CreateSuccessResponse(
			bson.E{Key: "n", Value: 0},
			bson.E{Key: "nModified", Value: 0},
		))
		err := w.UpdateStatus(CheckpointStatusValueFullSync)
		assert.EqualError(mt, err, "unconfirmed checkpoint status update")
	})

	mt.Run("list collections error", func(mt *mtest.T) {
		w := newMockMongoWriter(mt, "state")
		mt.AddMockResponses(mtest.CreateCommandErrorResponse(mtest.CommandError{Code: 13, Message: "denied"}))
		_, err := w.ExtractCheckpoint()
		assert.Error(mt, err)
	})

	mt.Run("filtered collection skipped", func(mt *mtest.T) {
		w := newMockMongoWriter(mt, "state")
		mt.AddMockResponses(mtest.CreateCursorResponse(0, "state.$cmd.listCollections", mtest.FirstBatch,
			bson.D{{Key: "name", Value: CheckpointStatusTable}, {Key: "type", Value: "collection"}},
		))
		got, err := w.ExtractCheckpoint()
		assert.NoError(mt, err)
		assert.Empty(mt, got)
	})

	mt.Run("extract checkpoint find error", func(mt *mtest.T) {
		w := newMockMongoWriter(mt, "state")
		mt.AddMockResponses(
			mtest.CreateCursorResponse(0, "state.$cmd.listCollections", mtest.FirstBatch,
				bson.D{{Key: "name", Value: "orders"}},
			),
			mtest.CreateCommandErrorResponse(mtest.CommandError{Code: 13, Message: "find failed"}),
		)
		_, err := w.ExtractCheckpoint()
		assert.Error(mt, err)
	})

	mt.Run("extract single decode error", func(mt *mtest.T) {
		w := newMockMongoWriter(mt, "state")
		mt.AddMockResponses(mtest.CreateCursorResponse(0, "state.orders", mtest.FirstBatch,
			bson.D{{Key: "ShardId", Value: int32(7)}},
		))
		_, err := w.ExtractSingleCheckpoint("orders")
		assert.Error(mt, err)
	})

	mt.Run("extract single cursor error", func(mt *mtest.T) {
		w := newMockMongoWriter(mt, "state")
		mt.AddMockResponses(
			mtest.CreateCursorResponse(42, "state.orders", mtest.FirstBatch,
				bson.D{{Key: "ShardId", Value: "s1"}},
			),
			mtest.CreateCommandErrorResponse(mtest.CommandError{Code: 13, Message: "getMore failed"}),
		)
		_, err := w.ExtractSingleCheckpoint("orders")
		assert.Error(mt, err)
	})

	mt.Run("extract single invalid duplicate shards", func(mt *mtest.T) {
		w := newMockMongoWriter(mt, "state")
		mt.AddMockResponses(mtest.CreateCursorResponse(0, "state.orders", mtest.FirstBatch,
			bson.D{{Key: "ShardId", Value: "s1"}},
			bson.D{{Key: "ShardId", Value: "s1"}},
		))
		_, err := w.ExtractSingleCheckpoint("orders")
		assert.EqualError(mt, err, "invalid or duplicate checkpoint shard")
	})

	mt.Run("extract single empty shard id", func(mt *mtest.T) {
		w := newMockMongoWriter(mt, "state")
		mt.AddMockResponses(mtest.CreateCursorResponse(0, "state.orders", mtest.FirstBatch,
			bson.D{{Key: "Status", Value: StatusDone}},
		))
		_, err := w.ExtractSingleCheckpoint("orders")
		assert.EqualError(mt, err, "invalid or duplicate checkpoint shard")
	})
}
