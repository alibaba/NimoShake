package checkpoint

import (
	"os"
	"testing"

	utils "nimo-shake/common"

	"github.com/stretchr/testify/assert"
	"go.mongodb.org/mongo-driver/mongo/integration/mtest"
)

func TestNewWriterFailures(t *testing.T) {
	msg := crashMessage(t, func() { NewWriter("unknown-type", "", "") })
	assert.Contains(t, msg, "unknown checkpoint writer")

	msg = crashMessage(t, func() { NewWriter(CheckpointWriterTypeMongo, "://bad", "db") })
	assert.Contains(t, msg, "create checkpoint writer[mongodb] failed")
}

func TestRequireFreshStoreFileReadDirError(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("permission-based assertion requires a non-root user")
	}
	dir := t.TempDir()
	w := NewFileWriter(dir)
	assert.NoError(t, os.Chmod(dir, 0100))
	defer os.Chmod(dir, 0700)
	assert.Error(t, RequireFreshStore(w))
}

func TestRequireFreshStoreMongoListError(t *testing.T) {
	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))
	mt.Run("list collections error", func(mt *mtest.T) {
		w := &MongoWriter{nconn: &utils.MongoCommunityConn{Client: mt.Client}, db: "state"}
		mt.AddMockResponses(mtest.CreateCommandErrorResponse(mtest.CommandError{Code: 13, Message: "denied"}))
		assert.Error(mt, RequireFreshStore(w))
	})
}
