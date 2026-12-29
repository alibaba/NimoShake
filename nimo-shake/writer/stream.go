package writer

import (
	"context"
	"fmt"

	utils "nimo-shake/common"

	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

// JournalWriter uses idempotent key-based replacements and deletes so a
// journal can replay a partially successful batch. A second delete may miss.
type JournalWriter struct{ *MongoCommunityWriter }

func (w JournalWriter) Insert(docs, keys []interface{}) error { return w.apply(docs, keys, false) }
func (w JournalWriter) Update(docs, keys []interface{}) error { return w.apply(docs, keys, false) }
func (w JournalWriter) Delete(keys []interface{}) error       { return w.apply(nil, keys, true) }

func (w JournalWriter) apply(docs, keys []interface{}, remove bool) error {
	if len(keys) == 0 || !remove && len(docs) != len(keys) {
		return fmt.Errorf("invalid stream batch")
	}
	models := make([]mongo.WriteModel, len(keys))
	for i, key := range keys {
		if key == nil {
			return fmt.Errorf("missing stream key")
		}
		if remove {
			models[i] = mongo.NewDeleteOneModel().SetFilter(key)
		} else {
			models[i] = mongo.NewReplaceOneModel().SetFilter(key).SetReplacement(docs[i]).SetUpsert(true)
		}
	}
	coll := w.conn.Client.Database(w.ns.Database).Collection(w.ns.Collection,
		options.Collection().SetWriteConcern(utils.JournalWriteConcern()))
	result, err := coll.BulkWrite(context.Background(), models, options.BulkWrite().SetOrdered(true))
	if err != nil {
		return err
	}
	if result == nil || !remove && result.MatchedCount+result.UpsertedCount != int64(len(keys)) {
		return fmt.Errorf("unconfirmed stream batch")
	}
	return nil
}
