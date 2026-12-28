package checkpoint

import (
	"context"
	"fmt"
	"io/ioutil"
	"os"
	"time"

	"go.mongodb.org/mongo-driver/bson"
)

// Do not infer ownership from the database or directory name. In particular,
// an incomplete full scan must never turn a restart into an implicit DropAll.
func RequireFreshStore(w Writer) error {
	switch store := w.(type) {
	case *FileWriter:
		info, err := os.Lstat(store.dir)
		if err != nil || !info.IsDir() {
			return fmt.Errorf("invalid checkpoint directory")
		}
		files, err := ioutil.ReadDir(store.dir)
		if err != nil {
			return err
		}
		if len(files) == 0 {
			return nil
		}
	case *MongoWriter:
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		names, err := store.nconn.Client.Database(store.db).ListCollectionNames(ctx, bson.M{})
		if err != nil {
			return err
		}
		if len(names) == 0 {
			return nil
		}
	default:
		return fmt.Errorf("unsupported checkpoint storage")
	}
	return fmt.Errorf("checkpoint store is nonempty and cannot be resumed; preserve it and choose a new dedicated store")
}
