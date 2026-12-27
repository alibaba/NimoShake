package checkpoint

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io/ioutil"
	"os"
	"path/filepath"
	"strings"
	"time"

	utils "nimo-shake/common"
	conf "nimo-shake/configure"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/dynamodbstreams"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
)

const scopeFile = ".nimo-scope"

func ValidateTableNames(tables []string) error {
	for _, table := range tables {
		if table == CheckpointStatusTable || table == scopeFile || strings.HasPrefix(table, ".pending-") || table == "." || table == ".." {
			return fmt.Errorf("reserved checkpoint name %q", table)
		}
	}
	return nil
}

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

func sequenceAfter(a, b string) bool {
	a, b = strings.TrimLeft(a, "0"), strings.TrimLeft(b, "0")
	if len(a) != len(b) {
		return len(a) > len(b)
	}
	return a > b
}

func scopeID(c conf.Configuration, tables []string, streams map[string]*dynamodbstreams.Stream, uuids map[string][]byte) (string, error) {
	if len(tables) == 0 || len(streams) != len(tables) {
		return "", fmt.Errorf("stream coverage differs from selected tables")
	}
	arns := make(map[string]string, len(tables))
	for _, name := range tables {
		stream := streams[name]
		if stream == nil || aws.StringValue(stream.TableName) != name || aws.StringValue(stream.StreamArn) == "" || arns[name] != "" {
			return "", fmt.Errorf("no unique stream for table %q", name)
		}
		arns[name] = *stream.StreamArn
		if c.TargetType == utils.TargetTypeMongo && len(uuids[name]) == 0 {
			return "", fmt.Errorf("missing target collection identity for %q", name)
		}
	}
	// Keep credentials out of persisted metadata. MongoDB collection UUIDs
	// remain stable across endpoint changes and password rotation.
	fields := []string{"v1", c.Id, c.TargetType, c.ConvertType, c.ConvertId, c.FullFilterExpression, c.FullFilterAttributeValues}
	if c.TargetType != utils.TargetTypeMongo {
		fields = append(fields, c.TargetAddress)
	}
	raw, err := json.Marshal([]interface{}{fields, arns, uuids})
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%x", sha256.Sum256(raw)), nil
}

// CheckScope registers the completed copy once, then compares the stored
// identity before starting any incremental readers on a subsequent run.
func CheckScope(w Writer, tables []string, streams map[string]*dynamodbstreams.Stream, target interface{}, register bool) error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	ids := make(map[string][]byte)
	if conf.Options.TargetType == utils.TargetTypeMongo {
		client, ok := target.(*mongo.Client)
		if !ok || client == nil {
			return fmt.Errorf("invalid MongoDB session")
		}
		specs, err := client.Database(conf.Options.Id).ListCollectionSpecifications(ctx, bson.M{"name": bson.M{"$in": tables}})
		if err != nil {
			return err
		}
		for _, s := range specs {
			if s.UUID != nil {
				ids[s.Name] = s.UUID.Data
			}
		}
	}
	want, err := scopeID(conf.Options, tables, streams, ids)
	if err != nil {
		return err
	}
	var got string
	switch store := w.(type) {
	case *FileWriter:
		path := filepath.Join(store.dir, scopeFile)
		if register {
			f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
			if err != nil {
				return err
			}
			if _, err = f.WriteString(want); err == nil {
				err = f.Sync()
			}
			closeErr := f.Close()
			if err != nil {
				return err
			}
			return closeErr
		}
		b, err := ioutil.ReadFile(path)
		if err != nil {
			return fmt.Errorf("cannot read checkpoint scope: %w", err)
		}
		got = string(b)
	case *MongoWriter:
		status := store.nconn.Client.Database(store.db).Collection(CheckpointStatusTable)
		if register {
			_, err := status.InsertOne(ctx, bson.M{"_id": scopeFile, "scope": want})
			return err
		}
		var doc struct{ Scope string }
		if err := status.FindOne(ctx, bson.M{"_id": scopeFile}).Decode(&doc); err != nil {
			return fmt.Errorf("cannot read checkpoint scope: %w", err)
		}
		got = doc.Scope
	default:
		return fmt.Errorf("unsupported checkpoint storage")
	}
	if got != want {
		return fmt.Errorf("selected tables, streams, mapping, filter or destination changed")
	}
	return nil
}
