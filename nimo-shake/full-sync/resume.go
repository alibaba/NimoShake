package full_sync

import (
	"context"
	"fmt"
	"io/ioutil"
	"os"
	"path/filepath"
	"sort"
	"strings"

	utils "nimo-shake/common"
	conf "nimo-shake/configure"
	"nimo-shake/protocol"
	"nimo-shake/recovery"
	"nimo-shake/writer"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/dynamodb"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
	"go.mongodb.org/mongo-driver/mongo/writeconcern"
)

type scanJob struct {
	Format   string
	Scope    string
	Complete bool
}

func resumeTables(o conf.Configuration) ([]string, error) {
	if !o.FullResume || !filepath.IsAbs(o.FullResumeDir) || o.SyncMode != utils.SyncModeFull || o.SyncSchemaOnly || o.IncrSyncParallel {
		return nil, fmt.Errorf("full.resume requires a private absolute full.resume.dir and a full-only data copy")
	}
	if o.TargetType != utils.TargetTypeMongo || o.TargetMongoDBType != utils.TargetMongoDBTypeReplica ||
		o.TargetDBExist != "" || o.ConvertType != utils.ConvertMTypeChange || !o.FullEnableIndexPrimary || !o.FullExecutorInsertOnDupUpdate {
		return nil, fmt.Errorf("full.resume requires a MongoDB replica set, empty target.db.exist, mchange, primary indexes and replacement upserts")
	}
	if o.FullReadConcurrency == 0 || o.FullDocumentConcurrency == 0 || o.FullDocumentWriteBatch == 0 || o.QpsFull == 0 {
		return nil, fmt.Errorf("resumable scan requires positive concurrency, batch size and QPS")
	}
	if o.FilterCollectionWhite == "" || o.FilterCollectionBlack != "" {
		return nil, fmt.Errorf("full.resume requires an explicit filter.collection.white")
	}
	names := strings.Split(o.FilterCollectionWhite, ";")
	sort.Strings(names)
	for i, name := range names {
		if name == "" || strings.TrimSpace(name) != name || (i > 0 && name == names[i-1]) {
			return nil, fmt.Errorf("invalid or duplicate table in filter.collection.white")
		}
	}
	return names, nil
}

// Pin both the source generation and the transformed compound key. A table
// recreated under the same name must not inherit the old scan positions.
func describeSources(src *dynamodb.DynamoDB, names []string) ([]*dynamodb.TableDescription, error) {
	var tables []*dynamodb.TableDescription
	for _, name := range names {
		result, err := src.DescribeTable(&dynamodb.DescribeTableInput{TableName: aws.String(name)})
		if err != nil {
			return nil, fmt.Errorf("describe table %s failed (%T)", name, err)
		}
		if result == nil || result.Table == nil {
			return nil, fmt.Errorf("missing source table %s", name)
		}
		table := result.Table
		if aws.StringValue(table.TableName) != name || aws.StringValue(table.TableArn) == "" ||
			(aws.StringValue(table.TableId) == "" && table.CreationDateTime == nil) ||
			aws.StringValue(table.TableStatus) != dynamodb.TableStatusActive {
			return nil, fmt.Errorf("cannot identify an active source table %s", name)
		}
		pk, sk, err := utils.ParsePrimaryAndSortKey(table.KeySchema, utils.ParseIndexType(table.AttributeDefinitions))
		if err != nil || pk == "" || conf.ConvertIdFunc(pk) == conf.ConvertIdFunc(sk) {
			return nil, fmt.Errorf("invalid or colliding primary key on table %s", name)
		}
		for _, k := range table.KeySchema {
			key := conf.ConvertIdFunc(*k.AttributeName)
			if strings.Contains(key, ".") || strings.HasPrefix(key, "$") || (key == "_id" && sk != "") {
				return nil, fmt.Errorf("unsafe MongoDB selector on table %s", name)
			}
		}
		tables = append(tables, table)
	}
	return tables, nil
}

// Store only the fingerprint, not connection strings or filter values.
func scanScope(o conf.Configuration, tables []*dynamodb.TableDescription, targets map[string]string) string {
	identity := []interface{}{1, protocol.MChangeFormat, o.Version, o.Id, o.SourceRegion, o.SourceEndpointUrl, o.FullReadConcurrency,
		o.FullFilterExpression, o.FullFilterAttributeValues, o.ConvertType, o.ConvertId, o.FullEnableIndexUser,
		o.TargetAddress, targets}
	for _, t := range tables {
		identity = append(identity, t.TableName, t.TableArn, t.TableId, t.CreationDateTime, t.KeySchema)
	}
	return recovery.ID(identity)
}

func collectionIDs(db *mongo.Database) (map[string]string, error) {
	specs, err := db.ListCollectionSpecifications(context.Background(), bson.M{})
	if err != nil {
		return nil, fmt.Errorf("list destination collections failed (%T)", err)
	}
	ids := make(map[string]string, len(specs))
	for _, spec := range specs {
		if spec.Type != "collection" || spec.UUID == nil || len(spec.UUID.Data) != 16 {
			return nil, fmt.Errorf("cannot identify destination collection %s", spec.Name)
		}
		ids[spec.Name] = recovery.ID(spec.UUID.Data)
	}
	return ids, nil
}

func initCollections(db *mongo.Database, tables []*dynamodb.TableDescription) error {
	ids, err := collectionIDs(db)
	if err != nil {
		return err
	}
	if len(ids) != 0 {
		return fmt.Errorf("a new resumable copy requires an empty destination database")
	}
	for _, t := range tables {
		name := *t.TableName
		if err := db.CreateCollection(context.Background(), name); err != nil {
			return fmt.Errorf("create destination collection %s failed (%T)", name, err)
		}
	}
	return nil
}

func resumeDatabase(client *mongo.Client, name string) *mongo.Database {
	// The local cursor must not outlive a page when writeConcernMajorityJournalDefault is false.
	journal := true
	wc := &writeconcern.WriteConcern{W: "majority", Journal: &journal}
	return client.Database(name, options.Database().SetWriteConcern(wc))
}

// Resume runs a full copy of a frozen source. It never resets either the
// destination or the stream checkpoint store, even when recovery fails.
func Resume() error {
	o := conf.Options
	names, err := resumeTables(o)
	if err != nil {
		return err
	}
	lock, err := recovery.Lock(o.FullResumeDir)
	if err != nil {
		return err
	}
	defer lock.Close()

	path := filepath.Join(o.FullResumeDir, "scan.json")
	var job scanJob
	err = recovery.Read(path, &job)
	fresh := os.IsNotExist(err)
	if fresh {
		files, err := ioutil.ReadDir(o.FullResumeDir)
		if err != nil || len(files) != 0 {
			return fmt.Errorf("missing scan manifest in existing recovery directory")
		}
	} else if err != nil || job.Complete || job.Scope == "" {
		return fmt.Errorf("corrupt or completed scan manifest")
	} else if job.Format != protocol.MChangeFormat {
		// The old converter may already have rounded non-key fields on completed pages.
		return fmt.Errorf("missing or incompatible mchange format: start a fresh copy with an empty destination database and a new full.resume.dir")
	}

	src, err := utils.CreateDynamoSession(o.LogLevel)
	if err != nil {
		return err
	}
	tables, err := describeSources(src, names)
	if err != nil {
		return err
	}
	conn, err := utils.NewMongoCommunityConn(o.TargetAddress, utils.ConnectModePrimary, true)
	if err != nil {
		return fmt.Errorf("destination connection failed (%T)", err)
	}
	defer conn.Close()
	db := resumeDatabase(conn.Client, o.Id)
	if fresh {
		if err := initCollections(db, tables); err != nil {
			return err
		}
	}
	ids, err := collectionIDs(db)
	if err != nil {
		return err
	}
	if len(ids) != len(names) {
		return fmt.Errorf("destination collection list changed")
	}
	for _, name := range names {
		if ids[name] == "" {
			return fmt.Errorf("missing collection %s", name)
		}
	}
	scope := scanScope(o, tables, ids)
	if !fresh && job.Scope != scope {
		return fmt.Errorf("scan configuration, source or destination changed")
	}
	// Initialize every segment before publishing the manifest. A missing file
	// on restart is then distinguishable from a segment that never started.
	for _, name := range names {
		for n := int64(0); n < int64(o.FullReadConcurrency); n++ {
			p := pageState{Scope: scope, Table: name, Segment: n}
			if fresh {
				if _, err := recovery.Save(p.path(o.FullResumeDir), p); err != nil {
					return err
				}
			} else if _, err := readPage(p.path(o.FullResumeDir), p); err != nil {
				return err
			}
		}
	}
	if fresh {
		job = scanJob{Format: protocol.MChangeFormat, Scope: scope}
		if _, err := recovery.Save(path, job); err != nil {
			return err
		}
	}

	scan := func(ctx context.Context, input *dynamodb.ScanInput) (*dynamodb.ScanOutput, error) {
		return src.ScanWithContext(ctx, input)
	}
	for _, table := range tables {
		name := *table.TableName
		// Reissuing CreateIndexes also verifies the selected primary key on
		// restart. The target must remain exclusive for the entire copy.
		w := writer.NewMongoCommunityWriter(o.TargetType, o.TargetAddress, utils.NS{Database: o.Id, Collection: name})
		if w == nil {
			return fmt.Errorf("cannot open index writer for %s", name)
		}
		err = w.CreateTable(table)
		w.Close()
		if err != nil {
			return fmt.Errorf("index creation failed for %s (%T)", name, err)
		}
		if err := copyTable(scan, db.Collection(name), table, scope); err != nil {
			return fmt.Errorf("copy %s: %w", name, err)
		}
	}
	tables, err = describeSources(src, names)
	if err != nil {
		return err
	}
	ids, err = collectionIDs(db)
	if err != nil || scanScope(o, tables, ids) != scope {
		return fmt.Errorf("cannot confirm source and destination identities after copy")
	}
	job.Complete = true
	_, err = recovery.Save(path, job)
	return err
}
