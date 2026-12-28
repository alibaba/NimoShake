package incr_sync

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"nimo-shake/checkpoint"
	"nimo-shake/common"
	"nimo-shake/configure"
	"nimo-shake/protocol"
	"nimo-shake/writer"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/dynamodb"
	"github.com/aws/aws-sdk-go/service/dynamodbstreams"
	"github.com/stretchr/testify/assert"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

const (
	TestShardId = "test-shard-000"
)

func testEnvOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// TestMongoAddress defaults to the legacy internal endpoint; override with
// NIMO_TEST_SYNC_TARGET for local 4.4 fixture runs.
var TestMongoAddress = testEnvOr("NIMO_TEST_SYNC_TARGET",
	"mongodb://100.81.164.186:31772,100.81.164.186:31771,100.81.164.186:31773")

func TestBatcher(t *testing.T) {
	// test batcher
	var nr int

	oldBatchSize := BatcherNumber
	defer func() { BatcherNumber = oldBatchSize }()

	// simple test
	{
		fmt.Printf("TestBatcher case %d.\n", nr)
		nr++

		converter := protocol.NewConverter("raw")
		assert.Equal(t, true, converter != nil, "should be equal")

		d := &Dispatcher{
			batchChan:    make(chan *dynamodbstreams.Record, 100),
			executorChan: make(chan *ExecuteNode, 100),
			converter:    converter,
			unitTestStr:  "test",
		}
		d.targetWriter = &writer.MongoCommunityWriter{}

		go d.batcher()

		d.batchChan <- &dynamodbstreams.Record{
			EventName: aws.String(EventInsert),
			Dynamodb: &dynamodbstreams.StreamRecord{
				Keys: map[string]*dynamodb.AttributeValue{
					"key": {
						S: aws.String("key_value"),
					},
				},
				NewImage: map[string]*dynamodb.AttributeValue{
					"key": {
						S: aws.String("key_value"),
					},
					"test1": {
						S: aws.String("value1"),
					},
					"test2": {
						N: aws.String("123"),
					},
				},
				SequenceNumber: aws.String("100"),
			},
		}

		node := <-d.executorChan
		// fmt.Println(node)
		assert.Equal(t, EventInsert, node.tp, "should be equal")
		assert.Equal(t, "100", node.lastSequenceNumber, "should be equal")
		assert.Equal(t, 1, len(node.operate), "should be equal")

		close(d.batchChan)
		_, more := <-d.executorChan
		assert.False(t, more, "unexpected extra batch")
	}

	// test different operate
	{
		fmt.Printf("TestBatcher case %d.\n", nr)
		nr++

		converter := protocol.NewConverter("raw")
		assert.Equal(t, true, converter != nil, "should be equal")

		d := &Dispatcher{
			batchChan:    make(chan *dynamodbstreams.Record, 100),
			executorChan: make(chan *ExecuteNode, 100),
			converter:    converter,
			unitTestStr:  "test",
		}
		d.targetWriter = &writer.MongoCommunityWriter{}

		go d.batcher()
		// put 1
		d.batchChan <- &dynamodbstreams.Record{
			EventName: aws.String(EventInsert),
			Dynamodb: &dynamodbstreams.StreamRecord{
				Keys: map[string]*dynamodb.AttributeValue{
					"key": {
						S: aws.String("key_value"),
					},
				},
				NewImage: map[string]*dynamodb.AttributeValue{
					"key": {
						S: aws.String("key_value"),
					},
					"test1": {
						S: aws.String("value1"),
					},
					"test2": {
						N: aws.String("123"),
					},
				},
				SequenceNumber: aws.String("100"),
			},
		}
		// put 2
		d.batchChan <- &dynamodbstreams.Record{
			EventName: aws.String(EventInsert),
			Dynamodb: &dynamodbstreams.StreamRecord{
				Keys: map[string]*dynamodb.AttributeValue{
					"key": {
						S: aws.String("key_value2"),
					},
				},
				NewImage: map[string]*dynamodb.AttributeValue{
					"key": {
						S: aws.String("key_value"),
					},
					"test2": {
						S: aws.String("value2"),
					},
				},
				SequenceNumber: aws.String("101"),
			},
		}
		// remove 3
		d.batchChan <- &dynamodbstreams.Record{
			EventName: aws.String(EventRemove),
			Dynamodb: &dynamodbstreams.StreamRecord{
				Keys: map[string]*dynamodb.AttributeValue{
					"key": {
						S: aws.String("key_value2"),
					},
				},
				OldImage: map[string]*dynamodb.AttributeValue{
					"key": {
						S: aws.String("key_value"),
					},
					"test2": {
						S: aws.String("value2"),
					},
				},
				SequenceNumber: aws.String("102"),
			},
		}

		node := <-d.executorChan
		fmt.Println(node)
		assert.Equal(t, EventInsert, node.tp, "should be equal")
		assert.Equal(t, "101", node.lastSequenceNumber, "should be equal")
		assert.Equal(t, 2, len(node.index), "should be equal")
		assert.Equal(t, 2, len(node.operate), "should be equal")

		node = <-d.executorChan
		fmt.Println(node)
		assert.Equal(t, EventRemove, node.tp, "should be equal")
		assert.Equal(t, "102", node.lastSequenceNumber, "should be equal")
		assert.Equal(t, 1, len(node.index), "should be equal")
		assert.Equal(t, 0, len(node.operate), "should be equal")

		close(d.batchChan)
		_, more := <-d.executorChan
		assert.False(t, more, "unexpected extra batch")
	}

	// overpass batch number
	{
		fmt.Printf("TestBatcher case %d.\n", nr)
		nr++

		converter := protocol.NewConverter("raw")
		assert.Equal(t, true, converter != nil, "should be equal")

		d := &Dispatcher{
			batchChan:    make(chan *dynamodbstreams.Record, 100),
			executorChan: make(chan *ExecuteNode, 100),
			converter:    converter,
			unitTestStr:  "test",
		}
		d.targetWriter = &writer.MongoCommunityWriter{}

		BatcherNumber = 3

		go d.batcher()
		// put 1
		d.batchChan <- &dynamodbstreams.Record{
			EventName: aws.String(EventInsert),
			Dynamodb: &dynamodbstreams.StreamRecord{
				Keys: map[string]*dynamodb.AttributeValue{
					"key": {
						S: aws.String("key_value"),
					},
				},
				NewImage: map[string]*dynamodb.AttributeValue{
					"key": {
						S: aws.String("key_value"),
					},
					"test1": {
						S: aws.String("value1"),
					},
					"test2": {
						N: aws.String("123"),
					},
				},
				SequenceNumber: aws.String("100"),
			},
		}
		// put 2
		d.batchChan <- &dynamodbstreams.Record{
			EventName: aws.String(EventInsert),
			Dynamodb: &dynamodbstreams.StreamRecord{
				Keys: map[string]*dynamodb.AttributeValue{
					"key": {
						S: aws.String("key_value2"),
					},
				},
				NewImage: map[string]*dynamodb.AttributeValue{
					"key": {
						S: aws.String("key_value2"),
					},
					"test2": {
						S: aws.String("value2"),
					},
				},
				SequenceNumber: aws.String("101"),
			},
		}
		// put 3
		d.batchChan <- &dynamodbstreams.Record{
			EventName: aws.String(EventInsert),
			Dynamodb: &dynamodbstreams.StreamRecord{
				Keys: map[string]*dynamodb.AttributeValue{
					"key": {
						S: aws.String("key_value3"),
					},
				},
				NewImage: map[string]*dynamodb.AttributeValue{
					"key": {
						S: aws.String("key_value3"),
					},
					"test3": {
						S: aws.String("value3"),
					},
				},
				SequenceNumber: aws.String("102"),
			},
		}
		// put 3
		d.batchChan <- &dynamodbstreams.Record{
			EventName: aws.String(EventInsert),
			Dynamodb: &dynamodbstreams.StreamRecord{
				Keys: map[string]*dynamodb.AttributeValue{
					"key": {
						S: aws.String("key_value4"),
					},
				},
				NewImage: map[string]*dynamodb.AttributeValue{
					"key": {
						S: aws.String("key_value4"),
					},
					"test4": {
						S: aws.String("value4"),
					},
				},
				SequenceNumber: aws.String("103"),
			},
		}

		node := <-d.executorChan
		// fmt.Println(node)
		assert.Equal(t, EventInsert, node.tp, "should be equal")
		assert.Equal(t, "102", node.lastSequenceNumber, "should be equal")
		assert.Equal(t, 3, len(node.operate), "should be equal")
		assert.Equal(t, 3, len(node.index), "should be equal")

		node = <-d.executorChan
		// fmt.Println(node)
		assert.Equal(t, EventInsert, node.tp, "should be equal")
		assert.Equal(t, "103", node.lastSequenceNumber, "should be equal")
		assert.Equal(t, 1, len(node.operate), "should be equal")
		assert.Equal(t, 1, len(node.index), "should be equal")

		close(d.batchChan)
		_, more := <-d.executorChan
		assert.False(t, more, "unexpected extra batch")
	}

	// test timeout
	{
		fmt.Printf("TestBatcher case %d.\n", nr)
		nr++

		converter := protocol.NewConverter("raw")
		assert.Equal(t, true, converter != nil, "should be equal")

		d := &Dispatcher{
			batchChan:    make(chan *dynamodbstreams.Record, 100),
			executorChan: make(chan *ExecuteNode, 100),
			converter:    converter,
			unitTestStr:  "test",
		}
		d.targetWriter = &writer.MongoCommunityWriter{}

		BatcherNumber = 100

		go d.batcher()
		// put 1
		d.batchChan <- &dynamodbstreams.Record{
			EventName: aws.String(EventInsert),
			Dynamodb: &dynamodbstreams.StreamRecord{
				Keys: map[string]*dynamodb.AttributeValue{
					"key": {
						S: aws.String("key_value"),
					},
				},
				NewImage: map[string]*dynamodb.AttributeValue{
					"key": {
						S: aws.String("key_value"),
					},
					"test1": {
						S: aws.String("value1"),
					},
					"test2": {
						N: aws.String("123"),
					},
				},
				SequenceNumber: aws.String("105"),
			},
		}

		var node *ExecuteNode
		timeout := false
		select {
		case node = <-d.executorChan:
		case <-time.After(time.Second * 5):
			timeout = true
		}
		close(d.batchChan)
		if timeout {
			t.Fatal("batch did not flush on timeout")
		}
		if _, more := <-d.executorChan; more {
			t.Fatal("unexpected extra batch")
		}
		// fmt.Println(node)
		assert.Equal(t, EventInsert, node.tp, "should be equal")
		assert.Equal(t, "105", node.lastSequenceNumber, "should be equal")
		assert.Equal(t, 1, len(node.operate), "should be equal")
		assert.Equal(t, 1, len(node.index), "should be equal")
	}
}

func TestBatcher_Executor(t *testing.T) {
	// test batcher and executor
	var nr int
	old := conf.Options
	defer func() { conf.Options = old }()
	conf.Options = conf.Configuration{TargetType: utils.TargetTypeMongo, TargetAddress: TestMongoAddress, LogLevel: "info"}
	ctx := context.Background()
	targetClient, err := utils.NewMongoCommunityConn(TestMongoAddress, utils.ConnectModePrimary, true)
	if err != nil {
		t.Fatal(err)
	}
	defer targetClient.Close()
	db := targetClient.Client.Database(fmt.Sprintf("test_executor_%d", time.Now().UnixNano()))
	defer db.Drop(ctx)
	coll := db.Collection("utTestCollection")
	resetIndex := func() {
		t.Helper()
		if err := coll.Drop(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := coll.Indexes().CreateOne(ctx, mongo.IndexModel{Keys: bson.D{{Key: "key0", Value: 1}}, Options: options.Index().SetUnique(true)}); err != nil {
			t.Fatal(err)
		}
	}
	lookup := func(key, value string) (bson.M, error) {
		var doc bson.M
		err := coll.FindOne(ctx, bson.M{key: value}).Decode(&doc)
		delete(doc, "_id")
		return doc, err
	}

	// Crashf panics on write failures. Catch only the expected duplicate-key
	// rejection and verify that the executor did not finish the shard.
	checkConflict := func(d *Dispatcher, lastOK string) {
		t.Helper()
		defer d.targetWriter.Close()
		func() {
			defer func() {
				failure := fmt.Sprint(recover())
				assert.Contains(t, failure, "MODIFY")
				assert.Contains(t, failure, "E11000")
			}()
			d.executor()
		}()
		saved, err := d.ckptWriter.Query(TestShardId, d.ns.Collection)
		if err != nil {
			t.Fatal(err)
		}
		assert.Equal(t, checkpoint.StatusInProcessing, saved.Status)
		assert.Equal(t, lastOK, d.checkpointPosition)
		// Periodically flushed checkpoints can lag the in-memory cursor.
		if saved.SequenceNumber != "" {
			assert.Equal(t, lastOK, saved.SequenceNumber)
		}
	}

	// simple test
	{
		fmt.Printf("TestBatcher_Executor case %d.\n", nr)
		nr++

		utils.InitialLogger("", "info", true)

		ckpt := checkpoint.NewFileWriter(t.TempDir())
		err := ckpt.Insert(&checkpoint.Checkpoint{
			ShardId: TestShardId,
			Status:  checkpoint.StatusInProcessing,
		}, "utTestCollection")
		assert.Equal(t, nil, err, "should be equal")

		converter := protocol.NewConverter("raw")
		assert.Equal(t, true, converter != nil, "should be equal")

		d := &Dispatcher{
			shard: &utils.ShardNode{
				Shard: &dynamodbstreams.Shard{ShardId: aws.String(TestShardId)},
				Table: "utTestCollection",
			},
			ckptWriter:   ckpt,
			batchChan:    make(chan *dynamodbstreams.Record, 100),
			executorChan: make(chan *ExecuteNode, 100),
			converter:    converter,
			ns: utils.NS{
				Database:   db.Name(),
				Collection: "utTestCollection",
			},
			unitTestStr: "test",
			metric:      new(utils.ReplicationMetric),
		}
		d.targetWriter = writer.NewWriter(conf.Options.TargetType, conf.Options.TargetAddress, d.ns, conf.Options.LogLevel)
		d.targetWriter.DropTable()

		d.batchChan <- &dynamodbstreams.Record{
			EventName: aws.String(EventInsert),
			Dynamodb: &dynamodbstreams.StreamRecord{
				Keys: map[string]*dynamodb.AttributeValue{
					"key0": {
						S: aws.String("key_value0"),
					},
				},
				NewImage: map[string]*dynamodb.AttributeValue{
					"key0": {
						S: aws.String("key_value0"),
					},
					"test1": {
						S: aws.String("value1"),
					},
					"test2": {
						N: aws.String("123"),
					},
				},
				SequenceNumber: aws.String("100"),
			},
		}

		close(d.batchChan)
		d.batcher()
		d.executor()

		assert.Equal(t, "100", d.checkpointPosition, "should be equal")

		var output bson.M
		output, err = lookup("key0.S", "key_value0")
		assert.Equal(t, nil, err, "should be equal")
		assert.Equal(t, bson.M{
			"key0": bson.M{
				"S": "key_value0",
			},
			"test1": bson.M{
				"S": "value1",
			},
			"test2": bson.M{
				"N": "123",
			},
		}, output, "should be equal")
	}

	{
		fmt.Printf("TestBatcher_Executor case %d.\n", nr)
		nr++

		utils.InitialLogger("", "info", true)

		ckpt := checkpoint.NewFileWriter(t.TempDir())
		err := ckpt.Insert(&checkpoint.Checkpoint{
			ShardId: TestShardId,
			Status:  checkpoint.StatusInProcessing,
		}, "utTestCollection")
		assert.Equal(t, nil, err, "should be equal")

		converter := protocol.NewConverter("raw")
		assert.Equal(t, true, converter != nil, "should be equal")

		d := &Dispatcher{
			shard: &utils.ShardNode{
				Shard: &dynamodbstreams.Shard{ShardId: aws.String(TestShardId)},
				Table: "utTestCollection",
			},
			ckptWriter:   ckpt,
			batchChan:    make(chan *dynamodbstreams.Record, 100),
			executorChan: make(chan *ExecuteNode, 100),
			converter:    converter,
			ns: utils.NS{
				Database:   db.Name(),
				Collection: "utTestCollection",
			},
			unitTestStr: "test",
			metric:      new(utils.ReplicationMetric),
		}
		d.targetWriter = writer.NewWriter(conf.Options.TargetType, conf.Options.TargetAddress, d.ns, conf.Options.LogLevel)
		d.targetWriter.DropTable()

		d.batchChan <- &dynamodbstreams.Record{
			EventName: aws.String(EventInsert),
			Dynamodb: &dynamodbstreams.StreamRecord{
				Keys: map[string]*dynamodb.AttributeValue{
					"key0": {
						S: aws.String("key_value0"),
					},
				},
				NewImage: map[string]*dynamodb.AttributeValue{
					"key0": {
						S: aws.String("key_value0"),
					},
					"test1": {
						S: aws.String("value1"),
					},
					"test2": {
						N: aws.String("123"),
					},
				},
				SequenceNumber: aws.String("100"),
			},
		}
		// put 2
		d.batchChan <- &dynamodbstreams.Record{
			EventName: aws.String(EventInsert),
			Dynamodb: &dynamodbstreams.StreamRecord{
				Keys: map[string]*dynamodb.AttributeValue{
					"key2": {
						S: aws.String("key_value2"),
					},
				},
				NewImage: map[string]*dynamodb.AttributeValue{
					"key2": {
						S: aws.String("key_value2"),
					},
					"test2": {
						S: aws.String("value2"),
					},
				},
				SequenceNumber: aws.String("101"),
			},
		}
		// remove 3
		d.batchChan <- &dynamodbstreams.Record{
			EventName: aws.String(EventRemove),
			Dynamodb: &dynamodbstreams.StreamRecord{
				Keys: map[string]*dynamodb.AttributeValue{
					"key2": {
						S: aws.String("key_value2"),
					},
				},
				OldImage: map[string]*dynamodb.AttributeValue{
					"key2": {
						S: aws.String("key_value2"),
					},
					"test2": {
						S: aws.String("value2"),
					},
				},
				SequenceNumber: aws.String("102"),
			},
		}

		close(d.batchChan)
		d.batcher()
		d.executor()

		assert.Equal(t, "102", d.checkpointPosition, "should be equal")

		var output bson.M
		output, err = lookup("key0.S", "key_value0")
		assert.Equal(t, nil, err, "should be equal")
		assert.Equal(t, bson.M{
			"key0": bson.M{
				"S": "key_value0",
			},
			"test1": bson.M{
				"S": "value1",
			},
			"test2": bson.M{
				"N": "123",
			},
		}, output, "should be equal")

		output, err = lookup("key2.S", "key_value2")
		assert.Equal(t, mongo.ErrNoDocuments, err)
	}

	{
		fmt.Printf("TestBatcher_Executor case %d.\n", nr)
		nr++

		utils.InitialLogger("", "info", true)

		ckpt := checkpoint.NewFileWriter(t.TempDir())
		err := ckpt.Insert(&checkpoint.Checkpoint{
			ShardId: TestShardId,
			Status:  checkpoint.StatusInProcessing,
		}, "utTestCollection")
		assert.Equal(t, nil, err, "should be equal")

		converter := protocol.NewConverter("raw")
		assert.Equal(t, true, converter != nil, "should be equal")

		d := &Dispatcher{
			shard: &utils.ShardNode{
				Shard: &dynamodbstreams.Shard{ShardId: aws.String(TestShardId)},
				Table: "utTestCollection",
			},
			ckptWriter:   ckpt,
			batchChan:    make(chan *dynamodbstreams.Record, 100),
			executorChan: make(chan *ExecuteNode, 100),
			converter:    converter,
			ns: utils.NS{
				Database:   db.Name(),
				Collection: "utTestCollection",
			},
			unitTestStr: "test",
			metric:      new(utils.ReplicationMetric),
		}
		d.targetWriter = writer.NewWriter(conf.Options.TargetType, conf.Options.TargetAddress, d.ns, conf.Options.LogLevel)
		d.targetWriter.DropTable()

		d.batchChan <- &dynamodbstreams.Record{
			EventName: aws.String(EventInsert),
			Dynamodb: &dynamodbstreams.StreamRecord{
				Keys: map[string]*dynamodb.AttributeValue{
					"key0": {
						S: aws.String("key_value0"),
					},
				},
				NewImage: map[string]*dynamodb.AttributeValue{
					"key0": {
						S: aws.String("key_value0"),
					},
					"test1": {
						S: aws.String("value1"),
					},
					"test2": {
						N: aws.String("123"),
					},
				},
				SequenceNumber: aws.String("100"),
			},
		}
		// put 2
		d.batchChan <- &dynamodbstreams.Record{
			EventName: aws.String(EventInsert),
			Dynamodb: &dynamodbstreams.StreamRecord{
				Keys: map[string]*dynamodb.AttributeValue{
					"key2": {
						S: aws.String("key_value2"),
					},
				},
				NewImage: map[string]*dynamodb.AttributeValue{
					"key2": {
						S: aws.String("key_value2"),
					},
					"test2": {
						S: aws.String("value2"),
					},
				},
				SequenceNumber: aws.String("101"),
			},
		}
		// put 3
		d.batchChan <- &dynamodbstreams.Record{
			EventName: aws.String(EventInsert),
			Dynamodb: &dynamodbstreams.StreamRecord{
				Keys: map[string]*dynamodb.AttributeValue{
					"key3": {
						S: aws.String("key_value3"),
					},
				},
				NewImage: map[string]*dynamodb.AttributeValue{
					"key3": {
						S: aws.String("key_value3"),
					},
					"test3": {
						S: aws.String("value3"),
					},
				},
				SequenceNumber: aws.String("105"),
			},
		}

		close(d.batchChan)
		d.batcher()
		d.executor()

		assert.Equal(t, "105", d.checkpointPosition, "should be equal")

		var output bson.M
		output, err = lookup("key0.S", "key_value0")
		assert.Equal(t, nil, err, "should be equal")
		assert.Equal(t, bson.M{
			"key0": bson.M{
				"S": "key_value0",
			},
			"test1": bson.M{
				"S": "value1",
			},
			"test2": bson.M{
				"N": "123",
			},
		}, output, "should be equal")

		output, err = lookup("key3.S", "key_value3")
		assert.Equal(t, nil, err, "should be equal")
		assert.Equal(t, bson.M{
			"key3": bson.M{
				"S": "key_value3",
			},
			"test3": bson.M{
				"S": "value3",
			},
		}, output, "should be equal")
	}

	// test error in bulk
	{
		fmt.Printf("TestBatcher_Executor case %d.\n", nr)
		nr++

		conf.Options.IncreaseExecutorInsertOnDupUpdate = true

		utils.InitialLogger("", "info", true)

		ckpt := checkpoint.NewFileWriter(t.TempDir())
		err := ckpt.Insert(&checkpoint.Checkpoint{
			ShardId: TestShardId,
			Status:  checkpoint.StatusInProcessing,
		}, "utTestCollection")
		assert.Equal(t, nil, err, "should be equal")

		converter := protocol.NewConverter("raw")
		assert.Equal(t, true, converter != nil, "should be equal")

		resetIndex()

		d := &Dispatcher{
			shard: &utils.ShardNode{
				Shard: &dynamodbstreams.Shard{ShardId: aws.String(TestShardId)},
				Table: "utTestCollection",
			},
			ckptWriter:   ckpt,
			batchChan:    make(chan *dynamodbstreams.Record, 100),
			executorChan: make(chan *ExecuteNode, 100),
			converter:    converter,
			ns: utils.NS{
				Database:   db.Name(),
				Collection: "utTestCollection",
			},
			unitTestStr: "test",
			metric:      new(utils.ReplicationMetric),
		}
		d.targetWriter = writer.NewWriter(conf.Options.TargetType, conf.Options.TargetAddress, d.ns, conf.Options.LogLevel)

		d.batchChan <- &dynamodbstreams.Record{
			EventName: aws.String(EventInsert),
			Dynamodb: &dynamodbstreams.StreamRecord{
				Keys: map[string]*dynamodb.AttributeValue{
					"key0": {
						S: aws.String("key_value0"),
					},
				},
				NewImage: map[string]*dynamodb.AttributeValue{
					"key0": {
						S: aws.String("key_value0"),
					},
					"test1": {
						S: aws.String("value1"),
					},
					"test2": {
						N: aws.String("123"),
					},
				},
				SequenceNumber: aws.String("100"),
			},
		}
		// normal key
		d.batchChan <- &dynamodbstreams.Record{
			EventName: aws.String(EventInsert),
			Dynamodb: &dynamodbstreams.StreamRecord{
				Keys: map[string]*dynamodb.AttributeValue{
					"key0": {
						S: aws.String("key_value1"),
					},
				},
				NewImage: map[string]*dynamodb.AttributeValue{
					"key0": {
						S: aws.String("key_value1"),
					},
					"test2": {
						S: aws.String("value2"),
					},
				},
				SequenceNumber: aws.String("102"),
			},
		}
		// duplicate key
		d.batchChan <- &dynamodbstreams.Record{
			EventName: aws.String(EventInsert),
			Dynamodb: &dynamodbstreams.StreamRecord{
				Keys: map[string]*dynamodb.AttributeValue{
					"key0": {
						S: aws.String("key_value0"),
					},
				},
				NewImage: map[string]*dynamodb.AttributeValue{
					"key0": {
						S: aws.String("key_value0"),
					},
					"test1": {
						S: aws.String("value1"),
					},
					"test2": {
						N: aws.String("124"),
					},
				},
				SequenceNumber: aws.String("103"),
			},
		}

		close(d.batchChan)
		d.batcher()
		d.executor()

		assert.Equal(t, "103", d.checkpointPosition, "should be equal")

		var output bson.M
		output, err = lookup("key0.S", "key_value0")
		assert.Equal(t, nil, err, "should be equal")
		assert.Equal(t, bson.M{
			"key0": bson.M{
				"S": "key_value0",
			},
			"test1": bson.M{
				"S": "value1",
			},
			"test2": bson.M{
				"N": "124",
			},
		}, output, "should be equal")
		output, err = lookup("key0.S", "key_value1")
		assert.Equal(t, nil, err, "should be equal")
		assert.Equal(t, bson.M{
			"key0": bson.M{
				"S": "key_value1",
			},
			"test2": bson.M{
				"S": "value2",
			},
		}, output, "should be equal")
	}

	// test error in bulk
	{
		fmt.Printf("TestBatcher_Executor case %d.\n", nr)
		nr++

		utils.InitialLogger("", "debug", true)

		ckpt := checkpoint.NewFileWriter(t.TempDir())
		err := ckpt.Insert(&checkpoint.Checkpoint{
			ShardId: TestShardId,
			Status:  checkpoint.StatusInProcessing,
		}, "utTestCollection")
		assert.Equal(t, nil, err, "should be equal")

		converter := protocol.NewConverter("raw")
		assert.Equal(t, true, converter != nil, "should be equal")

		resetIndex()

		d := &Dispatcher{
			shard: &utils.ShardNode{
				Shard: &dynamodbstreams.Shard{ShardId: aws.String(TestShardId)},
				Table: "utTestCollection",
			},
			ckptWriter:   ckpt,
			batchChan:    make(chan *dynamodbstreams.Record, 100),
			executorChan: make(chan *ExecuteNode, 100),
			converter:    converter,
			ns: utils.NS{
				Database:   db.Name(),
				Collection: "utTestCollection",
			},
			unitTestStr: "test",
			metric:      new(utils.ReplicationMetric),
		}
		d.targetWriter = writer.NewWriter(conf.Options.TargetType, conf.Options.TargetAddress, d.ns, conf.Options.LogLevel)

		d.batchChan <- &dynamodbstreams.Record{
			EventName: aws.String(EventInsert),
			Dynamodb: &dynamodbstreams.StreamRecord{
				Keys: map[string]*dynamodb.AttributeValue{
					"key0": {
						S: aws.String("key_value0"),
					},
				},
				NewImage: map[string]*dynamodb.AttributeValue{
					"key0": {
						S: aws.String("key_value0"),
					},
					"test1": {
						S: aws.String("value1"),
					},
					"test2": {
						N: aws.String("123"),
					},
				},
				SequenceNumber: aws.String("100"),
			},
		}
		// normal key
		d.batchChan <- &dynamodbstreams.Record{
			EventName: aws.String(EventInsert),
			Dynamodb: &dynamodbstreams.StreamRecord{
				Keys: map[string]*dynamodb.AttributeValue{
					"key0": {
						S: aws.String("key_value1"),
					},
				},
				NewImage: map[string]*dynamodb.AttributeValue{
					"key0": {
						S: aws.String("key_value1"),
					},
					"test2": {
						S: aws.String("value2"),
					},
				},
				SequenceNumber: aws.String("102"),
			},
		}
		// duplicate key
		d.batchChan <- &dynamodbstreams.Record{
			EventName: aws.String(EventMODIFY),
			Dynamodb: &dynamodbstreams.StreamRecord{
				Keys: map[string]*dynamodb.AttributeValue{
					"key0": {
						S: aws.String("key_value1"),
					},
				},
				OldImage: map[string]*dynamodb.AttributeValue{
					"key0": {
						S: aws.String("key_value1"),
					},
					"test2": {
						S: aws.String("value2"),
					},
				},
				NewImage: map[string]*dynamodb.AttributeValue{
					"key0": {
						S: aws.String("key_value0"),
					},
					"test1": {
						S: aws.String("value1"),
					},
					"test2": {
						N: aws.String("123"),
					},
				},
				SequenceNumber: aws.String("103"),
			},
		}

		// A unique-key conflict on event 103 must leave the committed
		// position at the end of the successful insert batch.
		close(d.batchChan)
		d.batcher()
		checkConflict(d, "102")

		var output bson.M
		output, err = lookup("key0.S", "key_value0")
		assert.Equal(t, nil, err, "should be equal")
		assert.Equal(t, bson.M{
			"key0": bson.M{
				"S": "key_value0",
			},
			"test1": bson.M{
				"S": "value1",
			},
			"test2": bson.M{
				"N": "123",
			},
		}, output, "should be equal")
		output, err = lookup("key0.S", "key_value1")
		assert.Equal(t, nil, err, "should be equal")
		assert.Equal(t, bson.M{
			"key0": bson.M{
				"S": "key_value1",
			},
			"test2": bson.M{
				"S": "value2",
			},
		}, output, "should be equal")
	}

	// test error in bulk
	{
		fmt.Printf("TestBatcher_Executor case %d.\n", nr)
		nr++

		utils.InitialLogger("", "info", true)

		ckpt := checkpoint.NewFileWriter(t.TempDir())
		err := ckpt.Insert(&checkpoint.Checkpoint{
			ShardId: TestShardId,
			Status:  checkpoint.StatusInProcessing,
		}, "utTestCollection")
		assert.Equal(t, nil, err, "should be equal")

		converter := protocol.NewConverter("raw")
		assert.Equal(t, true, converter != nil, "should be equal")

		resetIndex()

		d := &Dispatcher{
			shard: &utils.ShardNode{
				Shard: &dynamodbstreams.Shard{ShardId: aws.String(TestShardId)},
				Table: "utTestCollection",
			},
			ckptWriter:   ckpt,
			batchChan:    make(chan *dynamodbstreams.Record, 100),
			executorChan: make(chan *ExecuteNode, 100),
			converter:    converter,
			ns: utils.NS{
				Database:   db.Name(),
				Collection: "utTestCollection",
			},
			unitTestStr: "test",
			metric:      new(utils.ReplicationMetric),
		}
		d.targetWriter = writer.NewWriter(conf.Options.TargetType, conf.Options.TargetAddress, d.ns, conf.Options.LogLevel)

		d.batchChan <- &dynamodbstreams.Record{
			EventName: aws.String(EventInsert),
			Dynamodb: &dynamodbstreams.StreamRecord{
				Keys: map[string]*dynamodb.AttributeValue{
					"key0": {
						S: aws.String("v0"),
					},
				},
				NewImage: map[string]*dynamodb.AttributeValue{
					"key0": {
						S: aws.String("v0"),
					},
				},
				SequenceNumber: aws.String("100"),
			},
		}
		// normal key
		d.batchChan <- &dynamodbstreams.Record{
			EventName: aws.String(EventInsert),
			Dynamodb: &dynamodbstreams.StreamRecord{
				Keys: map[string]*dynamodb.AttributeValue{
					"key0": {
						S: aws.String("v1"),
					},
				},
				NewImage: map[string]*dynamodb.AttributeValue{
					"key0": {
						S: aws.String("v1"),
					},
				},
				SequenceNumber: aws.String("102"),
			},
		}
		// normal key
		d.batchChan <- &dynamodbstreams.Record{
			EventName: aws.String(EventInsert),
			Dynamodb: &dynamodbstreams.StreamRecord{
				Keys: map[string]*dynamodb.AttributeValue{
					"key0": {
						S: aws.String("v2"),
					},
				},
				NewImage: map[string]*dynamodb.AttributeValue{
					"key0": {
						S: aws.String("v2"),
					},
				},
				SequenceNumber: aws.String("103"),
			},
		}
		// duplicate key
		d.batchChan <- &dynamodbstreams.Record{
			EventName: aws.String(EventMODIFY),
			Dynamodb: &dynamodbstreams.StreamRecord{
				Keys: map[string]*dynamodb.AttributeValue{
					"key0": {
						S: aws.String("v2"),
					},
				},
				OldImage: map[string]*dynamodb.AttributeValue{
					"key0": {
						S: aws.String("v2"),
					},
				},
				NewImage: map[string]*dynamodb.AttributeValue{
					"key0": {
						S: aws.String("v1"),
					},
				},
				SequenceNumber: aws.String("104"),
			},
		}
		// normal key
		d.batchChan <- &dynamodbstreams.Record{
			EventName: aws.String(EventInsert),
			Dynamodb: &dynamodbstreams.StreamRecord{
				Keys: map[string]*dynamodb.AttributeValue{
					"key0": {
						S: aws.String("v3"),
					},
				},
				NewImage: map[string]*dynamodb.AttributeValue{
					"key0": {
						S: aws.String("v3"),
					},
				},
				SequenceNumber: aws.String("105"),
			},
		}

		close(d.batchChan)
		d.batcher()
		// The failure at 104 must also prevent the queued insert at 105.
		checkConflict(d, "103")

		var output bson.M
		output, err = lookup("key0.S", "v0")
		assert.Equal(t, nil, err, "should be equal")
		assert.Equal(t, bson.M{
			"key0": bson.M{
				"S": "v0",
			},
		}, output, "should be equal")
		output, err = lookup("key0.S", "v1")
		assert.Equal(t, nil, err, "should be equal")
		assert.Equal(t, bson.M{
			"key0": bson.M{
				"S": "v1",
			},
		}, output, "should be equal")
		output, err = lookup("key0.S", "v2")
		assert.Equal(t, nil, err, "should be equal")
		assert.Equal(t, bson.M{
			"key0": bson.M{
				"S": "v2",
			},
		}, output, "should be equal")
		_, err = lookup("key0.S", "v3")
		assert.Equal(t, mongo.ErrNoDocuments, err)
	}
}
