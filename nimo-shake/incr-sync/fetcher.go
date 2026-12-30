package incr_sync

import (
	"fmt"
	"time"

	"nimo-shake/checkpoint"
	utils "nimo-shake/common"
	conf "nimo-shake/configure"
	"nimo-shake/qps"

	"github.com/aws/aws-sdk-go/service/dynamodbstreams"
	LOG "nimo-shake/third_party/log4go"
)

const (
	FetcherInterval = 60 // seconds
)

type Fetcher struct {
	dynamoClient *dynamodbstreams.DynamoDBStreams
	table        string
	stream       *dynamodbstreams.Stream
	shardChan    chan *utils.ShardNode
	ckptWriter   checkpoint.Writer
	metric       *utils.ReplicationMetric
}

func NewFetcher(table string, stream *dynamodbstreams.Stream, shardChan chan *utils.ShardNode, ckptWriter checkpoint.Writer, metric *utils.ReplicationMetric) *Fetcher {
	// create dynamo stream client
	dynamoStreamSession, err := utils.CreateDynamoStreamSession(conf.Options.LogLevel)
	if err != nil {
		LOG.Error("create dynamodb stream session failed[%v]", err)
		return nil
	}

	return &Fetcher{
		dynamoClient: dynamoStreamSession,
		table:        table,
		stream:       stream,
		shardChan:    shardChan,
		ckptWriter:   ckptWriter,
		metric:       metric,
	}
}

func (f *Fetcher) Run() {
	md5Map := make(map[string]uint64)
	tableEpoch := make(map[string]int) // GlobalFetcherMoreFlag, restore previous epoch

	qos := qps.StartQoS(10)
	defer qos.Close()

	timer := time.NewTicker(FetcherInterval * time.Second)
	defer timer.Stop()
	for ; ; <-timer.C {
		if err := f.runOnce(md5Map, tableEpoch, qos); err != nil {
			LOG.Crashf("table %s stream discovery: %v", f.table, err)
			return
		}
	}
}

func (f *Fetcher) runOnce(md5Map map[string]uint64, tableEpoch map[string]int, qos *qps.Qos) error {
	shardList := make([]*utils.ShardNode, 0)
	// LOG.Debug("fetch table[%v] stream", table)

	preEpoch := tableEpoch[f.table]

	var allShards []*dynamodbstreams.Shard
	var lastShardIdString *string = nil
	for {
		var describeStreamInput *dynamodbstreams.DescribeStreamInput
		if lastShardIdString != nil {
			describeStreamInput = &dynamodbstreams.DescribeStreamInput{
				StreamArn:             f.stream.StreamArn,
				ExclusiveStartShardId: lastShardIdString,
			}
		} else {
			describeStreamInput = &dynamodbstreams.DescribeStreamInput{
				StreamArn: f.stream.StreamArn,
			}
		}

		// limit qos of api DescribeStreamInput
		<-qos.Bucket

		desStream, err := f.dynamoClient.DescribeStream(describeStreamInput)
		if err != nil {
			return fmt.Errorf("describe stream %s: %w", *f.stream.StreamArn, err)
		}
		if *desStream.StreamDescription.StreamStatus != dynamodbstreams.StreamStatusEnabled {
			return fmt.Errorf("stream %s disabled", *f.stream.StreamArn)
		}

		allShards = append(allShards, desStream.StreamDescription.Shards...)

		if desStream.StreamDescription.LastEvaluatedShardId == nil {
			break
		} else {
			lastShardIdString = desStream.StreamDescription.LastEvaluatedShardId
			LOG.Info("table[%v] have next shardId,LastEvaluatedShardId[%v]",
				f.table, *desStream.StreamDescription.LastEvaluatedShardId)
		}
	}
	LOG.Info("fetch.Run table[%v] allShards(len:%d)[%v]", f.table, len(allShards), allShards)

	inventory, err := checkpoint.IndexShards(allShards)
	if err != nil {
		return err
	}
	rootNode := utils.BuildShardTree(allShards, f.table, *f.stream.StreamArn)
	md5 := utils.CalMd5(rootNode)

	GlobalFetcherLock.Lock()
	curEpoch := GlobalFetcherMoreFlag[f.table]
	GlobalFetcherLock.Unlock()

	if last, ok := md5Map[f.table]; ok && last == md5 && preEpoch == curEpoch {
		return nil
	}

	// extract checkpoint from mongodb
	ckptSingleMap, err := f.ckptWriter.ExtractSingleCheckpoint(f.table)
	if err != nil {
		return fmt.Errorf("extract checkpoint: %w", err)
	} else {
		LOG.Info("table:[%v] ckptSingleMap:[%v]", f.table, ckptSingleMap)
	}

	if tree, err := utils.PrintShardTree(rootNode); err != nil {
		LOG.Info("table[%v] traverse to print tree failed[%v]", f.table, err)
	} else {
		LOG.Info("traverse stream tree for table[%v](father->child): \n-----\n%v\n-----", f.table, tree)
	}

	if err := checkCoverage(*f.stream.StreamArn, inventory, ckptSingleMap); err != nil {
		return err
	}
	// With a disk journal, capture children while their parent drains.
	// The executor still waits for the parent's committed completion.
	stopAtParent := utils.StopTraverseSonErr
	if conf.Options.Spool {
		stopAtParent = nil
	}
	// traverse shards
	err = utils.TraverseShard(rootNode, func(node *utils.ShardNode) error {
		LOG.Info("traverse shard[%v]", *node.Shard.ShardId)
		id := *node.Shard.ShardId
		var father string
		if node.Shard.ParentShardId != nil {
			father = *node.Shard.ParentShardId
		}

		ckpt, ok := ckptSingleMap[id]
		if !ok {
			// insert checkpoint
			newCkpt := &checkpoint.Checkpoint{
				StreamArn:      *f.stream.StreamArn,
				ShardId:        id,
				SequenceNumber: *node.Shard.SequenceNumberRange.StartingSequenceNumber,
				Status:         checkpoint.StatusPrepareProcess,
				WorkerId:       "unknown",
				FatherId:       father,
				IteratorType:   checkpoint.IteratorTypeTrimHorizon,
				UpdateDate:     "", // empty at first
			}
			if err := f.ckptWriter.Insert(newCkpt, f.table); err != nil {
				return err
			}
			shardList = append(shardList, node)
			LOG.Info("insert new checkpoint: %v ckptSingleMap[id]:%v", *newCkpt, ckptSingleMap[id])
			return stopAtParent
		}
		switch ckpt.Status {
		case checkpoint.StatusNoNeedProcess:
			LOG.Info("no need to process: %v", *ckpt)
			return nil
		case checkpoint.StatusPrepareProcess:
			LOG.Info("status already in prepare: %v", *ckpt)
			shardList = append(shardList, node)
			return stopAtParent
		case checkpoint.StatusInProcessing:
			LOG.Info("status already in processing: %v", *ckpt)
			shardList = append(shardList, node)
			return stopAtParent
		case checkpoint.StatusNotProcess:
			fallthrough
		case checkpoint.StatusWaitFather:
			LOG.Info("status need to process: %v", *ckpt)
			ckpt.SequenceNumber = *node.Shard.SequenceNumberRange.StartingSequenceNumber
			ckpt.Status = checkpoint.StatusPrepareProcess
			ckpt.IteratorType = checkpoint.IteratorTypeTrimHorizon
			if err := f.ckptWriter.Update(ckpt.ShardId, ckpt, f.table); err != nil {
				return err
			}
			shardList = append(shardList, node)
			return stopAtParent
		case checkpoint.StatusDone:
			LOG.Info("already done: %v", *ckpt)
			return nil
		default:
			return fmt.Errorf("unknown checkpoint status[%v]", ckpt.Status)
		}
	})
	if err != nil {
		return fmt.Errorf("traverse shard tree: %w", err)
	}

	// Cache only a fully validated discovery.
	md5Map[f.table] = md5
	tableEpoch[f.table] = curEpoch
	// dispatch shard list
	for _, shard := range shardList {
		LOG.Info("need to dispatch shard[%v]", *shard.Shard.ShardId)
		f.shardChan <- shard
	}
	return nil
}

func checkCoverage(arn string, present map[string]*dynamodbstreams.Shard, saved map[string]*checkpoint.Checkpoint) error {
	if err := checkpoint.CheckParents(arn, present, saved); err != nil {
		return err
	}
	for id, c := range saved {
		if present[id] == nil && !checkpoint.IsStatusNoNeedProcess(c.Status) {
			return fmt.Errorf("unfinished shard %s no longer available", id)
		}
	}
	return nil
}
