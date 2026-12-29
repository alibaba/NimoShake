package checkpoint

import (
	"fmt"
	"time"

	"nimo-shake/common"
	"nimo-shake/filter"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/dynamodb"
	"github.com/aws/aws-sdk-go/service/dynamodbstreams"
	LOG "nimo-shake/third_party/log4go"
)

// CheckCkpt validates the saved shard positions against the current stream of
// each pinned table. The caller must also check the returned ARNs with CheckScope.
func CheckCkpt(ckptWriter Writer, tables []string, db *dynamodb.DynamoDB,
	dynamoStreams *dynamodbstreams.DynamoDBStreams) (bool, map[string]*dynamodbstreams.Stream, error) {
	// fetch target checkpoint status table
	status, err := ckptWriter.FindStatus()
	if err != nil {
		return false, nil, fmt.Errorf("find checkpoint status failed[%v]", err)
	}
	// An interrupted job may leave shard data without a status record.
	if status == CheckpointStatusValueEmpty && conversionFormat() != "" {
		if err := RequireFreshStore(ckptWriter); err != nil {
			return false, nil, fmt.Errorf("%v: %w", formatError(), err)
		}
	}
	// need full sync if status != CheckpointStatusValueIncrSync which means last time sync isn't incr sync
	if status != CheckpointStatusValueIncrSync {
		LOG.Info("checkpoint status[%v] != %v, need full sync", status, CheckpointStatusValueIncrSync)
		return false, nil, nil
	}

	// extract checkpoint from mongodb, map[tableName] = (map[shardId] = checkpoint element)
	ckptMap, err := ckptWriter.ExtractCheckpoint()
	if err != nil {
		LOG.Error("extract checkpoint failed[%v]", err)
		return false, nil, err
	}
	LOG.Info("found checkpoints for %d tables", len(ckptMap))

	// ListStreams can include retired streams in any order. Only the ARN
	// reported by the table can be used to resume its saved positions.
	streamMap := make(map[string]*dynamodbstreams.Stream, len(tables))
	for _, name := range tables {
		out, err := db.DescribeTable(&dynamodb.DescribeTableInput{TableName: aws.String(name)})
		if err != nil {
			return false, nil, fmt.Errorf("describe table %q for resume: %w", name, err)
		}
		if out == nil || out.Table == nil || aws.StringValue(out.Table.LatestStreamArn) == "" {
			return false, nil, fmt.Errorf("no current stream for table %q", name)
		}
		if spec := out.Table.StreamSpecification; spec != nil && !aws.BoolValue(spec.StreamEnabled) {
			return false, nil, fmt.Errorf("stream disabled for table %q", name)
		}
		stream := &dynamodbstreams.Stream{
			TableName:   aws.String(name),
			StreamArn:   out.Table.LatestStreamArn,
			StreamLabel: out.Table.LatestStreamLabel,
		}
		ok, err := CheckSingleStream(stream, dynamoStreams, ckptMap)
		if err != nil || !ok {
			return false, nil, err
		}
		streamMap[name] = stream
	}

	for key := range ckptMap {
		if _, ok := streamMap[key]; !ok {
			LOG.Info("table[%v] not exist on streams", key)
			return false, nil, nil
		}
	}
	return true, streamMap, nil
}

// CheckSingleStream check ckptMap[*stream.TableName] shards sequence number is not expired(deleted)
func CheckSingleStream(stream *dynamodbstreams.Stream, dynamoStreams *dynamodbstreams.DynamoDBStreams,
	ckptMap map[string]map[string]*Checkpoint) (bool, error) {

	// check table exists on checkpoint map
	ckptInnerMap, ok := ckptMap[*stream.TableName]
	if !ok || len(ckptInnerMap) == 0 {
		LOG.Warn("collection[%v] isn't exist on checkpoint map", *stream.TableName)
		// Still check for missing parents before allowing a new full copy.
	}

	var allShards []*dynamodbstreams.Shard

	var lastShardIdString *string = nil
	for {
		var describeStreamInput *dynamodbstreams.DescribeStreamInput
		if lastShardIdString != nil {
			describeStreamInput = &dynamodbstreams.DescribeStreamInput{
				StreamArn:             stream.StreamArn,
				ExclusiveStartShardId: lastShardIdString,
			}
		} else {
			describeStreamInput = &dynamodbstreams.DescribeStreamInput{
				StreamArn: stream.StreamArn,
			}
		}
		describeResult, err := dynamoStreams.DescribeStream(describeStreamInput)
		if err != nil {
			return false, fmt.Errorf("describe stream[%v] with table[%v] failed[%v]", stream.StreamArn,
				stream.TableName, err)
		}
		if describeResult == nil || describeResult.StreamDescription == nil ||
			aws.StringValue(describeResult.StreamDescription.StreamStatus) != dynamodbstreams.StreamStatusEnabled {
			// stream is disabled
			return false, nil
		}

		allShards = append(allShards, describeResult.StreamDescription.Shards...)

		if describeResult.StreamDescription.LastEvaluatedShardId == nil {
			break
		} else {
			lastShardIdString = describeResult.StreamDescription.LastEvaluatedShardId
			LOG.Info("table[%v] have next shardId,LastEvaluatedShardId[%v]",
				*stream.TableName, *describeResult.StreamDescription.LastEvaluatedShardId)
		}
	}

	shardMap, err := IndexShards(allShards)
	if err != nil {
		return false, err
	}
	if err := CheckParents(*stream.StreamArn, shardMap, ckptInnerMap); err != nil {
		// Returning false, nil can start a new full copy and drop checkpoints.
		return false, fmt.Errorf("table %s: %w", *stream.TableName, err)
	}
	if len(ckptInnerMap) == 0 {
		return false, nil
	}
	LOG.Info("dynamo stream shard map: %v", shardMap)

	// check shards exist
	for key, ckpt := range ckptInnerMap {
		if shard, ok := shardMap[key]; !ok {
			LOG.Warn("collection[%v] with shard[%v] isn't exist on the stream, status[%v]", *stream.TableName,
				key, ckpt.Status)
			if !IsStatusNoNeedProcess(ckpt.Status) {
				return false, nil
			}
		} else if ckpt.Status == StatusInProcessing && sequenceAfter(*shard.SequenceNumberRange.StartingSequenceNumber, ckpt.SequenceNumber) &&
			ckpt.SequenceNumber != "" {
			LOG.Warn("collection[%v] with shard[%v] shard.StartingSequenceNumber[%v] > checkpoint.SequenceNumber[%v]",
				*stream.TableName, key, *shard.SequenceNumberRange.StartingSequenceNumber, ckpt.SequenceNumber)
			return false, nil
		}
	}

	return true, nil
}

// write new checkpoint before full sync
func PrepareFullSyncCkpt(ckptManager Writer, dynamoSession *dynamodb.DynamoDB,
	dynamoStreams *dynamodbstreams.DynamoDBStreams) (map[string]*dynamodbstreams.Stream, error) {
	// fetch source tables
	sourceTableList, err := utils.FetchTableList(dynamoSession)
	if err != nil {
		return nil, fmt.Errorf("fetch dynamodb table list failed[%v]", err)
	}

	// filter
	sourceTableList, err = filter.SelectTables(sourceTableList)
	if err != nil {
		return nil, err
	}
	sourceTableMap := utils.StringListToMap(sourceTableList)

	LOG.Info("traverse current streams")
	// traverse streams to check whether all streams enabled
	var lastEvaluateString *string = nil
	for {
		var listStreamInput *dynamodbstreams.ListStreamsInput
		if lastEvaluateString != nil {
			listStreamInput = &dynamodbstreams.ListStreamsInput{ExclusiveStartStreamArn: lastEvaluateString}
		} else {
			listStreamInput = &dynamodbstreams.ListStreamsInput{}
		}
		streamList, err := dynamoStreams.ListStreams(listStreamInput)
		if err != nil {
			return nil, fmt.Errorf("fetch dynamodb stream list failed[%v]", err)
		}

		LOG.Info("PrepareFullSyncCkpt streamList[%v]", streamList)

		for _, stream := range streamList.Streams {
			LOG.Info("check stream with table[%v]", *stream.TableName)
			if filter.IsFilter(*stream.TableName) {
				continue
			}
			describeStreamResult, err := dynamoStreams.DescribeStream(&dynamodbstreams.DescribeStreamInput{
				StreamArn: stream.StreamArn,
			})
			if err != nil {
				return nil, fmt.Errorf("describe stream[%v] with table[%v] failed[%v]", *stream.StreamArn,
					*stream.TableName, err)
			}

			if *describeStreamResult.StreamDescription.StreamStatus == "DISABLED" {
				// stream is disabled
				continue
			}

			// remove from sourceTableMap marks this stream already enabled
			delete(sourceTableMap, *stream.TableName)
		}

		LOG.Info("PrepareFullSyncCkpt after traverse current streams")

		if streamList.LastEvaluatedStreamArn == nil {
			// end
			break
		} else {
			lastEvaluateString = streamList.LastEvaluatedStreamArn
		}
	}

	if len(sourceTableMap) != 0 {
		LOG.Info("enable and marks streams: %v", sourceTableMap)
		// enable and marks new stream
		for table := range sourceTableMap {
			_, err := dynamoSession.UpdateTable(&dynamodb.UpdateTableInput{
				TableName: aws.String(table),
				StreamSpecification: &dynamodb.StreamSpecification{
					StreamEnabled:  aws.Bool(true),
					StreamViewType: aws.String(StreamViewType),
				},
			})
			if err != nil {
				return nil, fmt.Errorf("enable stream for table[%v] failed[%v]", table, err)
			}
		}

		LOG.Info("wait 30 seconds for new streams created[%v]...", sourceTableMap)
		time.Sleep(30 * time.Second) // wait new stream created
	}

	// re-create a new map to mark whether current table exists on the target checkpoint table
	sourceCkptTableMap := utils.StringListToMap(sourceTableList)

	LOG.Info("traverse all streams: %v", sourceCkptTableMap)
	streamMap := make(map[string]*dynamodbstreams.Stream)
	// traverse streams
	lastEvaluateString = nil
	for {
		var listStreamInput *dynamodbstreams.ListStreamsInput
		if lastEvaluateString != nil {
			listStreamInput = &dynamodbstreams.ListStreamsInput{ExclusiveStartStreamArn: lastEvaluateString}
		} else {
			listStreamInput = &dynamodbstreams.ListStreamsInput{}
		}
		streamList, err := dynamoStreams.ListStreams(listStreamInput)
		if err != nil {
			return nil, fmt.Errorf("fetch dynamodb stream list failed[%v]", err)
		}

		for _, stream := range streamList.Streams {
			if filter.IsFilter(*stream.TableName) {
				LOG.Info("table[%v] filtered", *stream.TableName)
				continue
			}
			LOG.Info("check checkpoint stream with table[%v]", *stream.TableName)

			preDescribeStreamResult, preErr := dynamoStreams.DescribeStream(&dynamodbstreams.DescribeStreamInput{
				StreamArn: stream.StreamArn,
			})
			if preErr != nil {
				return nil, fmt.Errorf("describe stream[%v] with table[%v] failed[%v]", stream.StreamArn,
					stream.TableName, preErr)
			}
			if aws.StringValue(preDescribeStreamResult.StreamDescription.StreamStatus) != dynamodbstreams.StreamStatusEnabled {
				// stream is disabled
				LOG.Info("stream with table[%v] disabled", *stream.TableName)
				continue
			}
			if _, ok := sourceCkptTableMap[*stream.TableName]; !ok {
				return nil, fmt.Errorf("ambiguous enabled streams for %s", *stream.TableName)
			}
			delete(sourceCkptTableMap, *stream.TableName)

			// add into steamMap which will be used in incr-sync fetcher
			streamMap[*stream.TableName] = stream

			var allShards []*dynamodbstreams.Shard
			var lastShardIdString *string = nil
			for {
				var describeStreamInput *dynamodbstreams.DescribeStreamInput
				if lastShardIdString != nil {
					describeStreamInput = &dynamodbstreams.DescribeStreamInput{
						StreamArn:             stream.StreamArn,
						ExclusiveStartShardId: lastShardIdString,
					}
				} else {
					describeStreamInput = &dynamodbstreams.DescribeStreamInput{
						StreamArn: stream.StreamArn,
					}
				}
				describeStreamResult, err := dynamoStreams.DescribeStream(describeStreamInput)

				if err != nil {
					return nil, fmt.Errorf("describe stream[%v] with table[%v] failed[%v]", stream.StreamArn,
						stream.TableName, err)
				}

				allShards = append(allShards, describeStreamResult.StreamDescription.Shards...)

				if describeStreamResult.StreamDescription.LastEvaluatedShardId == nil {
					break
				} else {
					lastShardIdString = describeStreamResult.StreamDescription.LastEvaluatedShardId
					LOG.Info("table[%v] have next shardId,LastEvaluatedShardId[%v]",
						*stream.TableName, *describeStreamResult.StreamDescription.LastEvaluatedShardId)
				}
			}
			LOG.Info("PrepareFullSyncCkpt table[%v] allShards[%v]", *stream.TableName, allShards)

			if len(allShards) == 0 {
				return nil, fmt.Errorf("no shards for table %s", *stream.TableName)
			}
			// traverse shard
			LOG.Info("table[%v] doesn't have checkpoint, try to insert", *stream.TableName)
			inventory, err := IndexShards(allShards)
			if err != nil {
				return nil, err
			}
			if err := recordBaselineParents(ckptManager, *stream.TableName, *stream.StreamArn, inventory); err != nil {
				return nil, err
			}
			rootNode := utils.BuildShardTree(allShards, *stream.TableName,
				*stream.StreamArn)

			if tree, err := utils.PrintShardTree(rootNode); err != nil {
				LOG.Info("table[%v] traverse to print tree failed[%v]", *stream.TableName, err)
			} else {
				LOG.Info("traverse stream tree for table[%v]: \n-----\n%v\n-----", *stream.TableName, tree)
			}

			err = utils.TraverseShard(rootNode, func(node *utils.ShardNode) error {
				var father string
				if node.Shard.ParentShardId != nil {
					father = *node.Shard.ParentShardId
				}
				ckpt := &Checkpoint{
					StreamArn:      *stream.StreamArn,
					ShardId:        *node.Shard.ShardId,
					FatherId:       father,
					SequenceNumber: "",
					Status:         StatusNotProcess,
					WorkerId:       "unknown-worker",
					IteratorType:   IteratorTypeAtSequence,
				}

				LOG.Info("TraverseShard ShardId[%s] FatherId[%v] begin", *node.Shard.ShardId, father)
				if node.Shard.SequenceNumberRange.EndingSequenceNumber != nil {
					// shard already closed
					ckpt.Status = StatusNoNeedProcess
					LOG.Info("insert table[%v] checkpoint[%v]: %v", *stream.TableName, *ckpt, ckpt.Status)
					return ckptManager.Insert(ckpt, *stream.TableName)
				} else {
					ckpt.Status = StatusPrepareProcess
					ckpt.IteratorType = IteratorTypeLatest
					outShardIt, err := dynamoStreams.GetShardIterator(&dynamodbstreams.GetShardIteratorInput{
						ShardId:           node.Shard.ShardId,
						ShardIteratorType: aws.String(IteratorTypeLatest),
						StreamArn:         stream.StreamArn,
					})
					if err != nil {
						return fmt.Errorf("construct shard[%v] iterator failed[%v]", node.Shard.ShardId, err)
					}
					// ckpt.ShardIt = *outShardIt.ShardIterator
					ckpt.ShardIt = InitShardIt

					// fetch sequence number based on first record
					if seq, approximate, err := fetchSeqNumber(outShardIt.ShardIterator, dynamoStreams, node.Table); err != nil {
						return fmt.Errorf("fetch shard[%v] sequence number failed[%v]", node.Shard.ShardId, err)
					} else if seq != "" {
						ckpt.SequenceNumber = seq
						ckpt.ApproximateTime = approximate
					} else {
						// set the shard start sequence number as sequence number if no data return
						ckpt.SequenceNumber = *node.Shard.SequenceNumberRange.StartingSequenceNumber
					}

					// v1.0.4: do not set
					// set shard iterator map which will be used in incr-sync
					// GlobalShardIteratorMap.Set(*node.Shard.ShardId, *outShardIt.ShardIterator)

					LOG.Info("insert table[%v] checkpoint[%v]", *stream.TableName, *ckpt)
					if err = ckptManager.Insert(ckpt, *stream.TableName); err != nil {
						return fmt.Errorf("shard[%v] insert checkpoint failed[%v]", *node.Shard.ShardId, err)
					}

					if len(node.Sons) != 0 {
						LOG.Info("shard[%v] has sons[%v], wait current node finished", *node.Shard.ShardId, node.Sons)
						return utils.StopTraverseSonErr
					}
				}
				return nil
			})
			if err != nil {
				LOG.Crashf("traverse stream tree for table[%v] failed[%v]", *stream.TableName, err)
			}
		}

		if streamList.LastEvaluatedStreamArn == nil {
			// end
			break
		} else {
			lastEvaluateString = streamList.LastEvaluatedStreamArn
		}
	}

	if len(sourceCkptTableMap) > 0 {
		return nil, fmt.Errorf("missing enabled streams for %d selected tables", len(sourceCkptTableMap))
	}
	return streamMap, nil
}

// fetch first sequence number based on given shardIt
func fetchSeqNumber(shardIt *string, dynamoStreams *dynamodbstreams.DynamoDBStreams, table string) (string, string, error) {
	LOG.Info("fetch initial sequence number for table[%v]", table)
	for i := 0; i < 7; i++ {
		records, err := dynamoStreams.GetRecords(&dynamodbstreams.GetRecordsInput{
			ShardIterator: shardIt,
			Limit:         aws.Int64(1),
		})
		if err != nil {
			return "", "", fmt.Errorf("read starting sequence for %s: %w", table, err)
		}

		if len(records.Records) > 0 {
			first := records.Records[0]
			if first == nil || first.Dynamodb == nil || aws.StringValue(first.Dynamodb.SequenceNumber) == "" {
				return "", "", fmt.Errorf("missing starting sequence for %s", table)
			}
			var when string
			if ts := first.Dynamodb.ApproximateCreationDateTime; ts != nil {
				when = ts.String()
			}
			return *first.Dynamodb.SequenceNumber, when, nil
		}
		if records.NextShardIterator == nil {
			return "", "", fmt.Errorf("shard closed while preparing %s", table)
		}
		time.Sleep(1 * time.Second)

		shardIt = records.NextShardIterator
	}

	// what if no data? return empty
	return "", "", nil
}
