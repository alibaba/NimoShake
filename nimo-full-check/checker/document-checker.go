package checker

import (
	"context"
	"encoding/json"
	"fmt"
	checkUtils "nimo-full-check/common"
	conf "nimo-full-check/configure"
	"os"
	"reflect"

	shakeUtils "nimo-shake/common"
	shakeConf "nimo-shake/configure"
	"nimo-shake/protocol"
	shakeQps "nimo-shake/qps"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/dynamodb"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo/options"
	LOG "nimo-shake/third_party/log4go"
)

func convertToMap(data interface{}) interface{} {
	if data == nil {
		return nil
	}

	switch v := data.(type) {
	case map[string]interface{}:
		result := make(map[string]interface{})
		for k, val := range v {
			result[k] = convertToMap(val)
		}
		return result

	case primitive.M:
		result := make(map[string]interface{})
		for k, val := range v {
			result[k] = convertToMap(val)
		}
		return result

	case primitive.D:
		result := make(map[string]interface{})
		for _, elem := range v {
			result[elem.Key] = convertToMap(elem.Value)
		}
		return result

	case primitive.ObjectID, protocol.Set:
		return v

	case primitive.Binary:
		// return binary data directly, let dynamodbattribute.Marshal handle it correctly
		return v.Data

	case []interface{}:
		newSlice := make([]interface{}, 0, len(v))
		for _, item := range v {
			newSlice = append(newSlice, convertToMap(item))
		}
		return newSlice

	case primitive.A:
		newSlice := make([]interface{}, 0, len(v))
		for _, item := range v {
			newSlice = append(newSlice, convertToMap(item))
		}
		return newSlice

	default:
		// use reflection to handle other slice types (e.g., []string, []int, etc.)
		rv := reflect.ValueOf(data)
		if rv.Kind() == reflect.Slice {
			// keep []byte unchanged, do not convert to []interface{}
			if rv.Type().Elem().Kind() == reflect.Uint8 {
				return data
			}
			length := rv.Len()
			result := make([]interface{}, length)
			for i := 0; i < length; i++ {
				result[i] = convertToMap(rv.Index(i).Interface())
			}
			return result
		}
		return v
	}
}

const (
	fetcherChanSize = 512
	parserChanSize  = 4096
)

type KeyUnion struct {
	name  string
	tp    string
	union string
}

type DocumentChecker struct {
	id                 int
	ns                 shakeUtils.NS
	sourceConn         *dynamodb.DynamoDB
	mongoClient        *shakeUtils.MongoCommunityConn
	fetcherChan        chan *dynamodb.ScanOutput   // chan between fetcher and parser (for mongodb mode)
	fetcherMongoChan   chan map[string]interface{} // chan between fetcher and parser (for dynamodb mode)
	parserChan         chan protocol.RawData       // chan between parser and writer
	converter          protocol.Converter          // converter
	sampler            *Sample                     // use to sample
	primaryKeyWithType KeyUnion
	sortKeyWithType    KeyUnion
}

func NewDocumentChecker(id int, table string, dynamoSession *dynamodb.DynamoDB, mongoClient *shakeUtils.MongoCommunityConn) *DocumentChecker {
	converter := protocol.NewConverter(conf.Opts.ConvertType)
	if converter == nil {
		LOG.Error("documentChecker[%v] with table[%v] create converter failed", id, table)
		return nil
	}

	return &DocumentChecker{
		id:          id,
		sourceConn:  dynamoSession,
		mongoClient: mongoClient,
		converter:   converter,
		ns: shakeUtils.NS{
			Collection: table,
			Database:   conf.Opts.Id,
		},
	}
}

func (dc *DocumentChecker) String() string {
	return fmt.Sprintf("documentChecker[%v] with table[%s]", dc.id, dc.ns)
}

func (dc *DocumentChecker) Run() {
	// check outline
	if err := dc.checkOutline(); err != nil {
		LOG.Crashf("%s check outline failed[%v]", dc.String(), err)
	}

	LOG.Info("%s check outline finish, starts checking details with mode[%v]", dc.String(), conf.Opts.CheckMode)

	if conf.Opts.CheckMode == checkUtils.CheckModeMongoDB {
		// MongoDB as baseline: iterate MongoDB, verify against DynamoDB
		dc.runDynamoDBMode()
	} else {
		// DynamoDB as baseline (default mode): iterate DynamoDB, verify against MongoDB
		dc.runMongoDBMode()
	}
}

// runMongoDBMode uses DynamoDB as baseline: iterate DynamoDB, verify against MongoDB
func (dc *DocumentChecker) runMongoDBMode() {
	dc.fetcherChan = make(chan *dynamodb.ScanOutput, fetcherChanSize)
	dc.parserChan = make(chan protocol.RawData, parserChanSize)

	// start fetcher to fetch all data from DynamoDB
	go dc.fetcherDynamoDB()

	// start parser to get data from fetcher and write into executor
	go dc.parserDynamoDB()

	// start executor to check against MongoDB
	dc.executorMongo()
}

// runDynamoDBMode uses MongoDB as baseline: iterate MongoDB, verify against DynamoDB
func (dc *DocumentChecker) runDynamoDBMode() {
	dc.fetcherMongoChan = make(chan map[string]interface{}, fetcherChanSize)
	dc.parserChan = make(chan protocol.RawData, parserChanSize)

	// start fetcher to fetch all data from MongoDB
	go dc.fetcherMongo()

	// start parser to get data from fetcher and write into executor
	go dc.parserMongo()

	// start executor to check against DynamoDB
	dc.executorDynamoDB()
}

func completePage(input *dynamodb.ScanInput, out *dynamodb.ScanOutput) bool {
	if out == nil || out.Count == nil || *out.Count != int64(len(out.Items)) {
		return false
	}
	if out.ScannedCount != nil && (*out.ScannedCount < *out.Count || input.FilterExpression == nil && *out.ScannedCount != *out.Count) {
		return false
	}
	return len(out.LastEvaluatedKey) == 0 || !reflect.DeepEqual(out.LastEvaluatedKey, input.ExclusiveStartKey)
}

func (dc *DocumentChecker) fetcherDynamoDB() {
	LOG.Info("%s start fetcherDynamoDB", dc.String())

	qos := shakeQps.StartQoS(int(conf.Opts.QpsFull))
	defer qos.Close()

	// init nil
	var previousKey map[string]*dynamodb.AttributeValue
	for {
		<-qos.Bucket

		input := &dynamodb.ScanInput{
			ConsistentRead:    aws.Bool(true),
			TableName:         aws.String(dc.ns.Collection),
			ExclusiveStartKey: previousKey,
			Limit:             aws.Int64(conf.Opts.QpsFullBatchNum),
		}
		if conf.Opts.FilterExpression != "" {
			input.FilterExpression = &conf.Opts.FilterExpression
			input.ExpressionAttributeValues = shakeUtils.ParseAttributes(conf.Opts.FilterValues)
		}
		out, err := dc.sourceConn.Scan(input)
		if err != nil {
			// TODO check network error and retry
			LOG.Crashf("%s fetcher scan failed[%v]", dc.String(), err)
		}

		if !completePage(input, out) {
			LOG.Crashf("%s incomplete verification page", dc.String())
		}
		// pass result to parser
		dc.fetcherChan <- out

		previousKey = out.LastEvaluatedKey
		if len(previousKey) == 0 {
			// complete
			break
		}
	}

	LOG.Info("%s close fetcherDynamoDB", dc.String())
	close(dc.fetcherChan)
}

func (dc *DocumentChecker) parserDynamoDB() {
	LOG.Info("%s start parserDynamoDB", dc.String())

	for {
		data, ok := <-dc.fetcherChan
		if !ok {
			break
		}

		LOG.Debug("%s reads data[%v]", dc.String(), data)

		list := data.Items
		for _, ele := range list {
			out, err := dc.converter.Run(ele)
			if err != nil {
				LOG.Crashf("%s source conversion failed[%v]", dc.String(), err)
			}

			// sample
			if dc.sampler.Hit() == false {
				continue
			}

			dc.parserChan <- out.(protocol.RawData)
		}
	}

	LOG.Info("%s close parserDynamoDB", dc.String())
	close(dc.parserChan)
}

func (dc *DocumentChecker) executorMongo() {
	LOG.Info("%s start executorMongo", dc.String())

	diffFile := fmt.Sprintf("%s/%s", conf.Opts.DiffOutputFile, dc.ns.Collection)
	f, err := os.OpenFile(diffFile, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		LOG.Crashf("%s create diff output file[%v] failed", dc.String(), diffFile)
		return
	}

	for {
		data, ok := <-dc.parserChan
		if !ok {
			break
		}

		query, err := dc.mongoKey(data.Data.(map[string]interface{}))
		if err != nil {
			recordComparison(f, data.Data, nil, false, err)
			continue
		}

		// query
		var output, outputMap interface{}
		isSame := true
		err = dc.mongoClient.Client.Database(dc.ns.Database).Collection(dc.ns.Collection).
			FindOne(context.TODO(), query).Decode(&output)
		if err != nil {
			err = fmt.Errorf("target query failed[%v]", err)
			LOG.Error("%s %v", dc.String(), err)
		} else {
			outputMap = convertToMap(output)
			// also convert DynamoDB data types to ensure type consistency on both sides
			dynamoDataConverted := convertToMap(data.Data)
			isSame = interIsEqual(dynamoDataConverted, outputMap)
		}

		recordComparison(f, data.Data, outputMap, isSame, err)
	}

	LOG.Info("%s close executorMongo", dc.String())
	if err := f.Close(); err != nil {
		LOG.Crashf("close difference file failed")
	}

	// remove file if size == 0
	if fi, err := os.Stat(diffFile); err != nil {
		LOG.Warn("stat diffFile[%v] failed[%v]", diffFile, err)
		return
	} else if fi.Size() == 0 {
		if err := os.Remove(diffFile); err != nil {
			LOG.Warn("remove diffFile[%v] failed[%v]", diffFile, err)
		}
	}
}

func (dc *DocumentChecker) checkOutline() error {
	// describe dynamodb table
	out, err := dc.sourceConn.DescribeTable(&dynamodb.DescribeTableInput{
		TableName: aws.String(dc.ns.Collection),
	})
	if err != nil {
		return fmt.Errorf("describe table failed[%v]", err)
	}

	LOG.Info("describe table[%v] result: %v", dc.ns.Collection, out)

	// 1. check total number
	// dynamo count
	dynamoCount := out.Table.ItemCount

	// mongo count
	cnt, err := dc.mongoClient.Client.Database(dc.ns.Database).Collection(dc.ns.Collection).CountDocuments(context.Background(), bson.M{})
	if err != nil {
		return fmt.Errorf("get mongo count failed[%v]", err)
	}

	if conf.Opts.FilterExpression == "" && dynamoCount != nil && *dynamoCount != cnt {
		// return fmt.Errorf("dynamo count[%v] != mongo count[%v]", *dynamoCount, cnt)
		LOG.Warn("dynamo count[%v] != mongo count[%v]", *dynamoCount, cnt)
	}

	// set sampler
	dc.sampler = NewSample(conf.Opts.Sample, cnt)

	// 2. check index
	// TODO

	// parse index
	// parse primary key with sort key
	allIndexes := out.Table.AttributeDefinitions
	primaryIndexes := out.Table.KeySchema

	// parse index type
	parseMap := shakeUtils.ParseIndexType(allIndexes)
	primaryKey, sortKey, err := shakeUtils.ParsePrimaryAndSortKey(primaryIndexes, parseMap)
	if err != nil {
		return fmt.Errorf("parse primary and sort key failed[%v]", err)
	}
	dc.primaryKeyWithType = KeyUnion{
		name:  primaryKey,
		tp:    parseMap[primaryKey],
		union: fmt.Sprintf("%s.%s", primaryKey, parseMap[primaryKey]),
	}
	dc.sortKeyWithType = KeyUnion{
		name:  sortKey,
		tp:    parseMap[sortKey],
		union: fmt.Sprintf("%s.%s", sortKey, parseMap[sortKey]),
	}

	return nil
}

// ==================== Methods for DynamoDB baseline mode ====================

// fetcherMongo fetches data by iterating through MongoDB
func (dc *DocumentChecker) fetcherMongo() {
	LOG.Info("%s start fetcherMongo", dc.String())

	ctx := context.Background()
	collection := dc.mongoClient.Client.Database(dc.ns.Database).Collection(dc.ns.Collection)

	// use cursor to iterate through MongoDB
	findOptions := options.Find()
	findOptions.SetBatchSize(int32(conf.Opts.QpsFullBatchNum))

	cursor, err := collection.Find(ctx, bson.M{}, findOptions)
	if err != nil {
		LOG.Crashf("%s fetcherMongo find failed[%v]", dc.String(), err)
	}
	defer cursor.Close(ctx)

	for cursor.Next(ctx) {
		var doc bson.M
		if err := cursor.Decode(&doc); err != nil {
			LOG.Crashf("%s fetcherMongo decode failed[%v]", dc.String(), err)
		}

		// convert to map[string]interface{}
		result := make(map[string]interface{})
		for k, v := range doc {
			result[k] = convertToMap(v)
		}

		dc.fetcherMongoChan <- result
	}

	if err := cursor.Err(); err != nil {
		LOG.Crashf("%s fetcherMongo cursor error[%v]", dc.String(), err)
	}

	LOG.Info("%s close fetcherMongo", dc.String())
	close(dc.fetcherMongoChan)
}

// parserMongo parses MongoDB data
func (dc *DocumentChecker) parserMongo() {
	LOG.Info("%s start parserMongo", dc.String())

	for {
		data, ok := <-dc.fetcherMongoChan
		if !ok {
			break
		}

		LOG.Debug("%s parserMongo reads data[%v]", dc.String(), data)

		// sample
		if dc.sampler.Hit() == false {
			continue
		}

		// calculate data size
		dataJson, _ := json.Marshal(data)
		size := len(dataJson)

		dc.parserChan <- protocol.RawData{
			Size: size,
			Data: data,
		}
	}

	LOG.Info("%s close parserMongo", dc.String())
	close(dc.parserChan)
}

// executorDynamoDB uses the MongoDB baseline to find extra or changed target documents.
func (dc *DocumentChecker) executorDynamoDB() {
	LOG.Info("%s start executorDynamoDB", dc.String())
	match, err := shakeUtils.CompileFilter(conf.Opts.FilterExpression, conf.Opts.FilterValues)
	if err != nil {
		LOG.Crashf("%s invalid row filter", dc.String())
	}

	diffFile := fmt.Sprintf("%s/%s", conf.Opts.DiffOutputFile, dc.ns.Collection)
	f, err := os.OpenFile(diffFile, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		LOG.Crashf("%s create diff output file[%v] failed", dc.String(), diffFile)
		return
	}

	qos := shakeQps.StartQoS(int(conf.Opts.QpsFull))
	defer qos.Close()

	for {
		data, ok := <-dc.parserChan
		if !ok {
			break
		}

		mongoData := data.Data.(map[string]interface{})

		key, err := dc.dynamoKey(mongoData)
		if err != nil {
			recordComparison(f, mongoData, nil, false, err)
			continue
		}

		// QPS rate limiting
		<-qos.Bucket

		// query DynamoDB
		result, err := dc.sourceConn.GetItem(&dynamodb.GetItemInput{
			ConsistentRead: aws.Bool(true),
			TableName:      aws.String(dc.ns.Collection),
			Key:            key,
		})

		var dynamoData interface{}
		if err == nil {
			dynamoData, err = dc.sourceDocument(result.Item, match)
		}
		recordComparison(f, mongoData, dynamoData, err == nil && interIsEqual(dynamoData, mongoData), err)
	}

	LOG.Info("%s close executorDynamoDB", dc.String())
	if err := f.Close(); err != nil {
		LOG.Crashf("close difference file failed")
	}

	// remove file if size == 0
	if fi, err := os.Stat(diffFile); err != nil {
		LOG.Warn("stat diffFile[%v] failed[%v]", diffFile, err)
		return
	} else if fi.Size() == 0 {
		if err := os.Remove(diffFile); err != nil {
			LOG.Warn("remove diffFile[%v] failed[%v]", diffFile, err)
		}
	}
}

// Reverse lookups must use the same conversion and row scope as the forward scan.
// A target row outside that scope is an extra row, not a skipped comparison.
func (dc *DocumentChecker) sourceDocument(item map[string]*dynamodb.AttributeValue, match shakeUtils.Predicate) (interface{}, error) {
	if len(item) == 0 || match != nil && !match(item) {
		return nil, fmt.Errorf("dynamodb item not found in the selected scope")
	}
	converted, err := dc.converter.Run(item)
	if err != nil {
		return nil, err
	}
	return converted.(protocol.RawData).Data, nil
}

func (dc *DocumentChecker) mongoKey(doc map[string]interface{}) (bson.M, error) {
	key := bson.M{}
	for _, field := range []string{dc.primaryKeyWithType.name, dc.sortKeyWithType.name} {
		if field == "" {
			continue
		}
		name := shakeConf.ConvertIdFunc(field)
		if doc[name] == nil {
			return nil, fmt.Errorf("missing converted key")
		}
		key[name] = doc[name]
	}
	return key, nil
}

func (dc *DocumentChecker) dynamoKey(doc map[string]interface{}) (map[string]*dynamodb.AttributeValue, error) {
	key := make(map[string]*dynamodb.AttributeValue)
	for _, field := range []string{dc.primaryKeyWithType.name, dc.sortKeyWithType.name} {
		if field == "" {
			continue
		}
		attr, err := keyAttribute(doc[shakeConf.ConvertIdFunc(field)])
		if err != nil {
			return nil, err
		}
		key[field] = attr
	}
	return key, nil
}

// Retain the CLI's diff format for missing, invalid, and unequal documents.
func recordComparison(f *os.File, baseline, target interface{}, same bool, err error) {
	if same && err == nil {
		return
	}
	src, _ := json.Marshal(baseline)
	dst, _ := json.Marshal(target)
	var writeErr error
	if err != nil {
		_, writeErr = fmt.Fprintf(f, "compare src[%s] to dst[%s] failed: %v\n", src, dst, err)
	} else {
		_, writeErr = fmt.Fprintf(f, "src[%s] != dst[%s]\n", src, dst)
	}
	if writeErr != nil {
		LOG.Crashf("write difference file failed")
	}
}
