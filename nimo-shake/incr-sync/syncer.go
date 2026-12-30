package incr_sync

import (
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"nimo-shake/checkpoint"
	utils "nimo-shake/common"
	conf "nimo-shake/configure"
	"nimo-shake/protocol"
	"nimo-shake/qps"
	"nimo-shake/recovery"
	"nimo-shake/writer"

	"github.com/aws/aws-sdk-go/service/dynamodbstreams"
	nimo "github.com/gugemichael/nimo4go"
	LOG "nimo-shake/third_party/log4go"
)

const (
	ShardChanSize            = 4096
	WaitFatherFinishInterval = 20 // seconds
	GetRecordsInterval       = 3

	DispatcherBatcherChanSize  = 128
	DispatcherExecuterChanSize = 8

	IncrBatcherTimeout = 1

	EventInsert = "INSERT"
	EventMODIFY = "MODIFY"
	EventRemove = "REMOVE"
)

var (
	GlobalShardMap  = make(map[string]int) // 1: running 2: finish
	GlobalShardLock sync.Mutex

	GlobalFetcherMoreFlag = make(map[string]int) // epoch of table
	GlobalFetcherLock     sync.Mutex

	// move from const to var, used for UT
	BatcherNumber = 25
	BatcherSize   = 2 * utils.MB

	// incr sync metric
	metricMu    sync.RWMutex
	replMetric  *utils.ReplicationMetric
	ckptWriterG checkpoint.Writer
)

type IncrSycnMetric struct {
	recordsGet   uint64
	recordsWrite uint64
}

func Start(streamMap map[string]*dynamodbstreams.Stream, ckptWriter checkpoint.Writer) {
	if err := bindSpool(streamMap, true); err != nil {
		LOG.Crashf("bind stream journal: %v", err)
		return
	}
	metricMu.Lock()
	replMetric = utils.NewMetric(utils.TypeIncr, utils.METRIC_CKPT_TIMES|utils.METRIC_SUCCESS|utils.METRIC_TPS)
	ckptWriterG = ckptWriter
	metricMu.Unlock()
	for table, stream := range streamMap {
		LOG.Info("table[%v] stream[%v] begin", table, *stream.StreamArn)

		shardChan := make(chan *utils.ShardNode, ShardChanSize)
		fetcher := NewFetcher(table, stream, shardChan, ckptWriter, replMetric)
		if fetcher == nil {
			LOG.Crashf("table[%v] stream[%v] start fetcher failed", table, *stream.StreamArn)
		}

		go fetcher.Run()

		// Limit individual requests instead of entire shard lifetimes.
		reads := make(chan struct{}, conf.Options.IncreaseConcurrency)
		writes := make(chan struct{}, conf.Options.IncreaseConcurrency)
		var shared writer.Writer
		if conf.Options.TargetType == utils.TargetTypeMongo {
			w := writer.NewMongoCommunityWriter(conf.Options.TargetType, conf.Options.TargetAddress, utils.NS{Database: conf.Options.Id, Collection: table})
			if w == nil {
				LOG.Crashf("cannot open target for table %s", table)
				return
			}
			shared = w
		}
		go func() {
			id := 0
			for shard := range shardChan {
				if !claimShard(shard) {
					continue
				}
				id++
				go func(id int, shard *utils.ShardNode) {
					d := makeDispatcher(id, shard, ckptWriter, replMetric, shared)
					d.readSlots, d.writeSlots = reads, writes
					d.Run()
				}(id, shard)
			}
		}()
	}
	select {}
}

/*-----------------------------------------------------------*/
// 1 dispatcher corresponding to 1 shard
type Dispatcher struct {
	id                    int
	shard                 *utils.ShardNode
	table                 string
	dynamoStreamSession   streamReader
	targetWriter          writer.Writer
	batchChan             chan *dynamodbstreams.Record
	executorChan          chan *ExecuteNode
	converter             protocol.Converter
	ns                    utils.NS
	checkpointPosition    string
	readSlots, writeSlots chan struct{}
	log                   *spool
	unitTestStr           string
	ckptWriter            checkpoint.Writer
	metric                *utils.ReplicationMetric
}

func NewDispatcher(id int, shard *utils.ShardNode, ckptWriter checkpoint.Writer,
	metric *utils.ReplicationMetric) *Dispatcher {
	return makeDispatcher(id, shard, ckptWriter, metric, nil)
}

func makeDispatcher(id int, shard *utils.ShardNode, ckptWriter checkpoint.Writer, metric *utils.ReplicationMetric, shared writer.Writer) *Dispatcher {
	// create dynamo stream client
	dynamoStreamSession, err := utils.CreateDynamoStreamSession(conf.Options.LogLevel)
	if err != nil {
		LOG.Crashf("table[%s] create dynamodb stream session failed[%v]", shard.Table, err)
		return nil
	}

	ns := utils.NS{
		Database:   conf.Options.Id,
		Collection: shard.Table,
	}

	if shared == nil {
		shared = writer.NewWriter(conf.Options.TargetType, conf.Options.TargetAddress, ns, conf.Options.LogLevel)
	}
	targetWriter := shared
	if targetWriter == nil {
		LOG.Crashf("table[%s] create target-writer with type[%v] failed", ns.Collection, conf.Options.TargetType)
	}

	// converter
	converter := protocol.NewConverter(conf.Options.ConvertType)
	if converter == nil {
		LOG.Crashf("table[%s] create converter[%v] failed", ns.Collection, conf.Options.ConvertType)
	}

	d := &Dispatcher{
		id:                  id,
		shard:               shard,
		dynamoStreamSession: dynamoStreamSession,
		targetWriter:        targetWriter,
		batchChan:           make(chan *dynamodbstreams.Record, DispatcherBatcherChanSize),
		executorChan:        make(chan *ExecuteNode, DispatcherExecuterChanSize),
		converter:           converter,
		ns:                  ns,
		ckptWriter:          ckptWriter,
		metric:              metric,
	}

	return d
}

func (d *Dispatcher) String() string {
	if d.unitTestStr != "" {
		return d.unitTestStr
	}
	return fmt.Sprintf("dispatcher[%v] table[%v] shard-id[%v]", d.id, d.ns.Collection, *d.shard.Shard.ShardId)
}

func (d *Dispatcher) waitFatherShardFinished() error {
	if d.shard.Shard.ParentShardId == nil {
		return nil
	}
	parent := *d.shard.Shard.ParentShardId
	for {
		cp, err := d.ckptWriter.Query(parent, d.ns.Collection)
		if err != nil {
			return fmt.Errorf("cannot verify parent shard %s: %w", parent, err)
		}
		if cp == nil || cp.ShardId != parent || cp.StreamArn != "" && cp.StreamArn != d.shard.ShardArn {
			return fmt.Errorf("invalid checkpoint for parent shard %s", parent)
		}
		if checkpoint.IsStatusNoNeedProcess(cp.Status) {
			return nil
		}
		if !checkpoint.IsStatusProcessing(cp.Status) && cp.Status != checkpoint.StatusNotProcess {
			return fmt.Errorf("unknown status for parent shard %s", parent)
		}
		LOG.Warn("%s parent shard[%v] is still running, waiting...", d.String(), parent)
		time.Sleep(WaitFatherFinishInterval * time.Second)
	}
}

func (d *Dispatcher) Run() {
	id := *d.shard.Shard.ShardId
	cp, err := d.ckptWriter.Query(id, d.ns.Collection)
	if err != nil || cp == nil {
		LOG.Crashf("%s cannot read checkpoint: %v", d, err)
		return
	}
	var high string
	if conf.Options.Spool {
		saved := ""
		if cp.IteratorType == checkpoint.IteratorTypeAtSequence || cp.IteratorType == checkpoint.IteratorTypeAfterSequence {
			saved = cp.SequenceNumber
		}
		dir := filepath.Join(conf.Options.IncreasePersistDir, recovery.ID([]string{d.shard.ShardArn, d.ns.Collection, id}))
		d.log, err = openSpool(dir, saved, conf.Options.SpoolMB)
		if err != nil {
			LOG.Crashf("%s open stream journal: %v", d, err)
			return
		}
		high = d.log.high
	}
	if cp.IteratorType == checkpoint.IteratorTypeAtSequence || cp.IteratorType == checkpoint.IteratorTypeAfterSequence {
		d.checkpointPosition = cp.SequenceNumber
	}
	c, err := resumeCursor(cp, high)
	if err != nil {
		LOG.Crashf("%s cannot resume: %v", d, err)
		return
	}
	it, err := d.iterator(c)
	if err != nil {
		LOG.Crashf("%s cannot acquire iterator: %v", d, err)
		return
	}
	if err := d.ckptWriter.UpdateWithSet(id, map[string]interface{}{checkpoint.FieldStatus: checkpoint.StatusInProcessing}, d.ns.Collection); err != nil {
		LOG.Crashf("%s cannot activate checkpoint: %v", d, err)
		return
	}
	go d.batcher()
	go d.executor()
	if d.log != nil {
		go d.drain()
	}
	qos := qps.StartQoS(int(conf.Options.QpsIncr))
	defer qos.Close()
	if err := d.getRecords(it, c, qos.Bucket); err != nil {
		LOG.Crashf("%s stream read stopped: %v", d, err)
	}
}

func (d *Dispatcher) getRecords(next string, c cursor, tokens <-chan struct{}) error {
	for {
		<-tokens
		if d.log != nil {
			if err := d.log.waitCapacity(); err != nil {
				return err
			}
		}
		out, err := d.poll(next, c)
		if err != nil {
			return err
		}
		if rows := out.Records; len(rows) > 0 {
			previous := c.sequence
			if c.kind == checkpoint.IteratorTypeAtSequence {
				// A shard boundary can precede its first data record. Only a
				// position sampled from a real record requires exact equality.
				if after(c.sequence, seqOf(rows[0])) || c.exact && seqOf(rows[0]) != c.sequence {
					return fmt.Errorf("initial record unavailable, verify stream retention")
				}
				previous = ""
			}
			end, err := validatePage(logPage{previous, rows})
			if err != nil {
				return err
			}
			if d.log != nil {
				if err := d.log.add(rows); err != nil {
					return err
				}
				d.log.notify()
			} else {
				for _, record := range rows {
					d.batchChan <- record
				}
			}
			d.metric.AddGet(uint64(len(rows)))
			c = cursor{kind: checkpoint.IteratorTypeAfterSequence, sequence: end}
		}
		if out.NextShardIterator == nil {
			if c.exact {
				return fmt.Errorf("missing initial stream record")
			}
			break
		}
		next = *out.NextShardIterator
		if len(out.Records) == 0 {
			time.Sleep(GetRecordsInterval * time.Second)
		}
	}
	if d.log != nil {
		d.log.finish()
	} else {
		close(d.batchChan)
	}
	return nil
}

type ExecuteNode struct {
	tp                          string
	operate                     []interface{}
	index                       []interface{}
	lastSequenceNumber          string
	approximateCreationDateTime string
}

func (d *Dispatcher) batcher() {
	match, err := utils.CompileFilter(conf.Options.FullFilterExpression, conf.Options.FullFilterAttributeValues)
	if err != nil {
		LOG.Crashf("invalid incremental filter: %v", err)
	}

	node := &ExecuteNode{
		operate: make([]interface{}, 0, BatcherNumber),
		index:   make([]interface{}, 0, BatcherNumber),
	}

	var preEvent string
	var batchNr int
	var batchSize int
	for {
		var record *dynamodbstreams.Record
		ok := true
		timeout := false

		select {
		case record, ok = <-d.batchChan:
		case <-time.After(time.Second * IncrBatcherTimeout):
			timeout = true
			record = nil
		}

		if !ok || timeout {
			if batchNr != 0 {
				d.executorChan <- node
				node = &ExecuteNode{
					tp:      "",
					operate: make([]interface{}, 0, BatcherNumber),
				}
				preEvent = ""
				batchNr = 0
				batchSize = 0
			}
			if !ok {
				// channel close
				break
			}
			// timeout
			continue
		}

		event, err := filteredEvent(record, match)
		if err != nil {
			LOG.Crashf("%s filter stream record failed: %v", d.String(), err)
		}
		if event != preEvent || batchNr >= BatcherNumber || batchSize >= BatcherSize {
			// need split
			if batchNr != 0 {
				// preEvent != ""
				d.executorChan <- node
			}

			node = &ExecuteNode{
				tp:      event,
				operate: make([]interface{}, 0, BatcherNumber), // need fetch data field when type is RawData
				index:   make([]interface{}, 0, BatcherNumber), // index list
			}
			preEvent = event
			batchNr = 0
			batchSize = 0
		}

		node.lastSequenceNumber = *record.Dynamodb.SequenceNumber
		if record.Dynamodb.ApproximateCreationDateTime != nil {
			node.approximateCreationDateTime = record.Dynamodb.ApproximateCreationDateTime.String()
		}
		batchNr += 1
		if event == skipEvent {
			d.metric.AddFilter(1)
			continue
		}

		// parse index
		index, err := d.converter.Run(record.Dynamodb.Keys)
		if err != nil {
			LOG.Crashf("%s convert stream key failed[%v]", d.String(), err)
		}

		// LOG.Info("~~~op[%v] data: %v", *record.EventName, record)

		// batch into list
		switch event {
		case EventInsert:
			value, err := d.converter.Run(record.Dynamodb.NewImage)
			if err != nil {
				LOG.Crashf("%s convert %s image failed[%v]", d.String(), event, err)
			}

			switch d.targetWriter.(type) {
			case *writer.MongoCommunityWriter:
				node.operate = append(node.operate, value.(protocol.RawData).Data)
				node.index = append(node.index, index.(protocol.RawData).Data)
			case *writer.DynamoProxyWriter:
				node.operate = append(node.operate, value)
				node.index = append(node.index, index)
			default:
				LOG.Crashf("unknown operator")
			}
		case EventMODIFY:
			value, err := d.converter.Run(record.Dynamodb.NewImage)
			if err != nil {
				LOG.Crashf("%s convert %s image failed[%v]", d.String(), event, err)
			}

			switch d.targetWriter.(type) {
			case *writer.MongoCommunityWriter:
				node.operate = append(node.operate, value.(protocol.RawData).Data)
				node.index = append(node.index, index.(protocol.RawData).Data)
			case *writer.DynamoProxyWriter:
				node.operate = append(node.operate, value)
				node.index = append(node.index, index)
			default:
				LOG.Crashf("unknown operator")
			}
		case EventRemove:
			switch d.targetWriter.(type) {
			case *writer.MongoCommunityWriter:
				node.index = append(node.index, index.(protocol.RawData).Data)
			case *writer.DynamoProxyWriter:
				node.index = append(node.index, index)
			default:
				LOG.Crashf("unknown operator")
			}
		default:
			LOG.Crashf("%s unknown event name[%v]", d.String(), *record.EventName)
		}
	}

	LOG.Info("%s batcher exit", d.String())
	close(d.executorChan)
}

func (d *Dispatcher) executor() {
	if conf.Options.SyncMode == utils.SyncModeAll && conf.Options.IncrSyncParallel == true {
		ckptWriter := d.ckptWriter
		for {
			status, err := ckptWriter.FindStatus()

			if err != nil || status != checkpoint.CheckpointStatusValueIncrSync {
				LOG.Info("%s wait for full_sync_done[err:%v][status:%s][d.executorChan:%d]",
					d.String(), err, status, len(d.executorChan))
				time.Sleep(5 * time.Second)
			} else {
				LOG.Info("%s full_sync_done, do incr sync", d.String())
				break
			}
		}
	}

	target := d.targetWriter
	if d.log != nil {
		w, ok := target.(*writer.MongoCommunityWriter)
		if !ok {
			LOG.Crashf("stream journal requires MongoDB")
			return
		}
		target = writer.JournalWriter{MongoCommunityWriter: w}
	}

	if err := d.executeBatches(target); err != nil {
		LOG.Crashf("%s cannot apply stream batch: %v", d, err)
		return
	}
	if err := d.finishShard(); err != nil {
		LOG.Crashf("%s cannot finish shard: %v", d, err)
		return
	}
	if d.writeSlots == nil || conf.Options.TargetType != utils.TargetTypeMongo {
		d.targetWriter.Close()
	}
}

func (d *Dispatcher) executeBatches(target writer.Writer) error {
	// Recheck before consuming even the first batch (including journal replay).
	if err := d.waitFatherShardFinished(); err != nil {
		return err
	}
	for node := range d.executorChan {
		LOG.Info("%s try write data with length[%v], tp[%v] approximate[%v] [d.executorChan:%d]",
			d.String(), len(node.index), node.tp, node.approximateCreationDateTime, len(d.executorChan))
		if d.writeSlots != nil {
			d.writeSlots <- struct{}{}
		}
		var err error
		switch node.tp {
		case skipEvent:
			// Advance only after earlier writes have completed, even for a
			// shard whose records are all filtered out.
		case EventInsert:
			err = target.Insert(node.operate, node.index)
		case EventMODIFY:
			err = target.Update(node.operate, node.index)
		case EventRemove:
			err = target.Delete(node.index)
		default:
			err = fmt.Errorf("unknown write operation[%v]", node.tp)
		}
		if d.writeSlots != nil {
			<-d.writeSlots
		}
		if err != nil {
			return fmt.Errorf("write %s: %w", node.tp, err)
		}
		d.metric.AddSuccess(uint64(len(node.index)))
		if err := d.commit(node); err != nil {
			return fmt.Errorf("commit stream position: %w", err)
		}
	}
	return nil
}

func RestAPI() {
	type IncrSyncInfo struct {
		Get         uint64      `json:"records_get"`
		Write       uint64      `json:"records_write"`
		CkptTimes   uint64      `json:"checkpoint_times"`
		UpdateTimes interface{} `json:"checkpoint_update_times"`
		Error       string      `json:"error"`
	}

	type CheckpointInfo struct {
		UpdateTime      string `json:"update_time"`
		ApproximateTime string `json:"sync_approximate_time"`
		FatherShardId   string `json:"father_shard_id"`
		SequenceNumber  string `json:"sequence_number"`
	}

	utils.IncrSyncHttpApi.RegisterAPI("/metric", nimo.HttpGet, func([]byte) interface{} {
		metricMu.RLock()
		store, metric := ckptWriterG, replMetric
		metricMu.RUnlock()
		if metric == nil || store == nil {
			return &IncrSyncInfo{Error: "starting"}
		}
		ckpt, err := store.ExtractCheckpoint()
		if err != nil {
			return &IncrSyncInfo{
				Error: err.Error(),
			}
		}

		retCkptMap := make(map[string]map[string]interface{}, len(ckpt))
		for table, ckptShardMap := range ckpt {
			shardMap := make(map[string]interface{}, 1)
			for shard, ckptVal := range ckptShardMap {
				if ckptVal.Status != checkpoint.StatusInProcessing {
					continue
				}

				shardMap[shard] = &CheckpointInfo{
					UpdateTime:      ckptVal.UpdateDate,
					FatherShardId:   ckptVal.FatherId,
					ApproximateTime: ckptVal.ApproximateTime,
					SequenceNumber:  ckptVal.SequenceNumber,
				}
			}
			retCkptMap[table] = shardMap
		}

		return &IncrSyncInfo{
			Get:         metric.Get(),
			Write:       metric.Success(),
			CkptTimes:   atomic.LoadUint64(&metric.CheckpointTimes),
			UpdateTimes: retCkptMap,
		}
	})

}
