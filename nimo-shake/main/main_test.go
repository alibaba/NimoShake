package main

import (
	"testing"

	"nimo-shake/checkpoint"
	"nimo-shake/common"
	"nimo-shake/configure"

	"github.com/stretchr/testify/assert"
)

func baseOptions() conf.Configuration {
	return conf.Configuration{
		Id:                                "nimo-shake",
		SyncMode:                          utils.SyncModeAll,
		SourceAccessKeyID:                 "ak",
		SourceSecretAccessKey:             "sk",
		QpsFull:                           1000,
		QpsIncr:                           1000,
		TargetType:                        utils.TargetTypeMongo,
		TargetAddress:                     "mongodb://127.0.0.1:27017",
		TargetMongoDBType:                 utils.TargetMongoDBTypeReplica,
		FullConcurrency:                   4,
		FullReadConcurrency:               1,
		FullDocumentConcurrency:           4,
		FullDocumentWriteBatch:            25,
		FullDocumentParser:                2,
		ConvertType:                       utils.ConvertMTypeChange,
		IncreaseConcurrency:               16,
		IncreaseExecutorUpsert:            true,
		IncreaseExecutorInsertOnDupUpdate: true,
	}
}

func TestSanitizeOptions(t *testing.T) {
	cases := []struct {
		name    string
		mutate  func(*conf.Configuration)
		wantErr string
		check   func(*testing.T, *conf.Configuration)
	}{
		{"valid", func(c *conf.Configuration) {}, "", func(t *testing.T, c *conf.Configuration) {
			assert.Equal(t, true, c.FullEnableIndexPrimary)
			assert.Equal(t, uint(1), c.FullReadConcurrency)
		}},
		{"empty id", func(c *conf.Configuration) { c.Id = "" }, "id[] shouldn't be empty", nil},
		{"bad sync mode", func(c *conf.Configuration) { c.SyncMode = "incr" }, "sync_mode[incr] illegal", nil},
		{"incr parallel with full mode", func(c *conf.Configuration) {
			c.SyncMode = utils.SyncModeFull
			c.IncrSyncParallel = true
		}, "sync_mode must be all when incr_sync_parallel is true", nil},
		{"parallel persists default dir", func(c *conf.Configuration) {
			c.IncrSyncParallel = true
		}, "", func(t *testing.T, c *conf.Configuration) {
			assert.Equal(t, "/tmp/", c.IncreasePersistDir)
		}},
		{"missing access key", func(c *conf.Configuration) { c.SourceAccessKeyID = "" }, "source.access_key_id", nil},
		{"missing secret", func(c *conf.Configuration) { c.SourceSecretAccessKey = "" }, "source.secret_access_key", nil},
		{"both filters", func(c *conf.Configuration) {
			c.FilterCollectionWhite = "a"
			c.FilterCollectionBlack = "b"
		}, "can't both be given", nil},
		{"qps full 0", func(c *conf.Configuration) { c.QpsFull = 0 }, "qps should > 0", nil},
		{"qps incr 0", func(c *conf.Configuration) { c.QpsIncr = 0 }, "qps should > 0", nil},
		{"qps batch defaults", func(c *conf.Configuration) {
			c.QpsFullBatchNum = 0
			c.QpsIncrBatchNum = 0
		}, "", func(t *testing.T, c *conf.Configuration) {
			assert.Equal(t, int64(128), c.QpsFullBatchNum)
			assert.Equal(t, int64(128), c.QpsIncrBatchNum)
		}},
		{"bad target type", func(c *conf.Configuration) { c.TargetType = "mysql" }, "supports {mongodb, aliyun_dynamo_proxy}", nil},
		{"empty target address", func(c *conf.Configuration) { c.TargetAddress = "" }, "target.address", nil},
		{"full concurrency 0", func(c *conf.Configuration) { c.FullConcurrency = 0 }, "full.concurrency", nil},
		{"full concurrency too large", func(c *conf.Configuration) { c.FullConcurrency = 4097 }, "full.concurrency", nil},
		{"document concurrency 0", func(c *conf.Configuration) { c.FullDocumentConcurrency = 0 }, "full.document.concurrency", nil},
		{"document concurrency too large", func(c *conf.Configuration) { c.FullDocumentConcurrency = 4097 }, "full.document.concurrency", nil},
		{"mongo batch default 128", func(c *conf.Configuration) { c.FullDocumentWriteBatch = 0 }, "", func(t *testing.T, c *conf.Configuration) {
			assert.Equal(t, uint(128), c.FullDocumentWriteBatch)
		}},
		{"read concurrency default", func(c *conf.Configuration) { c.FullReadConcurrency = 0 }, "", func(t *testing.T, c *conf.Configuration) {
			assert.Equal(t, uint(1), c.FullReadConcurrency)
		}},
		{"read concurrency too large", func(c *conf.Configuration) { c.FullReadConcurrency = 8193 }, "full.read.concurrency", nil},
		{"parser 0", func(c *conf.Configuration) { c.FullDocumentParser = 0 }, "full.document.parser", nil},
		{"parser too large", func(c *conf.Configuration) { c.FullDocumentParser = 4097 }, "full.document.parser", nil},
		{"convert type default", func(c *conf.Configuration) { c.ConvertType = "" }, "", func(t *testing.T, c *conf.Configuration) {
			assert.Equal(t, utils.ConvertMTypeChange, c.ConvertType)
		}},
		{"convert type illegal", func(c *conf.Configuration) { c.ConvertType = "same" }, "convert.type[same] illegal", nil},
		{"increase concurrency 0", func(c *conf.Configuration) { c.IncreaseConcurrency = 0 }, "increase.concurrency should > 0", nil},
		{"bad mongo type", func(c *conf.Configuration) { c.TargetMongoDBType = "standalone" }, "illegal target.mongodb.type", nil},
		{"mongo db.exist invalid", func(c *conf.Configuration) { c.TargetDBExist = "keep" }, "target.mongodb.exist", nil},
		{"mongo db.exist rename", func(c *conf.Configuration) { c.TargetDBExist = utils.TargetDBExistRename }, "", nil},
		{"mongo db.exist drop", func(c *conf.Configuration) { c.TargetDBExist = utils.TargetDBExistDrop }, "", nil},
		{"checkpoint defaults", func(c *conf.Configuration) {}, "", func(t *testing.T, c *conf.Configuration) {
			assert.Equal(t, checkpoint.CheckpointWriterTypeFile, c.CheckpointType)
			assert.Equal(t, "mongodb://127.0.0.1:27017", c.CheckpointAddress)
			assert.Equal(t, "nimo-shake-checkpoint", c.CheckpointDb)
		}},
		{"checkpoint mongo empty address with non-mongo target", func(c *conf.Configuration) {
			c.TargetType = utils.TargetTypeAliyunDynamoProxy
			c.TargetDBExist = utils.TargetDBExistDrop
			c.CheckpointType = checkpoint.CheckpointWriterTypeMongo
		}, "checkpoint.type should == file", nil},
		{"dynamo proxy defaults", func(c *conf.Configuration) {
			c.TargetType = utils.TargetTypeAliyunDynamoProxy
			c.TargetDBExist = utils.TargetDBExistDrop
			c.FullDocumentWriteBatch = 100
		}, "", func(t *testing.T, c *conf.Configuration) {
			assert.Equal(t, utils.ConvertTypeSame, c.ConvertType)
			assert.Equal(t, uint(25), c.FullDocumentWriteBatch)
			assert.Equal(t, "checkpoint", c.CheckpointAddress)
		}},
		{"dynamo proxy batch default 25", func(c *conf.Configuration) {
			c.TargetType = utils.TargetTypeAliyunDynamoProxy
			c.TargetDBExist = utils.TargetDBExistDrop
			c.FullDocumentWriteBatch = 0
		}, "", func(t *testing.T, c *conf.Configuration) {
			assert.Equal(t, uint(25), c.FullDocumentWriteBatch)
		}},
		{"dynamo proxy db.exist rename rejected", func(c *conf.Configuration) {
			c.TargetType = utils.TargetTypeAliyunDynamoProxy
			c.TargetDBExist = utils.TargetDBExistRename
		}, "target.mongodb.exist", nil},
		{"dynamo proxy requires upsert flags", func(c *conf.Configuration) {
			c.TargetType = utils.TargetTypeAliyunDynamoProxy
			c.IncreaseExecutorUpsert = false
		}, "increase.executor.upsert and increase.executor.insert_on_dup_update", nil},
		{"endpoint url only full mode", func(c *conf.Configuration) {
			c.SourceEndpointUrl = "http://127.0.0.1:1010"
		}, "only support sync.mode=full", nil},
		{"endpoint url with full mode", func(c *conf.Configuration) {
			c.SyncMode = utils.SyncModeFull
			c.SourceEndpointUrl = "http://127.0.0.1:1010"
		}, "", nil},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			base := baseOptions()
			tc.mutate(&base)
			conf.Options = base
			err := sanitizeOptions()
			if tc.wantErr == "" {
				assert.NoError(t, err)
			} else {
				if assert.Error(t, err) {
					assert.Contains(t, err.Error(), tc.wantErr)
				}
			}
			if tc.check != nil {
				tc.check(t, &conf.Options)
			}
		})
	}
}
