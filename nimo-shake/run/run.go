package run

import (
	"nimo-shake/checkpoint"
	"nimo-shake/common"
	"nimo-shake/configure"
	"nimo-shake/filter"
	"nimo-shake/full-sync"
	"nimo-shake/incr-sync"
	"nimo-shake/writer"

	"github.com/aws/aws-sdk-go/service/dynamodbstreams"
	"github.com/gugemichael/nimo4go"
	LOG "nimo-shake/pkg/log"
)

func incrStart(streamMap map[string]*dynamodbstreams.Stream, ckptWriter checkpoint.Writer) {
	LOG.Info("start increase sync")

	// register restful api
	incr_sync.RestAPI()

	// start http server.
	api := utils.IncrSyncHttpApi
	port := conf.Options.IncrSyncHTTPListenPort
	nimo.GoRoutine(func() {
		// before starting, we must register all interface
		if err := api.Listen(); err != nil {
			LOG.Critical("start incr sync server with port[%v] failed: %v", port,
				err)
		}
	})

	LOG.Info("------------------------start incr sync------------------------")
	incr_sync.Start(streamMap, ckptWriter)
	LOG.Info("------------------------end incr sync------------------------")
}

func Start() {
	LOG.Info("check connections")

	utils.FullSyncInitHttpApi(conf.Options.FullSyncHTTPListenPort)
	utils.IncrSyncInitHttpApi(conf.Options.IncrSyncHTTPListenPort)

	lock, err := incr_sync.LockSpool()
	if err != nil {
		LOG.Crashf("stream journal unavailable: %v", err)
		return
	}
	if lock != nil {
		defer lock.Close()
	}

	// init filter
	filter.Init(conf.Options.FilterCollectionWhite, conf.Options.FilterCollectionBlack)

	if err := utils.InitSession(conf.Options.SourceAccessKeyID, conf.Options.SourceSecretAccessKey,
		conf.Options.SourceSessionToken, conf.Options.SourceRegion, conf.Options.SourceEndpointUrl,
		conf.Options.SourceSessionMaxRetries, conf.Options.SourceSessionTimeout); err != nil {
		LOG.Crashf("init global session failed[%v]", err)
	}

	// A resumable full-only job owns private page checkpoints. Do not
	// initialize or update the incremental checkpoint store in this mode.
	if conf.Options.FullResume || conf.Options.FullResumeDir != "" {
		if err := full_sync.Resume(); err != nil {
			LOG.Crashf("resumable copy failed: %v", err)
		}
		return
	}

	// check writer connection
	w := writer.NewWriter(conf.Options.TargetType, conf.Options.TargetAddress,
		utils.NS{Database: "nimo-shake", Collection: "shake_writer_test"}, conf.Options.LogLevel)
	if w == nil {
		LOG.Crashf("connect target type[%v] failed", conf.Options.TargetType)
	}

	// create dynamo session
	dynamoSession, err := utils.CreateDynamoSession(conf.Options.LogLevel)
	if err != nil {
		LOG.Crashf("create dynamodb session failed[%v]", err)
	}

	tables, err := utils.FetchTableList(dynamoSession)
	if err != nil {
		LOG.Crashf("list source tables failed: %v", err)
	}
	tables, err = filter.Pin(tables)
	if err != nil {
		LOG.Crashf("invalid migration scope: %v", err)
	}
	if conf.Options.SyncMode == utils.SyncModeAll {
		if err := checkpoint.ValidateTableNames(tables); err != nil {
			LOG.Crashf("%v", err)
		}
	}

	// create dynamo stream client
	dynamoStreamSession, err := utils.CreateDynamoStreamSession(conf.Options.LogLevel)
	if err != nil {
		LOG.Crashf("create dynamodb stream session failed[%v]", err)
	}

	var ckptWriter checkpoint.Writer
	var skipFull bool
	var streamMap map[string]*dynamodbstreams.Stream
	if conf.Options.SyncMode == utils.SyncModeAll {
		ckptWriter = checkpoint.NewWriter(conf.Options.CheckpointType, conf.Options.CheckpointAddress, conf.Options.CheckpointDb)
		LOG.Info("------------------------check checkpoint------------------------")
		if err := validateStreamFilter(dynamoSession); err != nil {
			LOG.Crashf("validate incremental filter failed: %v", err)
			return
		}
		skipFull, streamMap, err = checkpoint.CheckCkpt(ckptWriter, tables, dynamoSession, dynamoStreamSession)
		if err != nil {
			LOG.Crashf("check checkpoint failed[%v]", err)
			return
		}
		if skipFull {
			if err := checkpoint.CheckScope(ckptWriter, tables, streamMap, w.GetSession(), false); err != nil {
				LOG.Crashf("cannot reuse checkpoint: %v", err)
			}
		} else if err := checkpoint.RequireFreshStore(ckptWriter); err != nil {
			LOG.Crashf("cannot start a new full copy: %v", err)
		}
		LOG.Info("------------------------end check checkpoint------------------------")
		if conf.Options.Spool && !skipFull {
			status, err := ckptWriter.FindStatus()
			if err != nil || status != checkpoint.CheckpointStatusValueEmpty {
				LOG.Crashf("stream journal requires a fresh checkpoint store or a resumable incremental checkpoint")
				return
			}
		}
		if err := incr_sync.CheckSpool(skipFull, streamMap); err != nil {
			LOG.Crashf("stream journal recovery failed: %v", err)
			return
		}
	}

	// full sync
	skipIncrSync := false
	if skipFull == false {
		// register restful api
		full_sync.RestAPI()

		// start http server.
		api := utils.FullSyncHttpApi
		port := conf.Options.FullSyncHTTPListenPort
		nimo.GoRoutine(func() {
			// before starting, we must register all interface
			if err := api.Listen(); err != nil {
				LOG.Critical("start full sync server with port[%v] failed: %v", port,
					err)
			}
		})

		if conf.Options.SyncMode == utils.SyncModeAll {
			if err := full_sync.CheckEmptyTarget(tables, w); err != nil {
				LOG.Crashf("check target before preparing streams: %v", err)
			}
			LOG.Info("------------------------prepare checkpoint start------------------------")
			streamMap, err = checkpoint.PrepareFullSyncCkpt(ckptWriter, dynamoSession, dynamoStreamSession)
			if err != nil {
				LOG.Crashf("prepare checkpoint failed[%v]", err)
			}
			LOG.Info("------------------------prepare checkpoint done------------------------")

			// select{}
		} else {
			LOG.Info("sync.mode is 'full', no need to check checkpoint")
		}

		if conf.Options.IncrSyncParallel == true {
			skipIncrSync = true
			go incrStart(streamMap, ckptWriter)
		}

		// update checkpoint
		if ckptWriter != nil {
			if err := ckptWriter.UpdateStatus(checkpoint.CheckpointStatusValueFullSync); err != nil {
				LOG.Crashf("set checkpoint to [%v] failed[%v]", checkpoint.CheckpointStatusValueFullSync, err)
			}
		}

		LOG.Info("------------------------start full sync------------------------")
		full_sync.Start(dynamoSession, w)
		LOG.Info("------------------------full sync done!------------------------")
	}

	if conf.Options.SyncMode == utils.SyncModeFull {
		LOG.Info("sync.mode is 'full', finish")
		return
	}

	if conf.Options.SyncSchemaOnly {
		LOG.Info("sync_schema_only enabled, finish")
		return
	}

	// A resumable checkpoint must describe the actual completed copy.
	if !skipFull {
		if err := checkpoint.CheckScope(ckptWriter, tables, streamMap, w.GetSession(), true); err != nil {
			LOG.Crashf("record migration scope: %v", err)
		}
	}
	if err := ckptWriter.UpdateStatus(checkpoint.CheckpointStatusValueIncrSync); err != nil {
		LOG.Crashf("set checkpoint to [%v] failed[%v]", checkpoint.CheckpointStatusValueIncrSync, err)
	}

	if skipIncrSync == false {
		go incrStart(streamMap, ckptWriter)
	}

	select {}
}
