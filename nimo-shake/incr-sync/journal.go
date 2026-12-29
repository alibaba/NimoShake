package incr_sync

import (
	"fmt"
	"io/ioutil"
	"os"
	"path/filepath"
	"strings"
	"time"

	"nimo-shake/checkpoint"
	utils "nimo-shake/common"
	conf "nimo-shake/configure"
	"nimo-shake/recovery"

	"github.com/aws/aws-sdk-go/aws"
	streams "github.com/aws/aws-sdk-go/service/dynamodbstreams"
	LOG "nimo-shake/third_party/log4go"
)

// Lock the journal before changing any existing migration state. A populated
// journal may only be used to resume its own incremental checkpoint.
func LockSpool() (*os.File, error) {
	c := conf.Options
	if !c.Spool {
		return nil, nil
	}
	if c.SyncMode != utils.SyncModeAll || c.SyncSchemaOnly || !c.IncrSyncParallel ||
		c.TargetType != utils.TargetTypeMongo || !c.IncreaseExecutorUpsert || !c.IncreaseExecutorInsertOnDupUpdate ||
		uint64(c.SpoolMB) > (1<<43)-1 || c.TargetDBExist != "" {
		return nil, fmt.Errorf("spooling requires parallel full + incremental MongoDB sync, no existing-target action, idempotent upserts and a valid per-shard limit")
	}
	if c.CheckpointType == checkpoint.CheckpointWriterTypeMongo && c.Id == c.CheckpointDb {
		return nil, fmt.Errorf("use a dedicated checkpoint database")
	}
	if c.CheckpointType == checkpoint.CheckpointWriterTypeFile {
		dir, err := filepath.Abs(c.CheckpointDb)
		if err != nil {
			return nil, err
		}
		for _, paths := range [][2]string{{dir, c.IncreasePersistDir}, {c.IncreasePersistDir, dir}} {
			rel, e := filepath.Rel(paths[0], paths[1])
			if e != nil || rel != ".." && !strings.HasPrefix(rel, ".."+string(os.PathSeparator)) {
				return nil, fmt.Errorf("checkpoint and stream journal directories must be separate")
			}
		}
	}
	return recovery.Lock(c.IncreasePersistDir)
}

// Only hashes are persisted. In particular, never put a target URI or a
// filter value into the manifest.
func CheckSpool(resume bool, streamsByTable map[string]*streams.Stream) error {
	c := conf.Options
	if !c.Spool {
		return nil
	}
	files, err := ioutil.ReadDir(c.IncreasePersistDir)
	if err != nil {
		return err
	}
	if !resume {
		if len(files) != 0 {
			return fmt.Errorf("new full copy requires an empty stream journal directory")
		}
		return nil
	}
	return bindSpool(streamsByTable, false)
}

func bindSpool(streamsByTable map[string]*streams.Stream, create bool) error {
	c := conf.Options
	if !c.Spool {
		return nil
	}
	names := map[string]string{}
	for table, stream := range streamsByTable {
		if stream == nil || aws.StringValue(stream.StreamArn) == "" {
			return fmt.Errorf("stream identity unavailable")
		}
		names[table] = *stream.StreamArn
	}
	if len(names) == 0 {
		return fmt.Errorf("cannot use a journal without streams")
	}
	fingerprint := recovery.ID([]interface{}{names, c.Id, c.TargetAddress, c.CheckpointType, c.CheckpointAddress, c.CheckpointDb, c.ConvertType, c.ConvertId, c.FullFilterExpression, c.FullFilterAttributeValues})
	path := filepath.Join(c.IncreasePersistDir, "manifest")
	if _, err := os.Lstat(path); create && os.IsNotExist(err) {
		_, err = recovery.Save(path, fingerprint)
		return err
	}
	var old string
	if err := recovery.Read(path, &old); err != nil || old != fingerprint {
		return fmt.Errorf("stream journal missing, corrupt or incompatible")
	}
	return nil
}

// Drain saved pages and new pages in the same order. The producer can
// persist events while the executor is still waiting for the full copy.
func (d *Dispatcher) drain() {
	defer close(d.batchChan)
	for {
		rows, done, e := d.log.next()
		if e != nil {
			LOG.Crashf("%s failed reading stream journal: %v", d, e)
			return
		}
		if done {
			return
		}
		if len(rows) == 0 {
			<-d.log.changed
			continue
		}
		for _, r := range rows {
			d.batchChan <- r
		}
	}
}

func (s *spool) finish() {
	s.mu.Lock()
	s.eof = true
	s.mu.Unlock()
	s.notify()
}

// Waiting keeps unread events on the source. Never evict pending pages to make room.
func (s *spool) waitCapacity() error {
	started := time.Now()
	for {
		s.mu.Lock()
		full := s.bytes >= s.limit
		s.mu.Unlock()
		if !full {
			return nil
		}
		if time.Since(started) >= 18*time.Hour {
			return fmt.Errorf("stream journal blocked for 18 hours, verify source retention before resuming")
		}
		LOG.Warn("stream journal at capacity, capture paused until writes are checkpointed")
		time.Sleep(5 * time.Second)
	}
}
