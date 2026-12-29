package checkpoint

import (
	"nimo-shake/recovery"
	"os"
	"sync"

	"bytes"
	"encoding/json"
	"fmt"
	"io/ioutil"
	LOG "nimo-shake/third_party/log4go"
	"path/filepath"
	"reflect"
	"strings"
)

// marshal in json
type FileWriter struct {
	dir         string
	fileHandler *sync.Map // file name -> fd
	fileLock    *sync.Map // file name -> lock
}

func NewFileWriter(dir string) *FileWriter {
	// create dir if not exist
	if _, err := os.Stat(dir); err != nil {
		if os.IsNotExist(err) {
			// create dir
			if err = os.Mkdir(dir, 0700); err != nil {
				LOG.Crashf("create dir[%v] failed[%v]", dir, err)
				return nil
			}
		} else {
			LOG.Crashf("stat dir[%v] failed[%v]", dir, err)
			return nil
		}
	}

	return &FileWriter{
		dir:         dir,
		fileHandler: new(sync.Map),
		fileLock:    new(sync.Map),
	}
}

// find current status
func (fw *FileWriter) FindStatus() (string, error) {
	// lock file
	fw.lockFile(CheckpointStatusTable)
	defer fw.unlockFile(CheckpointStatusTable)

	file := fmt.Sprintf("%s/%s", fw.dir, CheckpointStatusTable)
	if _, err := os.Stat(file); err != nil {
		if os.IsNotExist(err) {
			return CheckpointStatusValueEmpty, nil
		}
	}

	jsonFile, err := os.Open(file)
	if err != nil {
		return "", err
	}
	defer jsonFile.Close()

	byteValue, err := ioutil.ReadAll(jsonFile)
	if err != nil {
		return "", err
	}

	var ret Status
	if err := json.Unmarshal(byteValue, &ret); err != nil {
		return "", err
	}

	return ret.checkedValue()
}

// update status
func (fw *FileWriter) UpdateStatus(status string) error {
	// lock file
	fw.lockFile(CheckpointStatusTable)
	defer fw.unlockFile(CheckpointStatusTable)

	file := fmt.Sprintf("%s/%s", fw.dir, CheckpointStatusTable)
	input := &Status{
		Key:              CheckpointStatusKey,
		ConversionFormat: conversionFormat(),
		Value:            status,
	}

	val, e := json.Marshal(input)
	if e != nil {
		return e
	}
	return recovery.Commit(file, val)
}

// extract all checkpoint
func (fw *FileWriter) ExtractCheckpoint() (map[string]map[string]*Checkpoint, error) {
	ckptMap := make(map[string]map[string]*Checkpoint)
	// fileList isn't include directory
	var fileList []string
	err := filepath.Walk(fw.dir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if path != fw.dir && !strings.HasPrefix(filepath.Base(path), ".pending-") {
			pathList := strings.Split(path, "/")
			fileList = append(fileList, pathList[len(pathList)-1])
		}
		return nil
	})

	if err != nil {
		return nil, err
	}

	for _, file := range fileList {
		if FilterCkptCollection(file) {
			continue
		}

		innerMap, err := fw.ExtractSingleCheckpoint(file)
		if err != nil {
			return nil, err
		}
		ckptMap[file] = innerMap
	}

	return ckptMap, nil
}

// extract single checkpoint
func (fw *FileWriter) ExtractSingleCheckpoint(table string) (map[string]*Checkpoint, error) {
	fw.lockFile(table)
	defer fw.unlockFile(table)

	file := fmt.Sprintf("%s/%s", fw.dir, table)
	jsonFile, err := os.Open(file)
	if err != nil {
		return nil, err
	}
	defer jsonFile.Close()

	data, err := fw.readJsonList(jsonFile)
	if err != nil {
		return nil, err
	}

	innerMap := make(map[string]*Checkpoint)
	for _, ele := range data {
		innerMap[ele.ShardId] = ele
	}

	return innerMap, nil
}

// insert checkpoint
func (fw *FileWriter) Insert(ckpt *Checkpoint, table string) error {
	fw.lockFile(table)
	defer fw.unlockFile(table)

	file := fmt.Sprintf("%s/%s", fw.dir, table)
	jsonFile, err := os.OpenFile(file, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0600)
	if err != nil {
		return err
	}
	defer jsonFile.Close()

	if ckpt == nil || ckpt.ShardId == "" {
		return fmt.Errorf("missing checkpoint shard")
	}

	data, e := fw.readJsonList(jsonFile)
	if e != nil {
		return e
	}
	for _, old := range data {
		if old.ShardId == ckpt.ShardId {
			return fmt.Errorf("duplicate shard")
		}
	}
	return fw.writeJsonList(jsonFile, append(data, ckpt))
}

// update checkpoint
func (fw *FileWriter) Update(shardId string, ckpt *Checkpoint, table string) error {
	fw.lockFile(table)
	defer fw.unlockFile(table)

	file := fmt.Sprintf("%s/%s", fw.dir, table)
	jsonFile, err := os.OpenFile(file, os.O_RDWR|os.O_CREATE, 0600)
	if err != nil {
		return err
	}
	defer jsonFile.Close()

	data, err := fw.readJsonList(jsonFile)
	if err != nil {
		return err
	}

	if len(data) == 0 {
		return fmt.Errorf("empty data")
	}

	match := false
	for i := range data {
		if data[i].ShardId == shardId {
			match = true
			data[i] = ckpt
			break
		}
	}
	if !match {
		return fmt.Errorf("shardId[%v] not exists", shardId)
	}

	// Replace the complete file atomically.
	return fw.writeJsonList(jsonFile, data)
}

// update with set
func (fw *FileWriter) UpdateWithSet(shardId string, input map[string]interface{}, table string) error {
	fw.lockFile(table)
	defer fw.unlockFile(table)

	file := fmt.Sprintf("%s/%s", fw.dir, table)
	jsonFile, err := os.OpenFile(file, os.O_RDWR|os.O_CREATE, 0600)
	if err != nil {
		return err
	}
	defer jsonFile.Close()

	data, err := fw.readJsonList(jsonFile)
	if err != nil {
		return err
	}

	if len(data) == 0 {
		return fmt.Errorf("empty data")
	}

	match := false
	for i := range data {
		if data[i].ShardId == shardId {
			match = true
			// set partial
			for key, val := range input {
				field := reflect.ValueOf(data[i]).Elem().FieldByName(key)
				switch field.Kind() {
				case reflect.String:
					v, ok := val.(string)
					if !ok {
						return fmt.Errorf("invalid value for checkpoint field %s", key)
					}
					field.SetString(v)
				case reflect.Invalid:
					printData, _ := json.Marshal(data[i])
					return fmt.Errorf("invalid field[%v], current checkpoint[%s], input checkpoint[%v]",
						key, printData, input)
				default:
					printData, _ := json.Marshal(data[i])
					return fmt.Errorf("unknown type[%v] of field[%v], current checkpoint[%s], input checkpoint[%v]",
						field.Kind(), key, printData, input)
				}
			}

			break
		}
	}
	if !match {
		return fmt.Errorf("shardId[%v] not exists", shardId)
	}

	// Replace the complete file atomically.
	return fw.writeJsonList(jsonFile, data)
}

// query
func (fw *FileWriter) Query(shardId string, table string) (*Checkpoint, error) {
	fw.lockFile(table)
	defer fw.unlockFile(table)

	file := fmt.Sprintf("%s/%s", fw.dir, table)
	jsonFile, err := os.OpenFile(file, os.O_RDWR|os.O_CREATE, 0600)
	if err != nil {
		return nil, err
	}
	defer jsonFile.Close()

	data, err := fw.readJsonList(jsonFile)
	if err != nil {
		return nil, err
	}

	for _, ele := range data {
		if ele.ShardId == shardId {
			return ele, nil
		}
	}

	return nil, fmt.Errorf("not found")
}

// drop
func (fw *FileWriter) DropAll() error {
	var fileList []string
	err := filepath.Walk(fw.dir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if path != fw.dir && !strings.HasPrefix(filepath.Base(path), ".pending-") {
			fileList = append(fileList, path)
		}
		return nil
	})

	if err != nil {
		return err
	}

	LOG.Info("drop file list: %v", fileList)

	for _, file := range fileList {
		fw.lockFile(filepath.Base(file))
		if err := os.Remove(file); err != nil {
			fw.unlockFile(filepath.Base(file))
			return err
		}
		fw.unlockFile(filepath.Base(file))
	}

	return nil
}

// ExtractCheckpoint and the first worker can arrive concurrently.
func (fw *FileWriter) lockFile(table string) {
	val, _ := fw.fileLock.LoadOrStore(table, new(sync.Mutex))
	val.(*sync.Mutex).Lock()
}

func (fw *FileWriter) unlockFile(table string) {
	val, _ := fw.fileLock.Load(table)
	val.(*sync.Mutex).Unlock()
}

func (fw *FileWriter) readJsonList(f *os.File) ([]*Checkpoint, error) {
	byteValue, err := ioutil.ReadAll(f)
	if err != nil {
		return nil, err
	}

	if len(byteValue) > 0 && byteValue[len(byteValue)-1] != 10 {
		return nil, fmt.Errorf("truncated checkpoint")
	}
	byteList := bytes.Split(byteValue, []byte{10})
	ret := make([]*Checkpoint, 0, len(byteList))
	seen := make(map[string]bool, len(byteList))
	for i := 0; i < len(byteList)-1; i++ {
		var ele Checkpoint
		if err := json.Unmarshal(byteList[i], &ele); err != nil {
			return nil, err
		}
		if ele.ShardId == "" || seen[ele.ShardId] {
			return nil, fmt.Errorf("invalid or duplicate checkpoint shard")
		}
		seen[ele.ShardId] = true
		ret = append(ret, &ele)
	}

	return ret, nil
}

func (fw *FileWriter) writeJsonList(f *os.File, input []*Checkpoint) error {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	for _, c := range input {
		if e := enc.Encode(c); e != nil {
			return e
		}
	}
	return recovery.Commit(f.Name(), buf.Bytes())
}

func (fw *FileWriter) IncrCacheFileInsert(table string, shardId string, fileName string,
	lastSequenceNumber string, time string) error {
	return nil
}
