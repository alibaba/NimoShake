package utils

import (
	"os"
	"path/filepath"
	"strings"

	"nimo-shake/pkg/log"
)

const (
	GolangSecurityTime = "2006-01-02T15:04:05Z"

	ConvertTypeRaw     = "raw"
	ConvertTypeChange  = "change"
	ConvertMTypeChange = "mchange"
	ConvertTypeSame    = "same" // used in dynamodb -> dynamo-proxy

	SyncModeAll  = "all"
	SyncModeFull = "full"
	SyncModeIncr = "incr"

	TargetTypeMongo             = "mongodb"
	TargetTypeAliyunDynamoProxy = "aliyun_dynamo_proxy"

	TargetMongoDBTypeReplica  = "replica"
	TargetMongoDBTypeSharding = "sharding"

	TargetDBExistRename = "rename"
	TargetDBExistDrop   = "drop"

	SIGNALPROFILE = 31
	SIGNALSTACK   = 30
)

var (
	Version   = "$"
	StartTime string
)

func InitialLogger(logFile string, level string, logBuffer bool) bool {
	verbose := 2 // console only
	if logFile != "" {
		verbose = 0 // file only
		if err := os.MkdirAll("logs", 0755); err != nil {
			return false
		}
	}
	// logBuffer=true keeps the buffered (high-throughput) syncer; logFlush is
	// its inverse (true = unbuffered, every record written immediately).
	if err := log.New(level, "logs", logFile, !logBuffer, 500, 7, verbose); err != nil {
		return false
	}
	// lumberjack opens the target lazily on first write, so log.New succeeding
	// does not prove the file is usable. Validate the actual target is writable
	// now so startup fails fast on an unusable log file (e.g. a parent path that
	// is a regular file). Create owner-only (0600): logs may contain synced
	// record content and must not be world-readable.
	if logFile != "" {
		f, err := os.OpenFile(filepath.Join("logs", logFile), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0600)
		if err != nil {
			return false
		}
		_ = f.Close()
	}
	return true
}

/**
 * block password in mongo_urls:
 * two kind mongo_urls:
 * 1. mongodb://username:password@address
 * 2. username:password@address
 */
func BlockMongoUrlPassword(url, replace string) string {
	colon := strings.Index(url, ":")
	if colon == -1 || colon == len(url)-1 {
		return url
	} else if url[colon+1] == '/' {
		// find the second '/'
		for colon++; colon < len(url); colon++ {
			if url[colon] == ':' {
				break
			}
		}

		if colon == len(url) {
			return url
		}
	}

	at := strings.Index(url, "@")
	if at == -1 || at == len(url)-1 || at <= colon {
		return url
	}

	newUrl := make([]byte, 0, len(url))
	for i := 0; i < len(url); i++ {
		if i <= colon || i > at {
			newUrl = append(newUrl, byte(url[i]))
		} else if i == at {
			newUrl = append(newUrl, []byte(replace)...)
			newUrl = append(newUrl, byte(url[i]))
		}
	}
	return string(newUrl)
}
