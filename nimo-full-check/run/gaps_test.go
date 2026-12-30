package run

import (
	"os"
	"path/filepath"
	"testing"

	checkUtils "nimo-full-check/common"
	conf "nimo-full-check/configure"
	shakeUtils "nimo-shake/common"
	shakeConf "nimo-shake/configure"

	"github.com/stretchr/testify/assert"
)

func mustCrash(t *testing.T, name string, fn func()) {
	t.Helper()
	crashed := false
	var nonString interface{}
	func() {
		defer func() {
			if r := recover(); r != nil {
				if _, ok := r.(string); !ok {
					nonString = r
					return
				}
				crashed = true
			}
		}()
		fn()
	}()
	if nonString != nil {
		t.Fatalf("%s: expected string crash message panic, got %T: %v", name, nonString, nonString)
	}
	if !crashed {
		t.Fatalf("%s: expected LOG.Crashf panic", name)
	}
}

func saveRunGlobals(t *testing.T) {
	t.Helper()
	oldOpts := conf.Opts
	oldShake := shakeConf.Options
	t.Cleanup(func() {
		conf.Opts = oldOpts
		shakeConf.Options = oldShake
	})
}

func baseRunConfig(t *testing.T) {
	t.Helper()
	conf.Opts.Id = "nimo-shake"
	conf.Opts.LogLevel = "info"
	conf.Opts.SourceAccessKeyID = "ak"
	conf.Opts.SourceSecretAccessKey = "sk"
	conf.Opts.SourceSessionToken = ""
	conf.Opts.SourceRegion = "us-east-1"
	conf.Opts.SourceEndpointUrl = "http://127.0.0.1:1"
	conf.Opts.QpsFull = 1000
	conf.Opts.QpsFullBatchNum = 10
	conf.Opts.TargetAddress = "mongodb://127.0.0.1:27119"
	conf.Opts.DiffOutputFile = filepath.Join(t.TempDir(), "diff")
	conf.Opts.Parallel = 1
	conf.Opts.Sample = 0
	conf.Opts.FilterExpression = ""
	conf.Opts.FilterValues = ""
	conf.Opts.ConvertID = ""
	conf.Opts.FilterCollectionWhite = ""
	conf.Opts.FilterCollectionBlack = ""
	conf.Opts.ConvertType = shakeUtils.ConvertMTypeChange
	conf.Opts.CheckMode = checkUtils.CheckModeDynamoDB
	conf.Opts.Version = false
	assert.NoError(t, os.MkdirAll(conf.Opts.DiffOutputFile, 0755))
}

func TestStartCrashesOnInitSessionError(t *testing.T) {
	saveRunGlobals(t)
	baseRunConfig(t)
	// A missing CA bundle makes aws session.NewSession fail deterministically.
	t.Setenv("AWS_CA_BUNDLE", filepath.Join(t.TempDir(), "missing-ca.pem"))

	mustCrash(t, "init session", Start)
}

func TestStartCrashesOnMongoConnectError(t *testing.T) {
	saveRunGlobals(t)
	baseRunConfig(t)
	conf.Opts.TargetAddress = "http://not-a-mongo-uri"

	mustCrash(t, "mongo connect", Start)
}

func TestStartCrashesOnCheckerRunError(t *testing.T) {
	mongoURL := os.Getenv("NIMO_TEST_URL")
	if mongoURL == "" {
		mongoURL = "mongodb://127.0.0.1:27119"
	}
	probe, err := shakeUtils.NewMongoCommunityConn(mongoURL, shakeUtils.ConnectModePrimary, true)
	if err != nil {
		t.Skipf("local mongo not reachable: %v", err)
	}
	probe.Close()

	saveRunGlobals(t)
	baseRunConfig(t)
	// No ListTables handler: the fake endpoint answers with an error, so
	// checker.Run fails while fetching the DynamoDB table list.
	srv, _ := serveFake(t)
	defer srv.Close()
	conf.Opts.Id = "test_fc_run_err"
	conf.Opts.SourceEndpointUrl = srv.URL
	conf.Opts.TargetAddress = mongoURL

	mustCrash(t, "checker run", Start)
}
