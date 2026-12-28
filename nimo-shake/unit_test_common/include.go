package unit_test_common

import "os"

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// Endpoints default to the legacy internal test cluster; local/CI runs can
// override them with the NIMO_TEST_* environment variables.
var (
	TestUrl                 = envOr("NIMO_TEST_URL", "mongodb://100.81.164.186:31881,100.81.164.186:31882,100.81.164.186:31883")
	TestUrlServerless       = envOr("NIMO_TEST_URL_SERVERLESS", "mongodb://100.81.164.181:32155")
	TestUrlServerlessTenant = envOr("NIMO_TEST_URL_SERVERLESS_TENANT", "mongodb://100.81.164.181:36106") // sharding mongos with tenant
	TestUrlSharding         = envOr("NIMO_TEST_URL_SHARDING", "mongodb://100.81.164.181:33010")
)
