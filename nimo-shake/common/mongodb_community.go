package utils

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
	"go.mongodb.org/mongo-driver/mongo/readconcern"
	"go.mongodb.org/mongo-driver/mongo/readpref"
	"go.mongodb.org/mongo-driver/mongo/writeconcern"
	LOG "nimo-shake/pkg/log"
)

type MongoCommunityConn struct {
	Client *mongo.Client
	URL    string
	ctx    context.Context
}

func NewMongoCommunityConn(url string, connectMode string, timeout bool) (*MongoCommunityConn, error) {
	return newMongoConn(url, connectMode, timeout, false)
}

func NewMigrationConn(url string, spool bool) (*MongoCommunityConn, error) {
	return newMongoConn(url, ConnectModePrimary, true, spool)
}

func JournalWriteConcern() *writeconcern.WriteConcern {
	journal := true
	return &writeconcern.WriteConcern{W: "majority", Journal: &journal}
}

func migrationOptions(url string, spool bool) *options.ClientOptions {
	clientOps := options.Client().ApplyURI(url)
	if !spool {
		return clientOps.SetReadConcern(readconcern.Local())
	}
	// Override URI settings for both the target and the checkpoint store.
	// A local read after an ambiguous write must not cause page eviction.
	clientOps.SetReadConcern(readconcern.Majority()).SetWriteConcern(JournalWriteConcern())
	if clientOps.Timeout == nil || *clientOps.Timeout == 0 {
		clientOps.SetTimeout(60 * time.Second)
	}
	return clientOps
}

// The driver's URI errors quote raw URI values, for instance the value of an
// option that failed to percent-decode, so only a fixed category is reported.
// Matching is on the message prefix: matching on substrings would let an
// option value pick the category. The option name is kept for the
// "invalid value for" shape, which the driver builds inside a known option's
// case, so the key it echoes is the name of a real option rather than
// arbitrary user text.
func describeConfigError(err error) string {
	// The driver reads TLS certificate files while building the client; a read
	// failure is an *os.PathError, not a URI problem. The path is not echoed.
	var pathErr *os.PathError
	if errors.As(err, &pathErr) {
		return "unable to read a TLS file"
	}
	detail := err.Error()
	for _, p := range []string{"error parsing uri: ", "error validating uri: "} {
		if strings.HasPrefix(detail, p) {
			detail = strings.TrimPrefix(detail, p)
			break
		}
	}
	switch {
	case strings.HasPrefix(detail, `invalid value for "`):
		if opt := optionNameInConfigError(detail); opt != "" {
			return "invalid value for URI option " + opt
		}
		return "invalid value for a URI option"
	case strings.HasPrefix(detail, "invalid option value"):
		return "invalid value for a URI option"
	case strings.HasPrefix(detail, "invalid option key"):
		return "invalid URI option key"
	case strings.HasPrefix(detail, "invalid 'connect' value"):
		return "invalid value for URI option connect"
	case strings.HasPrefix(detail, "invalid 'directConnection' value"):
		return "invalid value for URI option directConnection"
	case strings.HasPrefix(detail, "invalid password"):
		return "invalid password encoding in the URI"
	case strings.HasPrefix(detail, "must have at least 1 host"):
		return "URI has no host"
	case strings.HasPrefix(detail, "invalid host"):
		return "invalid host or port in the URI"
	case strings.HasPrefix(detail, "scheme must be"):
		return "unsupported URI scheme"
	case strings.HasPrefix(detail, "invalid auth mechanism"):
		return "invalid authentication mechanism"
	case strings.HasPrefix(detail, "unescaped "):
		return "unescaped character in URI credentials"
	case strings.HasPrefix(detail, "unknown read preference"):
		return "invalid readPreference option"
	case strings.HasPrefix(detail, "minPoolSize must be less than or equal to maxPoolSize"):
		return "inconsistent pool size options"
	case strings.HasPrefix(detail, "loadBalanced cannot be set to true if multiple hosts are specified"):
		return "loadBalanced cannot be combined with multiple hosts"
	case strings.HasPrefix(detail, "a direct connection cannot be made if multiple hosts are specified"):
		return "directConnection cannot be combined with multiple hosts"
	case strings.HasPrefix(detail, "lookup "):
		return "SRV lookup failed for the URI host"
	case strings.HasPrefix(detail, "failed to create internal authenticator"),
		strings.HasPrefix(detail, "error creating authenticator"):
		return "invalid authentication configuration"
	default:
		return "invalid URI"
	}
}

func optionNameInConfigError(detail string) string {
	rest := strings.TrimPrefix(detail, `invalid value for "`)
	end := strings.IndexByte(rest, '"')
	if end <= 0 {
		return ""
	}
	name := rest[:end]
	for _, r := range name {
		if (r < 'a' || r > 'z') && (r < 'A' || r > 'Z') && (r < '0' || r > '9') {
			return ""
		}
	}
	return name
}

// The raw URI is never echoed: a password may contain an unescaped '?' and
// defeat any userinfo redaction. Hosts comes from the driver's own parse,
// which for a successful parse is never empty.
func hostList(ops *options.ClientOptions) string {
	return strings.Join(ops.Hosts, ",")
}

func newMongoConn(url, connectMode string, timeout, spool bool) (*MongoCommunityConn, error) {
	clientOps := migrationOptions(url, spool)

	// read pref
	if mode, err := readpref.ModeFromString(connectMode); err != nil {
		return nil, fmt.Errorf("create connectMode[%v] failed: %v", connectMode, err)
	} else if opts, err := readpref.New(mode); err != nil {
		return nil, fmt.Errorf("new mode with connectMode[%v] failed: %v", connectMode, err)
	} else {
		clientOps.SetReadPreference(opts)
	}

	// set timeout
	if !timeout {
		clientOps.SetConnectTimeout(0)
	}

	// create default context
	ctx := context.Background()

	// connect
	client, err := mongo.NewClient(clientOps)
	if err != nil {
		return nil, fmt.Errorf("invalid MongoDB client configuration: %s", describeConfigError(err))
	}
	if err := client.Connect(ctx); err != nil {
		return nil, fmt.Errorf("connect to %s failed: %v", hostList(clientOps), err)
	}

	// ping
	if err = client.Ping(ctx, clientOps.ReadPreference); err != nil {
		return nil, fmt.Errorf("ping to %s failed: %v", hostList(clientOps), err)
	}

	LOG.Info("MongoDB connection established")
	return &MongoCommunityConn{
		Client: client,
		URL:    url,
	}, nil
}

func (conn *MongoCommunityConn) Close() {
	LOG.Info("Closing MongoDB connection")
	conn.Client.Disconnect(conn.ctx)
}
