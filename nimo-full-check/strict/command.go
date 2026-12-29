// Package strict verifies an explicit set of mchange tables in both directions.
package strict

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"time"

	utils "nimo-shake/common"

	"github.com/jessevdk/go-flags"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
	"go.mongodb.org/mongo-driver/mongo/readconcern"
	"go.mongodb.org/mongo-driver/mongo/readpref"
)

type config struct {
	ID       string `short:"i" long:"id" required:"true" description:"Target database"`
	Target   string `short:"t" long:"targetAddress" env:"MONGODB_URI" required:"true" description:"MongoDB URI"`
	Access   string `short:"s" long:"sourceAccessKeyID" env:"AWS_ACCESS_KEY_ID" required:"true"`
	Secret   string `long:"sourceSecretAccessKey" env:"AWS_SECRET_ACCESS_KEY" required:"true"`
	Token    string `long:"sourceSessionToken" env:"AWS_SESSION_TOKEN"`
	Region   string `long:"sourceRegion" required:"true"`
	Endpoint string `long:"sourceEndpointUrl"`
	Tables   string `long:"filterCollectionWhite" required:"true" description:"Explicit table names separated by semicolons"`
	Prefix   string `long:"convertId" description:"Top-level _id prefix used for the migration"`
	Filter   string `long:"filterExpression" description:"Scan filter used for the migration"`
	Values   string `long:"filterValues" description:"Filter bindings in NimoShake format"`
	Numbers  string `long:"numbers" choice:"exact" choice:"double" default:"exact" description:"Expected BSON number encoding"`
	Batch    int64  `long:"qpsFullBatchNum" default:"128" description:"Items evaluated per scan page"`
	QPS      int    `long:"qpsFull" default:"100" description:"Rate limit for DynamoDB data requests"`
}

func (c config) validate() ([]string, error) {
	if c.ID == "" || c.Target == "" || c.Region == "" || c.Access == "" || c.Secret == "" ||
		c.QPS < 1 || c.QPS > 1000000 || c.Batch < 1 || c.Batch > 10000 {
		return nil, fmt.Errorf("invalid connection or rate parameters")
	}
	if strings.ContainsAny(c.Prefix, ".\x00") || strings.HasPrefix(c.Prefix, "$") {
		return nil, fmt.Errorf("invalid _id prefix")
	}
	if c.Values != "" && (c.Filter == "" || len(utils.ParseAttributes(c.Values)) != len(strings.Split(c.Values, "~~~"))) {
		return nil, fmt.Errorf("invalid or duplicate filter bindings")
	}
	seen := map[string]bool{}
	names := strings.Split(c.Tables, ";")
	for i, name := range names {
		name = strings.TrimSpace(name)
		if name == "" || seen[name] {
			return nil, fmt.Errorf("empty or duplicate table in scope")
		}
		seen[name] = true
		names[i] = name
	}
	return names, nil
}

const (
	clean      = 0
	incomplete = 1
	different  = 2
	review     = 3
)

// Command writes one JSON result per completed table. An error always takes
// precedence over earlier differences. Diagnostics exclude connection strings,
// item contents and driver errors that could contain them.
func Command(args []string, out, diagnostics io.Writer) int {
	var cfg config
	parser := flags.NewParser(&cfg, flags.HelpFlag)
	parser.Name = "nimo-full-check strict"
	rest, err := parser.ParseArgs(args)
	if e, ok := err.(*flags.Error); ok && e.Type == flags.ErrHelp {
		parser.WriteHelp(out)
		return clean
	}
	if err != nil || len(rest) != 0 {
		fmt.Fprintln(diagnostics, "invalid strict arguments, see nimo-full-check strict --help")
		return incomplete
	}
	names, err := cfg.validate()
	if err != nil {
		fmt.Fprintln(diagnostics, err)
		return incomplete
	}
	if err := utils.InitSession(cfg.Access, cfg.Secret, cfg.Token, cfg.Region, cfg.Endpoint, 3, 10000); err != nil {
		fmt.Fprintln(diagnostics, "DynamoDB session setup failed")
		return incomplete
	}
	src, err := utils.CreateDynamoSession("info")
	if err != nil {
		fmt.Fprintln(diagnostics, "DynamoDB client setup failed")
		return incomplete
	}

	ctx := context.Background()
	opts := options.Client().ApplyURI(cfg.Target).
		SetReadPreference(readpref.Primary()).
		SetReadConcern(readconcern.Majority()).
		SetSocketTimeout(30 * time.Second)
	client, err := mongo.Connect(ctx, opts)
	if err != nil {
		fmt.Fprintln(diagnostics, "MongoDB client setup failed")
		return incomplete
	}
	defer client.Disconnect(ctx)
	pace := time.NewTicker(time.Second / time.Duration(cfg.QPS))
	defer pace.Stop()
	status := clean
	for _, name := range names {
		coll := client.Database(cfg.ID).Collection(name)
		result, err := verify(src, mongoTable{coll}, cfg, name, func() { <-pace.C })
		if err != nil {
			fmt.Fprintf(diagnostics, "table %q incomplete: %v\n", name, err)
			return incomplete
		}
		if err := json.NewEncoder(out).Encode(result); err != nil {
			return incomplete
		}
		status = result.exit(status)
	}
	return status
}
