package incr_sync

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"
	"time"

	"nimo-shake/checkpoint"
	utils "nimo-shake/common"
	conf "nimo-shake/configure"
	"nimo-shake/writer"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
)

// Run the election after the checkpoint acknowledgement, before page eviction.
type electionCheckpoint struct {
	checkpoint.Writer
	elect func()
}

func (c electionCheckpoint) UpdateWithSet(id string, fields map[string]interface{}, table string) error {
	if err := c.Writer.UpdateWithSet(id, fields, table); err != nil {
		return err
	}
	c.elect()
	return nil
}

func TestDurableReplicaFailover(t *testing.T) {
	uri := os.Getenv("NIMO_TEST_REPLICA_URI")
	if uri == "" {
		t.Skip("requires a disposable local three-member nimo_test_41 replica set")
	}
	re := regexp.MustCompile(`^mongodb://(127\.0\.0\.1:[0-9]+,127\.0\.0\.1:[0-9]+,127\.0\.0\.1:[0-9]+)/\?replicaSet=nimo_test_41&w=1$`)
	match := re.FindStringSubmatch(uri)
	if match == nil {
		t.Fatal("refusing to run outside the disposable loopback test set")
	}
	hosts := strings.Split(match[1], ",")
	sort.Strings(hosts)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	prev := conf.Options
	defer func() { conf.Options = prev }()
	conf.Options.Spool = true
	d := testStreamShard(t)
	d.ns = utils.NS{Database: fmt.Sprintf("nimo_test_%d", time.Now().UnixNano()), Collection: "items"}
	target := writer.NewMongoCommunityWriter("test", uri, d.ns)
	if target == nil {
		t.Fatal("connection failed")
	}
	defer target.Close()
	client := target.GetSession().(*mongo.Client)
	admin := client.Database("admin")
	primary := func() string {
		var info struct {
			SetName  string   `bson:"setName"`
			Hosts    []string `bson:"hosts"`
			Me       string   `bson:"me"`
			Writable bool     `bson:"isWritablePrimary"`
		}
		if admin.RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&info) != nil || !info.Writable {
			return ""
		}
		sort.Strings(info.Hosts)
		if info.SetName != "nimo_test_41" || strings.Join(info.Hosts, ",") != strings.Join(hosts, ",") {
			t.Fatal("unexpected replica set membership")
		}
		return info.Me
	}
	old := primary()
	if old == "" {
		t.Fatal("test set not ready")
	}
	db := client.Database(d.ns.Database)
	defer db.Drop(ctx)
	cpName := d.ns.Database + "_checkpoint"
	cp := checkpoint.NewMongoWriter(uri, cpName)
	if cp == nil {
		t.Fatal("checkpoint connection failed")
	}
	defer cp.Close()
	defer client.Database(cpName).Drop(ctx)
	id := *d.shard.Shard.ShardId
	if err := cp.Insert(&checkpoint.Checkpoint{ShardId: id, SequenceNumber: "8"}, d.ns.Collection); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(t.TempDir(), "events")
	pendingBatch(t, d, dir, true)
	file := filepath.Join(dir, "9.page")
	elected := false
	d.ckptWriter = electionCheckpoint{cp, func() {
		if _, err := os.Stat(file); err != nil {
			t.Fatal("premature journal removal", err)
		}
		err := admin.RunCommand(ctx, bson.D{{Key: "replSetStepDown", Value: 30}, {Key: "secondaryCatchUpPeriodSecs", Value: 10}}).Err()
		if err != nil && !mongo.IsNetworkError(err) {
			t.Fatal(err)
		}
		for ctx.Err() == nil {
			if next := primary(); next != "" && next != old {
				t.Logf("elected %s after %s", next, old)
				elected = true
				break
			}
			time.Sleep(200 * time.Millisecond)
		}
		if !elected {
			t.Fatal("no new primary")
		}
	}}
	if err := d.executeBatches(writer.JournalWriter{MongoCommunityWriter: target}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(file); !elected || !os.IsNotExist(err) {
		t.Fatal("journal page not retired after election", err)
	}
	if row, err := cp.Query(id, d.ns.Collection); err != nil || row.SequenceNumber != "9" {
		t.Fatal("lost checkpoint", err)
	}
	if err := db.Collection(d.ns.Collection).FindOne(ctx, bson.M{"pk": "9"}).Err(); err != nil {
		t.Fatal("lost target write", err)
	}
}
