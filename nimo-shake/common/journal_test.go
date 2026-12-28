package utils

import (
	"testing"
	"time"
)

func TestDurableMongoOptions(t *testing.T) {
	const uri = "mongodb://127.0.0.1/?w=1&journal=false"
	plain := migrationOptions(uri, false)
	if plain.WriteConcern.W != 1 || plain.ReadConcern.Level != "local" || plain.Timeout != nil {
		t.Fatal("non-journal options changed")
	}
	for _, v := range []string{uri, uri + "&timeoutMS=1250", "mongodb://127.0.0.1/?w=0"} {
		o := migrationOptions(v, true)
		wc := o.WriteConcern
		if wc.W != "majority" || wc.Journal == nil || !*wc.Journal || o.ReadConcern.Level != "majority" || o.Timeout == nil || *o.Timeout <= 0 {
			t.Fatal("unsafe journal connection")
		}
	}
	if got := *migrationOptions(uri+"&timeoutMS=1250", true).Timeout; got != 1250*time.Millisecond {
		t.Fatal(got)
	}
}
