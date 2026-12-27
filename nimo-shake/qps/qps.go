package qps

import (
	"sync"
	"time"
)

type Qos struct {
	Bucket chan struct{}

	limit int // qps
	done  chan struct{}
	once  sync.Once
}

func StartQoS(limit int) *Qos {
	q := new(Qos)
	q.limit = limit
	q.done = make(chan struct{})
	q.Bucket = make(chan struct{}, limit)

	go q.timer()
	return q
}

func (q *Qos) timer() {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-q.done:
			return
		case <-ticker.C:
		}
	fill:
		for i := 0; i < q.limit; i++ {
			select {
			case q.Bucket <- struct{}{}:
			default:
				break fill
			}
		}
	}
}

func (q *Qos) Close() {
	q.once.Do(func() { close(q.done) })
}
