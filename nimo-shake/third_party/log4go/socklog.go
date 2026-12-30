// Copyright (C) 2010, Kyle Lemons <kyle@kylelemons.net>.  All rights reserved.

package log4go

import (
	"encoding/json"
	"fmt"
	"net"
	"os"
	"time"
)

// This log writer sends output to a socket
type SocketLogWriter struct {
	w        chan *LogRecord
	done     chan struct{}
	finished chan struct{}
}

// This is the SocketLogWriter's output method
func (w *SocketLogWriter) LogWrite(rec *LogRecord) {
	// Once shutdown has started, drop the record without enqueueing it, even if
	// the queue still has room (a plain select could otherwise pick the send case).
	select {
	case <-w.done:
		return
	default:
	}
	select {
	case w.w <- rec:
		// send succeed
	case <-w.done:
		// logger closed; drop the record instead of panicking on a closed channel
		return
	}
}

func (w *SocketLogWriter) Close() {
	close(w.done)
	select {
	case <-w.finished:
	case <-time.After(2 * time.Second):
	}
}

func NewSocketLogWriter(proto, hostport string) *SocketLogWriter {
	sock, err := net.Dial(proto, hostport)
	if err != nil {
		fmt.Fprintf(os.Stderr, "NewSocketLogWriter(%q): %s\n", hostport, err)
		return nil
	}

	w := &SocketLogWriter{
		w:        make(chan *LogRecord, LogBufferLength),
		done:     make(chan struct{}),
		finished: make(chan struct{}),
	}

	write := func(rec *LogRecord) bool {
		// Marshall into JSON
		js, err := json.Marshal(rec)
		if err != nil {
			_, _ = fmt.Fprintf(os.Stderr, "SocketLogWriter(%q): %s", hostport, err)
			return false
		}
		if _, err = sock.Write(js); err != nil {
			_, _ = fmt.Fprintf(os.Stderr, "SocketLogWriter(%q): %s", hostport, err)
			return false
		}
		return true
	}

	go func() {
		defer func() {
			if sock != nil && proto == "tcp" {
				sock.Close()
			}
			close(w.finished)
		}()

		for {
			select {
			case rec, ok := <-w.w:
				if !ok {
					return
				}
				if !write(rec) {
					return
				}
			case <-w.done:
				// Drain remaining buffered records before exiting.
				for {
					select {
					case rec, ok := <-w.w:
						if !ok {
							return
						}
						if !write(rec) {
							return
						}
					default:
						return
					}
				}
			}
		}
	}()

	return w
}
