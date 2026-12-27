package incr_sync

import (
	"fmt"
	"io/ioutil"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"nimo-shake/recovery"

	"github.com/aws/aws-sdk-go/aws"
	streams "github.com/aws/aws-sdk-go/service/dynamodbstreams"
)

type logPage struct {
	Previous string
	Records  []*streams.Record
}

type pageEntry struct {
	file string
	end  string
	size int64
}

type spool struct {
	mu                         sync.Mutex
	dir                        string
	pages                      []pageEntry
	nextPage                   int
	bytes, limit               int64
	high, delivered, published string
	eof                        bool
	changed                    chan struct{}
}

func after(a, b string) bool {
	if a == "" || b == "" {
		return a != ""
	}
	a, b = strings.TrimLeft(a, "0"), strings.TrimLeft(b, "0")
	return len(a) > len(b) || len(a) == len(b) && a > b
}

func seqOf(r *streams.Record) string {
	if r == nil || r.Dynamodb == nil {
		return ""
	}
	return aws.StringValue(r.Dynamodb.SequenceNumber)
}

func validatePage(p logPage) (string, error) {
	prev := p.Previous
	if len(p.Records) == 0 {
		return "", fmt.Errorf("empty page")
	}
	for _, r := range p.Records {
		n := seqOf(r)
		if !after(n, prev) || len(n) > 128 || strings.Trim(n, "0123456789") != "" {
			return "", fmt.Errorf("invalid stream order")
		}
		if len(r.Dynamodb.Keys) == 0 || r.EventName == nil || *r.EventName != EventRemove && len(r.Dynamodb.NewImage) == 0 {
			return "", fmt.Errorf("incomplete stream record")
		}
		prev = n
	}
	return prev, nil
}

func openSpool(dir, saved string, mb uint) (*spool, error) {
	if mb == 0 {
		mb = 256
	}
	if e := recovery.Private(dir); e != nil {
		return nil, e
	}
	s := &spool{dir: dir, high: saved, delivered: saved, limit: int64(mb) << 20, changed: make(chan struct{}, 1)}
	files, e := ioutil.ReadDir(dir)
	if e != nil {
		return nil, e
	}
	sort.Slice(files, func(i, j int) bool {
		return after(strings.TrimSuffix(files[j].Name(), ".page"), strings.TrimSuffix(files[i].Name(), ".page"))
	})
	for _, f := range files {
		if strings.HasPrefix(f.Name(), ".pending-") {
			continue
		}
		file := filepath.Join(dir, f.Name())
		var page logPage
		if !f.Mode().IsRegular() || recovery.Read(file, &page) != nil {
			return nil, fmt.Errorf("corrupt CDC spool")
		}
		end, e := validatePage(page)
		if e != nil || end+".page" != f.Name() {
			return nil, fmt.Errorf("bad CDC page")
		}
		if !after(end, saved) {
			if e := os.Remove(file); e != nil {
				return nil, e
			}
			continue
		}
		if page.Previous != s.high {
			// A checkpoint may cover only the first part of the oldest file.
			found := false
			if len(s.pages) == 0 {
				for _, r := range page.Records {
					if seqOf(r) == saved {
						found = true
					}
				}
			}
			if !found {
				return nil, fmt.Errorf("CDC page gap")
			}
		}
		s.high = end
		s.bytes += f.Size()
		s.pages = append(s.pages, pageEntry{file, end, f.Size()})
	}
	s.published = s.high
	return s, nil
}

func (s *spool) notify() {
	s.mu.Lock()
	s.published = s.high
	s.mu.Unlock()
	select {
	case s.changed <- struct{}{}:
	default:
	}
}

func (s *spool) add(rows []*streams.Record) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	page := logPage{s.high, rows}
	end, e := validatePage(page)
	if e != nil {
		return e
	}
	if s.bytes >= s.limit {
		return fmt.Errorf("CDC spool limit")
	}
	path := filepath.Join(s.dir, end+".page")
	size, e := recovery.Save(path, page)
	if e != nil {
		return e
	}
	s.high = end
	s.bytes += size
	s.pages = append(s.pages, pageEntry{path, end, size})
	return nil
}

func (s *spool) next() ([]*streams.Record, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for s.nextPage < len(s.pages) {
		entry := s.pages[s.nextPage]
		if after(entry.end, s.published) {
			return nil, false, nil
		}
		s.nextPage++
		var page logPage
		if e := recovery.Read(entry.file, &page); e != nil {
			return nil, false, e
		}
		if end, err := validatePage(page); err != nil || end != entry.end {
			return nil, false, fmt.Errorf("corrupt CDC page")
		}
		var out []*streams.Record
		for _, r := range page.Records {
			if after(seqOf(r), s.delivered) {
				out = append(out, r)
			}
		}
		s.delivered = entry.end
		return out, false, nil
	}
	return nil, s.eof, nil
}

func (s *spool) ack(pos string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for len(s.pages) > 0 && !after(s.pages[0].end, pos) {
		p := s.pages[0]
		if e := os.Remove(p.file); e != nil {
			return e
		}
		s.pages = s.pages[1:]
		if s.nextPage > 0 {
			s.nextPage--
		}
		s.bytes -= p.size
	}
	return nil
}
