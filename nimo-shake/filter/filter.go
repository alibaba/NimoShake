package filter

import (
	"fmt"
	"strings"
)

const Sep = ";"

var f = &Filter{}

type Filter struct {
	collectionWhiteMap map[string]bool
	collectionBlackMap map[string]bool
	err                error
}

// Init is called before any migration or verification workers start.
func Init(collectionWhite, collectionBlack string) {
	f = &Filter{}
	if collectionWhite != "" && collectionBlack != "" {
		f.err = fmt.Errorf("cannot use both include and exclude lists")
		return
	}
	f.collectionWhiteMap, f.err = parseNames(collectionWhite)
	if f.err == nil {
		f.collectionBlackMap, f.err = parseNames(collectionBlack)
	}
}

func parseNames(raw string) (map[string]bool, error) {
	names := make(map[string]bool)
	if raw != "" {
		for _, part := range strings.Split(raw, Sep) {
			name := strings.TrimSpace(part)
			if name == "" || names[name] {
				return nil, fmt.Errorf("empty or repeated table name %q", name)
			}
			names[name] = true
		}
	}
	return names, nil
}

func IsFilter(collection string) bool {
	if f.err != nil {
		return true
	}
	if len(f.collectionWhiteMap) != 0 {
		return !f.collectionWhiteMap[collection]
	}
	return f.collectionBlackMap[collection]
}

func FilterList(collectionList []string) []string {
	ret := make([]string, 0, len(collectionList))
	for _, name := range collectionList {
		if !IsFilter(name) {
			ret = append(ret, name)
		}
	}
	return ret
}

// SelectTables returns an error instead of treating a partial or empty
// intersection as a successful copy or verification.
func SelectTables(available []string) ([]string, error) {
	if f.err != nil {
		return nil, f.err
	}
	found := make(map[string]bool, len(available))
	for _, name := range available {
		if name == "" || found[name] {
			return nil, fmt.Errorf("invalid table inventory entry %q", name)
		}
		found[name] = true
	}
	for name := range f.collectionWhiteMap {
		if !found[name] {
			return nil, fmt.Errorf("requested table %q not found", name)
		}
	}
	selected := FilterList(available)
	if len(selected) == 0 {
		return nil, fmt.Errorf("no tables selected")
	}
	return selected, nil
}

// Pin resolves a migration against the source inventory exactly once. Tables
// created later must not be silently added to the full scan or stream readers.
func Pin(available []string) ([]string, error) {
	names, err := SelectTables(available)
	if err != nil {
		return nil, err
	}
	found := make(map[string]bool, len(available))
	for _, name := range available {
		found[name] = true
	}
	for name := range f.collectionBlackMap {
		if !found[name] {
			return nil, fmt.Errorf("excluded table %q not found in source", name)
		}
	}
	pinned := make(map[string]bool, len(names))
	for _, name := range names {
		pinned[name] = true
	}
	f = &Filter{collectionWhiteMap: pinned}
	return names, nil
}
