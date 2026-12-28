package utils

import (
	"errors"
	"math/big"
	"regexp"
	"strconv"
	"strings"

	"github.com/aws/aws-sdk-go/service/dynamodb"
)

type image = map[string]*dynamodb.AttributeValue

// Predicate matches a DynamoDB image before any target type conversions.
type Predicate func(image) bool

type condition struct {
	rest  string
	attrs image
	used  map[string]bool
}

var tokenPattern = regexp.MustCompile("^(?:[A-Za-z][A-Za-z0-9_]*|:[A-Za-z0-9_]+|[0-9]+|<>|<=|>=|[.,()=<>\\[\\]])")
var decimalPattern = regexp.MustCompile("^[+-]?(?:[0-9]+(?:\\.[0-9]*)?|\\.[0-9]+)(?:[Ee][+-]?[0-9]{1,3})?$")
var invalidFilter = errors.New("invalid or unsupported row filter or attribute bindings")

func (p *condition) next() string {
	p.rest = strings.TrimSpace(p.rest)
	tok := tokenPattern.FindString(p.rest)
	p.rest = p.rest[len(tok):]
	return tok
}

func (p *condition) take(s string) bool {
	rest := p.rest
	if strings.EqualFold(p.next(), s) {
		return true
	}
	p.rest = rest
	return false
}

// CompileFilter compiles the string and number conditions supported during
// incremental sync and reverse checks. A nil predicate means no row filter.
// Unsupported expressions or ambiguous bindings must fail closed.
func CompileFilter(expr, values string) (Predicate, error) {
	if expr == "" && values == "" {
		return nil, nil
	}
	if len(expr) > 4096 || len(values) > 8192 {
		return nil, invalidFilter
	}
	p := condition{rest: expr, attrs: ParseAttributes(values), used: map[string]bool{}}
	if len(p.attrs) != len(strings.Split(values, "~~~")) {
		return nil, invalidFilter
	}
	for _, a := range p.attrs {
		if a.N != nil && !decimalPattern.MatchString(*a.N) {
			return nil, errors.New("bad numeric filter")
		}
	}
	match := p.parse(0, 0)
	if match == nil || strings.TrimSpace(p.rest) != "" || len(p.used) != len(p.attrs) {
		return nil, invalidFilter
	}
	return match, nil
}

func combine(a, b Predicate, and bool) Predicate {
	return func(m image) bool {
		if and {
			return a(m) && b(m)
		}
		return a(m) || b(m)
	}
}

func (p *condition) parse(level, depth int) Predicate {
	if depth > 32 {
		return nil
	}
	if level < 2 {
		op := []string{"OR", "AND"}[level]
		a := p.parse(level+1, depth)
		for a != nil && p.take(op) {
			b := p.parse(level+1, depth)
			if b == nil {
				return nil
			}
			a = combine(a, b, level == 1)
		}
		return a
	}
	if p.take("NOT") {
		a := p.parse(2, depth+1)
		if a == nil {
			return nil
		}
		return func(m image) bool { return !a(m) }
	}
	if p.take("(") {
		a := p.parse(0, depth+1)
		if !p.take(")") {
			return nil
		}
		return a
	}
	prefix := p.take("begins_with")
	if prefix && !p.take("(") {
		return nil
	}
	path := p.path()
	if path == nil {
		return nil
	}
	op := p.next()
	if prefix && op != "," {
		return nil
	}
	a := p.value()
	if a == nil {
		return nil
	}
	if prefix {
		if a.S == nil || !p.take(")") {
			return nil
		}
		return func(m image) bool {
			v := path(m)
			return v != nil && v.S != nil && strings.HasPrefix(*v.S, *a.S)
		}
	}
	if strings.EqualFold(op, "BETWEEN") {
		if !p.take("AND") {
			return nil
		}
		b := p.value()
		if b == nil || (a.N == nil) != (b.N == nil) {
			return nil
		}
		return combine(compareValue(path, ">=", a), compareValue(path, "<=", b), true)
	}
	switch op {
	case "=", "<>", ">", ">=", "<", "<=":
		return compareValue(path, op, a)
	}
	return nil
}

func (p *condition) value() *dynamodb.AttributeValue {
	tok := p.next()
	p.used[tok] = true
	return p.attrs[tok]
}

type getter func(image) *dynamodb.AttributeValue
type step struct {
	key   string
	index int
}

func (p *condition) path() getter {
	var parts []step
	for {
		if len(parts) > 32 {
			return nil
		}
		if len(parts) > 0 && p.take("[") {
			i, e := strconv.Atoi(p.next())
			if e != nil || !p.take("]") {
				return nil
			}
			parts = append(parts, step{index: i})
			continue
		}
		if len(parts) > 0 && !p.take(".") {
			break
		}
		k := p.next()
		if k == "" || !(k[0] >= 'a' && k[0] <= 'z' || k[0] >= 'A' && k[0] <= 'Z') {
			return nil
		}
		parts = append(parts, step{key: k})
	}
	return func(m image) *dynamodb.AttributeValue {
		v := m[parts[0].key]
		for _, s := range parts[1:] {
			if v == nil {
				return nil
			}
			if s.key != "" {
				v = v.M[s.key]
			} else if s.index < len(v.L) {
				v = v.L[s.index]
			} else {
				return nil
			}
		}
		return v
	}
}

func compareValue(path getter, op string, a *dynamodb.AttributeValue) Predicate {
	var want *big.Rat
	if a.N != nil {
		want, _ = new(big.Rat).SetString(*a.N)
	}
	return func(m image) bool {
		v := path(m)
		if v == nil {
			return false
		}
		var c int
		switch {
		case v.S != nil && a.S != nil:
			c = strings.Compare(*v.S, *a.S)
		case v.N != nil && want != nil:
			n, ok := new(big.Rat).SetString(*v.N)
			if !ok {
				return false
			}
			c = n.Cmp(want)
		default:
			return op == "<>"
		}
		switch op {
		case "=":
			return c == 0
		case "<>":
			return c != 0
		case ">":
			return c > 0
		case "<":
			return c < 0
		case "<=":
			return c <= 0
		default:
			return c >= 0
		}
	}
}
