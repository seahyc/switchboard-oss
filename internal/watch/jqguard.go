package watch

import (
	"errors"
	"fmt"
	"math"
	"math/big"
	"reflect"
	"strconv"
	"strings"

	"github.com/itchyny/gojq"
)

// A subscriber's jq runs on every event, in the daemon. gojq checks its
// context only between steps, so a time limit alone does not stop one step
// that builds a huge value ("x" * 1e9, or a value that refers to itself 2^40
// times and is then serialised). CompileJQ therefore rewrites the program so
// that every place a value can grow in one step is checked:
//
//   - a + b and a * b check their operands before computing (string repetition,
//     concatenation, big integers);
//   - array, object and string construction, assignments and every built-in
//     call (except the few that only select part of their input and may stand
//     in a path expression) check the size of what they produce, counting
//     shared values once per reference, so self-referential growth is caught;
//   - obviously huge literals (range(1e9), "x" * 1e9) are refused at once.
//
// What is left is growth spread over many steps, which the time limit and
// runJQ's allocation watchdog bound.
const (
	// maxJQBytes caps the string bytes in one value (shared strings counted
	// once per reference).
	maxJQBytes = 8 << 20
	// maxJQNodes caps the containers and scalars in one value, likewise.
	maxJQNodes = 1 << 18
	// maxJQBigBits caps an integer's size.
	maxJQBigBits = 1 << 16
	// maxJQLiteral caps a literal count given to range, limit, repetition….
	maxJQLiteral = 100000
)

// errJQLimit marks a value over the limits; it counts against the watcher.
var errJQLimit = errors.New("over the size limit for watcher jq")

// limitError is what the guard functions return to jq.
type limitError struct{ what string }

func (e *limitError) Error() string { return errJQLimit.Error() + ": " + e.what }
func (e *limitError) Unwrap() error { return errJQLimit }

// Built-ins left unchecked: they return part of their input (or nothing), so
// they cannot grow a value, and they may stand in a path expression
// (del(.[] | select(…)), first(.a[]) |= …), which a checked call cannot.
var jqPathSafe = map[string]bool{
	"select": true, "empty": true, "error": true, "recurse": true,
	"first": true, "last": true, "limit": true, "skip": true, "nth": true,
	"until": true, "while": true, "repeat": true, "getpath": true,
	"values": true, "nulls": true, "booleans": true, "numbers": true, "strings": true,
	"arrays": true, "objects": true, "iterables": true, "scalars": true,
}

// Built-ins whose literal numeric arguments are counts.
var jqCounted = map[string]bool{"range": true, "limit": true, "skip": true, "nth": true, "combinations": true}

const (
	guardSize = "_sb_size"
	guardAdd  = "_sb_add"
	guardMul  = "_sb_mul"
)

// jqGuardOptions registers the guard functions with the compiler.
func jqGuardOptions() []gojq.CompilerOption {
	return []gojq.CompilerOption{
		gojq.WithFunction(guardSize, 1, 1, func(in any, args []any) any {
			v := args[0]
			if sameContainer(in, v) {
				return v
			}
			if err := checkSize(v); err != nil {
				return err
			}
			return v
		}),
		gojq.WithFunction(guardAdd, 2, 2, func(_ any, args []any) any {
			l, r := args[0], args[1]
			if ls, ok := l.(string); ok {
				if rs, ok := r.(string); ok && len(ls)+len(rs) > maxJQBytes {
					return &limitError{"string concatenation"}
				}
			}
			if la, ok := l.([]any); ok {
				if ra, ok := r.([]any); ok && len(la)+len(ra) > maxJQNodes {
					return &limitError{"array concatenation"}
				}
			}
			if err := checkBig(l, r, func(a, b int) int { return max(a, b) + 1 }); err != nil {
				return err
			}
			return []any{l, r}
		}),
		gojq.WithFunction(guardMul, 2, 2, func(_ any, args []any) any {
			l, r := args[0], args[1]
			for _, p := range [][2]any{{l, r}, {r, l}} {
				if s, ok := p[0].(string); ok {
					if n, ok := gojq.ToFloat64(p[1]); ok && n > 0 && (n > maxJQBytes || float64(len(s))*n > maxJQBytes) {
						return &limitError{"string repetition"}
					}
				}
			}
			if err := checkBig(l, r, func(a, b int) int { return a + b }); err != nil {
				return err
			}
			return []any{l, r}
		}),
	}
}

func bitLen(v any) (int, bool) {
	switch v := v.(type) {
	case int:
		return 64, true
	case *big.Int:
		return v.BitLen(), true
	}
	return 0, false
}

// checkBig refuses integer arithmetic whose result would be too large.
func checkBig(l, r any, bits func(a, b int) int) error {
	a, ok1 := bitLen(l)
	b, ok2 := bitLen(r)
	if ok1 && ok2 && bits(a, b) > maxJQBigBits {
		return &limitError{"integer size"}
	}
	return nil
}

// sameContainer reports whether v is in itself (a filter returned its input).
func sameContainer(in, v any) bool {
	switch v := v.(type) {
	case map[string]any:
		w, ok := in.(map[string]any)
		return ok && len(v) == len(w) && reflect.ValueOf(v).UnsafePointer() == reflect.ValueOf(w).UnsafePointer()
	case []any:
		w, ok := in.([]any)
		return ok && len(v) == len(w) && (len(v) == 0 || &v[0] == &w[0])
	}
	return false
}

// checkSize walks v as serialisation would (shared values once per
// reference) and stops at the first limit, so its cost is bounded too.
func checkSize(v any) error {
	nodes, bytes := 0, 0
	stack := []any{v}
	for len(stack) > 0 {
		x := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		nodes++
		if nodes > maxJQNodes {
			return &limitError{"too many values"}
		}
		switch x := x.(type) {
		case string:
			bytes += len(x)
		case *big.Int:
			bytes += x.BitLen() / 8
		case []any:
			stack = append(stack, x...)
		case map[string]any:
			for k, e := range x {
				bytes += len(k)
				stack = append(stack, e)
			}
		}
		if bytes > maxJQBytes {
			return &limitError{"too large"}
		}
	}
	return nil
}

// guardQuery checks a parsed program and rewrites it in place (see above).
func guardQuery(q *gojq.Query) error {
	g := &guarder{}
	g.walk(reflect.ValueOf(q))
	return g.err
}

type guarder struct{ err error }

func (g *guarder) fail(format string, a ...any) {
	if g.err == nil {
		g.err = fmt.Errorf(format, a...)
	}
}

// walk visits the tree depth first and rewrites each query and term after its
// children, so the nodes it inserts are never visited again.
func (g *guarder) walk(v reflect.Value) {
	if g.err != nil {
		return
	}
	switch v.Kind() {
	case reflect.Pointer:
		if v.IsNil() {
			return
		}
		g.walk(v.Elem())
		switch n := v.Interface().(type) {
		case *gojq.Query:
			g.query(n)
		case *gojq.Term:
			g.term(n)
		case *gojq.FuncDef:
			if strings.HasPrefix(n.Name, "_") {
				g.fail("function names may not start with _ (%s)", n.Name)
			}
		}
	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			if v.Type().Field(i).IsExported() {
				g.walk(v.Field(i))
			}
		}
	case reflect.Slice:
		for i := 0; i < v.Len(); i++ {
			g.walk(v.Index(i))
		}
	}
}

func call(name string, args ...*gojq.Query) *gojq.Term {
	return &gojq.Term{Type: gojq.TermTypeFunc, Func: &gojq.Func{Name: name, Args: args}}
}

// wrapTerm makes t's value pass through the size check; its suffixes stay
// outside so they apply to the checked value.
func wrapTerm(t *gojq.Term) {
	inner := *t
	inner.SuffixList = nil
	*t = gojq.Term{Type: gojq.TermTypeFunc, Func: &gojq.Func{Name: guardSize, Args: []*gojq.Query{{Term: &inner}}}, SuffixList: t.SuffixList}
}

func (g *guarder) term(t *gojq.Term) {
	switch t.Type {
	case gojq.TermTypeFunc:
		name := t.Func.Name
		if strings.HasPrefix(name, "_") {
			g.fail("functions starting with _ are not available (%s)", name)
			return
		}
		if jqCounted[name] {
			for _, a := range t.Func.Args {
				if n, ok := literalNumber(a); ok && math.Abs(n) > maxJQLiteral {
					g.fail("%s: a count over %d", name, maxJQLiteral)
					return
				}
			}
		}
		if !jqPathSafe[name] {
			wrapTerm(t)
		}
	case gojq.TermTypeArray, gojq.TermTypeObject, gojq.TermTypeFormat:
		wrapTerm(t)
	case gojq.TermTypeString:
		if len(t.Str.Queries) > 0 {
			wrapTerm(t)
		}
	}
}

// binTemplate is `_sb_op(L; R) as [$__sb_l, $__sb_r] | _sb_size($__sb_l op $__sb_r)`:
// the operands are checked before the operation runs.
func binTemplate(guard, op string, l, r *gojq.Query) *gojq.Query {
	q, err := gojq.Parse(guard + "(0; 0) as [$__sb_l, $__sb_r] | " + guardSize + "($__sb_l " + op + " $__sb_r)")
	if err != nil {
		panic(err)
	}
	q.Left.Term.Func.Args = []*gojq.Query{l, r}
	return q
}

func (g *guarder) query(q *gojq.Query) {
	switch q.Op {
	case gojq.OpAdd, gojq.OpMul:
		if q.Op == gojq.OpMul {
			for _, p := range [][2]*gojq.Query{{q.Left, q.Right}, {q.Right, q.Left}} {
				if n, ok := literalNumber(p[1]); ok && !isNumberLiteral(p[0]) && math.Abs(n) > maxJQLiteral {
					g.fail("string repetition: a count over %d", maxJQLiteral)
					return
				}
			}
		}
		guard, op := guardAdd, "+"
		if q.Op == gojq.OpMul {
			guard, op = guardMul, "*"
		}
		t := binTemplate(guard, op, q.Left, q.Right)
		*q = gojq.Query{FuncDefs: q.FuncDefs, Term: &gojq.Term{Type: gojq.TermTypeQuery, Query: t}}
	case gojq.OpUpdateAdd, gojq.OpUpdateMul:
		g.fail("+= and *= are not available (write x = x + y)")
	case gojq.OpAssign, gojq.OpModify, gojq.OpUpdateSub, gojq.OpUpdateDiv, gojq.OpUpdateMod, gojq.OpUpdateAlt:
		inner := &gojq.Query{Left: q.Left, Op: q.Op, Right: q.Right}
		*q = gojq.Query{FuncDefs: q.FuncDefs, Term: call(guardSize, inner)}
	}
}

func isNumberLiteral(q *gojq.Query) bool {
	_, ok := literalNumber(q)
	return ok
}

// literalNumber reads a number literal, possibly negated or parenthesised.
func literalNumber(q *gojq.Query) (float64, bool) {
	if q == nil || q.Term == nil || len(q.FuncDefs) > 0 {
		return 0, false
	}
	t := q.Term
	if len(t.SuffixList) > 0 {
		return 0, false
	}
	switch t.Type {
	case gojq.TermTypeNumber:
		n, err := strconv.ParseFloat(t.Number, 64)
		return n, err == nil
	case gojq.TermTypeQuery:
		return literalNumber(t.Query)
	case gojq.TermTypeUnary:
		n, ok := literalNumber(&gojq.Query{Term: t.Unary.Term})
		return -n, ok
	}
	return 0, false
}
