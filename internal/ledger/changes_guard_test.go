package ledger

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// txHelpers are the transaction runners themselves: they write nothing of
// their own, and every caller publishes after they return.
var txHelpers = map[string]bool{"InTx": true, "InTenantTx": true}

// writeMarkers are the tokens that make a *Store method count as a write:
// statements, transactions, and the unexported write helpers that take a
// querier (so a method wrapping recordEvent(ctx, s.Pool, ...) still counts).
var writeMarkers = []string{"Exec(", "InTx(", "InTenantTx(", "INSERT", "UPDATE",
	"recordEvent(", "enqueueMessage(", "recordFinding("}

// TestEveryWriteMethodPublishesChange keeps future writes honest: every
// exported *Store method whose body looks like a write must call s.changed,
// and never from inside an InTx/InTenantTx closure (that would publish
// before the commit). Read-only methods never match the markers; if one ever
// does (e.g. SELECT ... FOR UPDATE), add it to an allowlist here with a reason.
func TestEveryWriteMethodPublishesChange(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	var writes []string
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		src, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		w, problems, err := checkWriteHooks(name, src)
		if err != nil {
			t.Fatal(err)
		}
		writes = append(writes, w...)
		for _, p := range problems {
			t.Error(p)
		}
	}
	sort.Strings(writes)
	// Sanity: the scan must actually find the known write methods (40 at the
	// time of writing); a much smaller number means the guard is broken.
	if len(writes) < 40 {
		t.Fatalf("guard found only %d write methods (%v); the scan is broken", len(writes), writes)
	}
	t.Logf("%d write methods checked", len(writes))
}

// The guard itself must flag a write without a hook and a hook inside a tx.
func TestWriteHookGuardFlagsViolations(t *testing.T) {
	src := []byte(`package ledger
func (s *Store) Good(ctx context.Context) error {
	if _, err := s.Pool.Exec(ctx, "UPDATE t SET x = 1"); err != nil {
		return err
	}
	s.changed(ctx, changes.Change{Tenant: "t"})
	return nil
}
func (s *Store) Missing(ctx context.Context) error {
	_, err := s.Pool.Exec(ctx, "UPDATE t SET x = 1")
	return err
}
func (s *Store) Wrapped(ctx context.Context, e Event) error { return recordEvent(ctx, s.Pool, e) }
func (st *Store) EarlyInTx(ctx context.Context) error {
	return st.InTx(ctx, func(tx pgx.Tx) error {
		st.changed(ctx, changes.Change{Tenant: "t"})
		return nil
	})
}
func (s *Store) Read(ctx context.Context) error { return s.Pool.QueryRow(ctx, "SELECT 1").Scan() }
func (s *Store) unexported(ctx context.Context) error { _, err := s.Pool.Exec(ctx, "UPDATE t"); return err }
`)
	writes, problems, err := checkWriteHooks("synthetic.go", src)
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"Good", "Missing", "Wrapped", "EarlyInTx"}; strings.Join(writes, ",") != strings.Join(want, ",") {
		t.Fatalf("writes = %v, want %v", writes, want)
	}
	joined := strings.Join(problems, "\n")
	for _, want := range []string{"Missing writes but never calls s.changed", "Wrapped writes but never calls s.changed",
		"EarlyInTx calls st.changed inside an InTx/InTenantTx closure"} {
		if !strings.Contains(joined, want) {
			t.Errorf("guard did not report %q; got:\n%s", want, joined)
		}
	}
	if len(problems) != 3 {
		t.Errorf("want 3 problems, got %d:\n%s", len(problems), joined)
	}
}

// checkWriteHooks parses one file and returns its exported *Store write
// methods plus a description of every hook rule they break.
func checkWriteHooks(name string, src []byte) (writes, problems []string, err error) {
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, name, src, 0)
	if err != nil {
		return nil, nil, err
	}
	for _, d := range f.Decls {
		fn, ok := d.(*ast.FuncDecl)
		if !ok || fn.Body == nil || !fn.Name.IsExported() || txHelpers[fn.Name.Name] {
			continue
		}
		recv, ok := storeReceiver(fn)
		if !ok {
			continue
		}
		body := string(src[fset.Position(fn.Body.Pos()).Offset:fset.Position(fn.Body.End()).Offset])
		if !containsAny(body, writeMarkers) {
			continue
		}
		writes = append(writes, fn.Name.Name)
		calls, inTx := changedCalls(fn.Body, recv)
		if calls == 0 {
			problems = append(problems, fmt.Sprintf("%s: (*Store).%s writes but never calls %s.changed after commit",
				fset.Position(fn.Pos()), fn.Name.Name, recv))
		}
		if inTx > 0 {
			problems = append(problems, fmt.Sprintf("%s: (*Store).%s calls %s.changed inside an InTx/InTenantTx closure (before commit)",
				fset.Position(fn.Pos()), fn.Name.Name, recv))
		}
	}
	return writes, problems, nil
}

// storeReceiver returns the receiver name when fn is a method on *Store.
func storeReceiver(fn *ast.FuncDecl) (string, bool) {
	if fn.Recv == nil || len(fn.Recv.List) != 1 {
		return "", false
	}
	field := fn.Recv.List[0]
	star, ok := field.Type.(*ast.StarExpr)
	if !ok {
		return "", false
	}
	if id, ok := star.X.(*ast.Ident); !ok || id.Name != "Store" {
		return "", false
	}
	if len(field.Names) != 1 {
		return "", false
	}
	return field.Names[0].Name, true
}

// changedCalls counts recv.changed(...) calls in body, and how many of them
// sit inside a function literal passed to recv.InTx / recv.InTenantTx.
func changedCalls(body *ast.BlockStmt, recv string) (total, inTx int) {
	isRecvCall := func(n ast.Node, method string) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return false
		}
		sel, ok := call.Fun.(*ast.SelectorExpr)
		if !ok || sel.Sel.Name != method {
			return false
		}
		id, ok := sel.X.(*ast.Ident)
		return ok && id.Name == recv
	}
	ast.Inspect(body, func(n ast.Node) bool {
		if isRecvCall(n, "changed") {
			total++
		}
		if isRecvCall(n, "InTx") || isRecvCall(n, "InTenantTx") {
			for _, arg := range n.(*ast.CallExpr).Args {
				lit, ok := arg.(*ast.FuncLit)
				if !ok {
					continue
				}
				ast.Inspect(lit.Body, func(m ast.Node) bool {
					if isRecvCall(m, "changed") {
						inTx++
					}
					return true
				})
			}
		}
		return true
	})
	return total, inTx
}

func containsAny(s string, subs []string) bool {
	for _, x := range subs {
		if strings.Contains(s, x) {
			return true
		}
	}
	return false
}
