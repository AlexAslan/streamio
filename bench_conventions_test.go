package streamio_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// benchName is Benchmark<Area>_<Case>; BenchmarkE2E_<Case> is the same shape, with E2E as the area.
var benchName = regexp.MustCompile(`^Benchmark[A-Z][A-Za-z0-9]*_[A-Za-z0-9]+$`)

// TestBenchmarkConventions keeps the benchmark suite uniform across every module in the repository, so CI can tell
// the whole-run benchmarks (BenchmarkE2E_*) from the micro ones by name alone.
func TestBenchmarkConventions(t *testing.T) {
	t.Parallel()

	fset := token.NewFileSet()
	err := filepath.WalkDir(".", func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			if name := d.Name(); path != "." && (strings.HasPrefix(name, ".") || name == "build" || name == "node_modules") {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, "_test.go") {
			return nil
		}
		checkBenchFile(t, fset, path)
		return nil
	})
	require.NoError(t, err)
}

func checkBenchFile(t *testing.T, fset *token.FileSet, path string) {
	t.Helper()

	src, err := os.ReadFile(path)
	require.NoError(t, err)
	file, err := parser.ParseFile(fset, path, src, 0)
	require.NoError(t, err)

	var benches []*ast.FuncDecl
	for _, decl := range file.Decls {
		if fn, ok := decl.(*ast.FuncDecl); ok && fn.Recv == nil && strings.HasPrefix(fn.Name.Name, "Benchmark") {
			benches = append(benches, fn)
		}
	}
	if len(benches) == 0 {
		return
	}

	assert.Truef(t, strings.HasSuffix(path, "_bench_test.go") || strings.HasSuffix(path, "_bench_internal_test.go"),
		"%s: benchmarks belong in a *_bench_test.go (or *_bench_internal_test.go) file", path)
	assert.Containsf(t, string(src), ".ReportAllocs()", "%s: benchmarks must call b.ReportAllocs", path)

	for _, fn := range benches {
		assert.Regexpf(t, benchName, fn.Name.Name, "%s: name benchmarks Benchmark<Area>_<Case>", path)
		ast.Inspect(fn, func(n ast.Node) bool {
			if r, ok := n.(*ast.RangeStmt); ok && isBN(r.X) {
				t.Errorf("%s: %s loops over b.N; use b.Loop()", path, fn.Name.Name)
			}
			return true
		})
	}
}

// isBN reports whether e is the selector b.N.
func isBN(e ast.Expr) bool {
	sel, ok := e.(*ast.SelectorExpr)
	return ok && sel.Sel.Name == "N"
}
