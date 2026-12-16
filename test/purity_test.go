package test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// Packages whose behaviour must depend only on their inputs.
var deterministicPackages = []string{
	"raft", "kv", "wal", "codec", "driver", "sim", "workload", "check", "shrink", "bugs", "env",
}

var forbiddenImports = map[string]string{
	"time":        "reads the real clock",
	"math/rand":   "has a global source; use math/rand/v2 with a seed",
	"crypto/rand": "cannot be seeded",
	"sync":        "deterministic code is single-threaded",
	"sync/atomic": "deterministic code is single-threaded",
	"net":         "does real I/O",
	"os":          "does real I/O",
}

// Only these names from math/rand/v2 avoid its global source.
var allowedRand = map[string]bool{"New": true, "NewPCG": true, "PCG": true, "Rand": true}

func TestDeterministicPackagesArePure(t *testing.T) {
	for _, pkg := range deterministicPackages {
		files, err := filepath.Glob(filepath.Join("..", "internal", pkg, "*.go"))
		if err != nil || len(files) == 0 {
			t.Fatalf("no files for package %s (err %v)", pkg, err)
		}
		for _, file := range files {
			if strings.HasSuffix(file, "_test.go") {
				continue
			}
			for _, problem := range impurities(t, file, nil) {
				t.Error(problem)
			}
		}
	}
}

// Proves the scanner can fail.
func TestImpuritiesAreFound(t *testing.T) {
	src := `package p
import ("time"; "math/rand/v2")
func f(c chan int) {
	go f(c)
	_ = time.Now()
	_ = rand.IntN(3)
	_ = rand.New(rand.NewPCG(1, 2))
	select { case <-c: }
}`
	if got := impurities(t, "p.go", src); len(got) != 4 {
		t.Errorf("found %d problems, want 4 (go, time, rand.IntN, select): %q", len(got), got)
	}
}

func impurities(t *testing.T, file string, src any) []string {
	t.Helper()
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, file, src, 0)
	if err != nil {
		t.Fatal(err)
	}
	var problems []string
	report := func(pos token.Pos, what string) {
		problems = append(problems, fset.Position(pos).String()+": "+what)
	}
	for _, imp := range f.Imports {
		path, _ := strconv.Unquote(imp.Path.Value)
		if why, bad := forbiddenImports[path]; bad {
			report(imp.Pos(), "import "+path+": "+why)
		}
	}
	ast.Inspect(f, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.GoStmt:
			report(n.Pos(), "go statement")
		case *ast.SelectStmt:
			report(n.Pos(), "select statement: picks a ready case at random")
		case *ast.SelectorExpr:
			if pkg, ok := n.X.(*ast.Ident); ok && pkg.Name == "rand" && pkg.Obj == nil && !allowedRand[n.Sel.Name] {
				report(n.Pos(), "rand."+n.Sel.Name+" uses the global source")
			}
		}
		return true
	})
	return problems
}
