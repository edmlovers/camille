package storage_test

import (
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
)

const (
	modulePath     = "github.com/edmlovers/camille"
	moduleRoot     = ".."
	forbiddenPgx   = "github.com/jackc/pgx/v5"
	postgresBacked = "storage/postgres"
)

func externalDependencies(t *testing.T, packageDir string) []string {
	t.Helper()
	var external []string
	visited := map[string]bool{}
	pending := []string{packageDir}
	for len(pending) > 0 {
		dir := pending[0]
		pending = pending[1:]
		if visited[dir] {
			continue
		}
		visited[dir] = true
		for _, importPath := range directImports(t, dir) {
			if internal, ok := strings.CutPrefix(importPath, modulePath+"/"); ok {
				pending = append(pending, internal)
			} else if host, _, _ := strings.Cut(importPath, "/"); strings.Contains(host, ".") {
				external = append(external, importPath)
			}
		}
	}
	return external
}

func directImports(t *testing.T, packageDir string) []string {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(moduleRoot, packageDir, "*.go"))
	if err != nil {
		t.Fatal(err)
	}
	var imports []string
	sources := 0
	for _, file := range files {
		if strings.HasSuffix(file, "_test.go") {
			continue
		}
		sources++
		content, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		parsed, err := parser.ParseFile(token.NewFileSet(), file, content, parser.ImportsOnly)
		if err != nil {
			t.Fatal(err)
		}
		for _, spec := range parsed.Imports {
			importPath, err := strconv.Unquote(spec.Path.Value)
			if err != nil {
				t.Fatal(err)
			}
			imports = append(imports, importPath)
		}
	}
	if sources == 0 {
		t.Fatalf("no Go source files in %s", packageDir)
	}
	return imports
}

func TestCorePackagesHaveNoExternalDependencies(t *testing.T) {
	for _, core := range []string{"engine", "sdk", "protocol", "storage", "storage/memory", "storage/storagetest", "durabletest"} {
		if external := externalDependencies(t, core); len(external) > 0 {
			t.Errorf("%s must not depend on %s or any other external module, but reaches %v", core, forbiddenPgx, external)
		}
	}
	if !slices.Contains(externalDependencies(t, postgresBacked), forbiddenPgx) {
		t.Errorf("expected the boundary check to detect %s in %s", forbiddenPgx, postgresBacked)
	}
}
