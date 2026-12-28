// SPDX-License-Identifier: MIT
// Copyright (c) 2025-2026 eshu-hq

package workflowv1

import (
	"os/exec"
	"strings"
	"testing"
)

const sdkContractModule = "github.com/eshu-hq/eshu-sdk/workflowv1"

// allowedImports is the closed set of direct imports the compatibility package
// may use: stdlib plus the canonical stdlib-only eshu-sdk/workflowv1 contract
// module. No Eshu core internals, no other eshu-hq modules, and no third-party
// packages may enter either directly or transitively.
var allowedImports = map[string]bool{
	sdkContractModule: true,
	"embed":           true, "encoding": true, "encoding/json": true,
	"errors": true, "fmt": true, "sort": true,
	"strconv": true, "strings": true, "time": true,
}

func isStdlibImport(path string) bool {
	first, _, _ := strings.Cut(path, "/")
	return !strings.Contains(first, ".")
}

func TestImportBoundaryStaysStdlibOnly(t *testing.T) {
	out, err := exec.Command("go", "list", "-f", `{{range .Imports}}{{println .}}{{end}}`, ".").Output()
	if err != nil {
		t.Fatalf("go list: %v", err)
	}
	for _, imp := range strings.Fields(string(out)) {
		if !allowedImports[imp] {
			t.Fatalf("forbidden import %q: workflowv1 may only import stdlib and %s", imp, sdkContractModule)
		}
	}

	depsOut, err := exec.Command("go", "list", "-deps", "-f", `{{.ImportPath}}`, ".").Output()
	if err != nil {
		t.Fatalf("go list -deps: %v", err)
	}
	for _, dep := range strings.Fields(string(depsOut)) {
		if isStdlibImport(dep) || dep == sdkContractModule || dep == "github.com/eshu-hq/eshu-workflow/workflowv1" {
			continue
		}
		t.Fatalf("forbidden transitive dependency %q: closure must stay stdlib + %s only", dep, sdkContractModule)
	}
}
