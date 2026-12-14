package api

import (
	"go/ast"
	"go/parser"
	"go/token"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"

	"vram-governor/internal/edge"
)

type coreRouteRegistration struct {
	pattern string
	handler string
}

// Handler identity is reviewed independently from the edge's shared route list.
var credentialCoreHandlers = map[string]bool{
	"handleCreateSession":        true,
	"handleDeleteSession":        true,
	"handleJoinNode":             true,
	"handleEnrollNode":           true,
	"handleCreateNodeJoinCode":   true,
	"handleListNodeJoinCodes":    true,
	"handleRevokeNodeJoinCode":   true,
	"handleCloudProviders":       true,
	"handleCloudProviderTest":    true,
	"handleCloudProviderCatalog": true,
	"handleCloudProviderGrant":   true,
}

func registeredCoreRoutes(t *testing.T) []coreRouteRegistration {
	t.Helper()
	fset := token.NewFileSet()
	constants := map[string]string{}
	shared, err := parser.ParseFile(fset, "../securedroutes/routes.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	ast.Inspect(shared, func(n ast.Node) bool {
		spec, ok := n.(*ast.ValueSpec)
		if !ok {
			return true
		}
		for i, value := range spec.Values {
			literal, ok := value.(*ast.BasicLit)
			if !ok || literal.Kind != token.STRING {
				continue
			}
			value, err := strconv.Unquote(literal.Value)
			if err != nil {
				t.Fatal(err)
			}
			constants[spec.Names[i].Name] = value
		}
		return true
	})
	files, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	var registrations []coreRouteRegistration
	for _, entry := range files {
		name := entry.Name()
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, filepath.Clean(name), nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		ast.Inspect(file, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			method, ok := call.Fun.(*ast.SelectorExpr)
			if !ok || (method.Sel.Name != "HandleFunc" && method.Sel.Name != "Handle") {
				return true
			}
			receiver, ok := method.X.(*ast.SelectorExpr)
			if !ok || receiver.Sel.Name != "mux" {
				return true
			}
			if len(call.Args) != 2 {
				t.Fatalf("unexpected mux registration at %s", fset.Position(call.Pos()))
			}
			pattern := ""
			switch expression := call.Args[0].(type) {
			case *ast.BasicLit:
				pattern, err = strconv.Unquote(expression.Value)
				if err != nil {
					t.Fatal(err)
				}
			case *ast.SelectorExpr:
				pkg, ok := expression.X.(*ast.Ident)
				if !ok || pkg.Name != "securedroutes" {
					t.Fatalf("unclassified mux pattern at %s", fset.Position(call.Pos()))
				}
				pattern = constants[expression.Sel.Name]
			default:
				t.Fatalf("dynamic mux pattern needs review at %s", fset.Position(call.Pos()))
			}
			handler := "<inline>"
			if selector, ok := call.Args[1].(*ast.SelectorExpr); ok {
				handler = selector.Sel.Name
			}
			if pattern == "" {
				t.Fatalf("empty mux pattern at %s", fset.Position(call.Pos()))
			}
			registrations = append(registrations, coreRouteRegistration{pattern, handler})
			return true
		})
	}
	if len(registrations) != 162 {
		t.Fatalf("core route scan found %d registrations; update the reviewed route inventory for the changed core mux", len(registrations))
	}
	return registrations
}

func credentialRegistrationProtected(route coreRouteRegistration) bool {
	fields := strings.Fields(route.pattern)
	method, path := "GET", fields[0]
	if len(fields) == 2 {
		method, path = fields[0], fields[1]
	}
	if !credentialCoreHandlers[route.handler] {
		return false
	}
	// The collection GET is intentionally redacted and available on LAN HTTP.
	if route.handler == "handleCloudProviders" && method == http.MethodGet {
		return false
	}
	path = strings.ReplaceAll(path, "{id}", "route-id")
	path = strings.ReplaceAll(path, "{code_hash}", "route-code")
	request := httptest.NewRequest(method, "http://controller.example"+path, nil)
	return edge.IsPlainHTTPProtectedPath(request)
}

func TestEdgeProtectedMuxCoversEveryCoreRoute(t *testing.T) {
	registrations := registeredCoreRoutes(t)
	allowed := loadReviewedPlainCoreRoutes(t)
	unclassified := unreviewedCoreRoutes(registrations, allowed)
	if len(unclassified) > 0 {
		sort.Strings(unclassified)
		t.Fatalf("core routes need explicit protection or plaintext review:\n%s", strings.Join(unclassified, "\n"))
	}

	// Mutation self-check: a newly registered credential-looking route that is
	// absent from both the protected list and reviewed plaintext list must fail.
	mutation := coreRouteRegistration{"POST /api/v1/admin/credential-exchange", "<test-only>"}
	testOnlyMux := http.NewServeMux()
	testOnlyMux.HandleFunc(mutation.pattern, func(http.ResponseWriter, *http.Request) {})
	if credentialRegistrationProtected(mutation) || isReviewedPlainCoreRoute(allowed, mutation) {
		t.Fatal("drift guard negative control was accidentally classified")
	}
	mutated := append(append([]coreRouteRegistration(nil), registrations...), mutation)
	if got := unreviewedCoreRoutes(mutated, allowed); len(got) == 0 {
		t.Fatal("drift guard missed an unclassified credential-looking route")
	}
}

func loadReviewedPlainCoreRoutes(t *testing.T) map[string]struct{} {
	t.Helper()
	data, err := os.ReadFile("testdata/reviewed_plain_core_routes.txt")
	if err != nil {
		t.Fatal(err)
	}
	allowed := make(map[string]struct{})
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(strings.TrimPrefix(line, "\ufeff"))
		if line != "" {
			allowed[line] = struct{}{}
		}
	}
	if len(allowed) < 100 {
		t.Fatalf("reviewed plaintext route inventory unexpectedly small: %d", len(allowed))
	}
	return allowed
}

func unreviewedCoreRoutes(routes []coreRouteRegistration, allowed map[string]struct{}) []string {
	var missing []string
	for _, route := range routes {
		if credentialRegistrationProtected(route) || isReviewedPlainCoreRoute(allowed, route) {
			continue
		}
		missing = append(missing, route.pattern+" => "+route.handler)
	}
	return missing
}

func isReviewedPlainCoreRoute(allowed map[string]struct{}, route coreRouteRegistration) bool {
	_, ok := allowed[route.pattern+" => "+route.handler]
	return ok
}
