package httpapi

import (
	"os"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/util/yaml"
)

// Swaggo reads annotations independently of Gin's route registration.
func TestRESTContract(t *testing.T) {
	raw, err := os.ReadFile("../../../api/openapi/v1.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		OpenAPI string `json:"openapi"`
		Paths   map[string]map[string]struct {
			ID        string `json:"operationId"`
			Responses map[string]struct {
				Content map[string]any `json:"content"`
			} `json:"responses"`
			Security []map[string][]string `json:"security"`
		} `json:"paths"`
	}
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(doc.OpenAPI, "3.1.") {
		t.Fatalf("unexpected OpenAPI version %s", doc.OpenAPI)
	}
	expected := map[string]string{
		"/api/v1/machines/{id}/exec":     "ExecCommand",
		"/api/v1/machines/{id}/logs":     "GetLogs",
		"/api/v1/operations/{id}/cancel": "CancelOperation",
		"/api/v1/machines":               "ListMachines",
		"/api/v1/machines/{id}":          "GetMachine",
		"/api/v1/audits":                 "ListAudits",
		"/api/v1/audits/{id}":            "GetAudit",
	}
	for _, r := range New(Config{}).Routes() {
		path := strings.ReplaceAll(r.Path, ":id", "{id}")
		op := doc.Paths[path][strings.ToLower(r.Method)]
		if op.ID == "" || op.ID != expected[path] || len(op.Security) != 1 {
			t.Fatalf("unexpected contract for %s %s: %+v", r.Method, path, op)
		}
		if _, ok := op.Security[0]["BearerAuth"]; !ok {
			t.Errorf("missing bearer security on %s", path)
		}
		success, media := "200", "application/json"
		switch op.ID {
		case "ExecCommand", "GetLogs":
			media = "text/event-stream"
		case "CancelOperation":
			success = "202"
		}
		if op.Responses[success].Content[media] == nil {
			t.Errorf("missing %s %s for %s", success, media, path)
		}
		for code, response := range op.Responses {
			if code != success && response.Content["application/json"] == nil {
				t.Errorf("missing JSON error %s for %s", code, path)
			}
		}
		delete(expected, path)
	}
	if len(expected) > 0 {
		t.Fatalf("missing routes %v", expected)
	}
}
