package api

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestRuntimePackViewOmitsZeroUpdatedAt(t *testing.T) {
	body, err := json.Marshal(runtimePackView{Name: "llm"})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(body), "updated_at") {
		t.Fatalf("zero pack timestamp was serialized: %s", body)
	}
}
