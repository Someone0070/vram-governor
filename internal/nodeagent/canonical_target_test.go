package nodeagent

import "testing"

func TestCanonicalTargetIDMatchesControllerNaming(t *testing.T) {
	cases := map[[2]string]string{
		{"cmp170-node", "cmp170-llm-gpu4"}:                     "cmp170-node-cmp170-llm-gpu4",
		{"usb-worker-70b54c", "usb-worker-70b54c-llm-gpu0"}:   "usb-worker-70b54c-llm-gpu0",
		{"usb-worker-70b54c", "llm-gpu0"}:                     "usb-worker-70b54c-llm-gpu0",
		{"node", "node2-llm"}:                                 "node-node2-llm",
	}
	for in, want := range cases {
		if got := canonicalTargetID(in[0], in[1]); got != want {
			t.Fatalf("canonicalTargetID(%q, %q) = %q, want %q", in[0], in[1], got, want)
		}
	}
}
