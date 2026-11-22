package workloads

import (
	"bufio"
	"errors"
	"strings"
	"testing"
)

func TestStreamErrorEventIsRetryable(t *testing.T) {
	var emitted []byte
	_, err := consumeSSEStream(bufio.NewReader(strings.NewReader("data: {\"error\":{\"code\":400,\"message\":\"Context size has been exceeded\",\"type\":\"invalid_request_error\"}}\n\n")), newStreamSSEState(nil), func(chunk []byte) error {
		emitted = append(emitted, chunk...)
		return nil
	}, nil)
	var backendErr *BackendError
	if !errors.As(err, &backendErr) {
		t.Fatalf("error type = %T, want BackendError: %v", err, err)
	}
	if !backendErr.Retryable || backendErr.Status != 400 || backendErr.Message != "Context size has been exceeded" {
		t.Fatalf("unexpected backend error: %+v", backendErr)
	}
	if len(emitted) != 0 {
		t.Fatalf("backend error event was emitted: %q", emitted)
	}
}

func TestStreamEarlyEOFIsRetryable(t *testing.T) {
	_, err := consumeSSEStream(bufio.NewReader(strings.NewReader("data: {\"choices\":[{\"delta\":{}}]}\n\n")), newStreamSSEState(nil), nil, nil)
	var backendErr *BackendError
	if !errors.As(err, &backendErr) {
		t.Fatalf("error type = %T, want BackendError: %v", err, err)
	}
	if !backendErr.Retryable || !strings.Contains(backendErr.Message, "stream ended before terminal data") {
		t.Fatalf("unexpected backend error: %+v", backendErr)
	}
}
