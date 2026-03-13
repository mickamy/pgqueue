package pgqueue_test

import "testing"

func mustAs[T any](t *testing.T, v any) T {
	t.Helper()
	val, ok := v.(T)
	if !ok {
		t.Fatalf("type assertion failed: want %T, got %T", val, v)
	}
	return val
}
