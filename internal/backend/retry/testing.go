package retry

import "testing"

// TestFastRetries reduces the initial retry delay to 1 millisecond
func TestFastRetries(_ testing.TB) {
	fastRetries = true
}

// TestNormalRetries undoes TestFastRetries until the test ends.
func TestNormalRetries(t testing.TB) {
	old := fastRetries
	fastRetries = false
	t.Cleanup(func() { fastRetries = old })
}
