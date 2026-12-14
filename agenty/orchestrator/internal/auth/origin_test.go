package auth

import "testing"

func TestBrowserOrigin(t *testing.T) {
	for input, want := range map[string]string{"http://localhost:80": "http://localhost", "https://Agenty.example:443": "https://agenty.example", "http://[::1]:80": "http://[::1]", "https://example.org:8443": "https://example.org:8443"} {
		if got := browserOrigin(input); got != want {
			t.Errorf("%q got %q want %q", input, got, want)
		}
	}
}
