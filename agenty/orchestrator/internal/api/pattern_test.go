package api

import (
	"net/http/httptest"
	"testing"
)

func TestAuthenticatedRequestPattern(t *testing.T) {
	app := &App{Providers: testProviders}
	h := signedIn(t, app, testIssuer(t), "test1")
	for _, path := range []string{"/api/me", "/api/providers"} {
		r := httptest.NewRequest("GET", path, nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, r)
		if rec.Code != 200 || r.Pattern != "GET "+path {
			t.Errorf("GET %s status=%d pattern=%q", path, rec.Code, r.Pattern)
		}
	}
}
