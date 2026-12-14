package worker

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
)

type transportFunc func(*http.Request) (*http.Response, error)

func (f transportFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func TestProxyRoutesToResolvedWorker(t *testing.T) {
	client := New()
	defer client.Transport.CloseIdleConnections()
	client.Transport.RegisterProtocol("http", transportFunc(func(req *http.Request) (*http.Response, error) {
		if req.URL.String() != "http://worker:8080/events?after=7" || req.Header.Get("Agenty-Worker-UID") != "current" || req.Header.Get("Last-Event-ID") != "7" {
			t.Fatal(req.URL, req.Header)
		}
		for _, field := range []string{"Cookie", "Authorization", "Agenty-Run-ID"} {
			if req.Header.Get(field) != "" {
				t.Fatal("unexpected header", field)
			}
		}
		return &http.Response{StatusCode: 200, Header: http.Header{"Set-Cookie": {"agenty_login=bad"}, "Access-Control-Allow-Origin": {"*"}}, Body: http.NoBody}, nil
	}))
	req := httptest.NewRequest("GET", "/api/sessions/session/events?after=7", nil)
	for _, field := range []string{"Cookie", "Authorization", "Agenty-Run-ID", "Agenty-Worker-UID"} {
		req.Header.Set(field, "client-value")
	}
	req.Header.Set("Last-Event-ID", "7")
	rec := httptest.NewRecorder()
	client.Proxy(rec, req, "worker:8080", "current", "/events")
	if rec.Code != 200 || rec.Header().Get("Set-Cookie") != "" || rec.Header().Get("Access-Control-Allow-Origin") != "" {
		t.Fatal(rec.Code)
	}
}

func TestDeliveryConflictRequiresRevalidation(t *testing.T) {
	for _, tc := range []struct {
		identity string
		want     error
	}{{"true", session.ErrEndpointChanged}, {"", session.ErrRejected}} {
		c := New()
		c.Transport.RegisterProtocol("http", transportFunc(func(req *http.Request) (*http.Response, error) {
			hdr := http.Header{}
			hdr.Set("Agenty-Identity-Mismatch", tc.identity)
			return &http.Response{StatusCode: 409, Header: hdr, Body: http.NoBody}, nil
		}))
		if _, err := c.Send(t.Context(), "pod:8080", "uid", "run", "task"); !errors.Is(err, tc.want) {
			t.Fatal(err)
		}
	}
}
