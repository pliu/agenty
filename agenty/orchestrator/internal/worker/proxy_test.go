package worker

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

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
	client.Proxy(rec, req, session.Endpoint{Address: "worker:8080", WorkerID: "current"}, "/events", "")
	if rec.Code != 200 || rec.Header().Get("Set-Cookie") != "" || rec.Header().Get("Access-Control-Allow-Origin") != "" {
		t.Fatal(rec.Code)
	}
}

func TestProxyWaitsForTerminalRejection(t *testing.T) {
	client := New()
	defer client.Transport.CloseIdleConnections()
	if client.Transport.ResponseHeaderTimeout <= 43*time.Second {
		t.Fatal("proxy may time out before worker finishes its history writes")
	}
	client.Transport.ResponseHeaderTimeout = 500 * time.Millisecond
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(20 * time.Millisecond)
		w.WriteHeader(http.StatusConflict)
	}))
	defer server.Close()
	rec := httptest.NewRecorder()
	client.Proxy(rec, httptest.NewRequest("POST", "/messages", nil), session.Endpoint{Address: server.Listener.Addr().String()}, "/messages", "run")
	if rec.Code != http.StatusConflict {
		t.Fatal(rec.Code)
	}
}
