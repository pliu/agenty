package worker

import (
	"errors"
	"log"
	"net/http"
	"net/http/httputil"
	"net/url"

	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
)

func (c *Client) Proxy(w http.ResponseWriter, r *http.Request, endpoint session.Endpoint, path, runID string) {
	target := &url.URL{Scheme: "http", Host: endpoint.Address}
	proxy := httputil.ReverseProxy{
		Transport: c.Transport, FlushInterval: -1,
		Rewrite: func(req *httputil.ProxyRequest) {
			req.SetURL(target)
			req.Out.Host = target.Host
			req.Out.URL.Path, req.Out.URL.RawPath = path, ""
			// Reject stale addresses if another worker receives the request.
			req.Out.Header.Set("Agenty-Worker-UID", endpoint.WorkerID)
			req.Out.Header.Del("Agenty-Run-ID")
			if runID != "" {
				req.Out.Header.Set("Agenty-Run-ID", runID)
			}
			req.Out.Header.Del("Authorization")
			req.Out.Header.Del("Cookie")
		},
		ModifyResponse: func(resp *http.Response) error {
			if resp.Header == nil {
				resp.Header = make(http.Header)
			}
			resp.Header.Del("Set-Cookie")
			resp.Header.Del("Access-Control-Allow-Origin")
			resp.Header.Del("Access-Control-Allow-Credentials")
			resp.Header.Set("Cache-Control", "no-store")
			resp.Header.Set("Content-Security-Policy", "default-src 'none'; sandbox")
			resp.Header.Set("X-Content-Type-Options", "nosniff")
			return nil
		},
		ErrorHandler: func(w http.ResponseWriter, _ *http.Request, err error) {
			var sizeError *http.MaxBytesError
			if errors.As(err, &sizeError) {
				http.Error(w, "Worker request too large", http.StatusRequestEntityTooLarge)
				return
			}
			log.Printf("proxy to worker %s: %v", endpoint.WorkerID, err)
			http.Error(w, "Worker is unavailable", http.StatusBadGateway)
		},
	}
	proxy.ServeHTTP(w, r)
}
