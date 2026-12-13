package worker

import (
	"errors"
	"log"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
)

func (c *Client) Proxy(w http.ResponseWriter, r *http.Request, address, workerID, workerPath string) {
	target := &url.URL{Scheme: "http", Host: address}
	path := workerPath
	if request := r.PathValue("request"); request != "" {
		if strings.ContainsAny(request, "/\\") {
			http.Error(w, "Invalid request ID", http.StatusBadRequest)
			return
		}
		path = "/requests/" + request
	}
	if r.ContentLength > 64*1024 {
		http.Error(w, "Worker request exceeds 64 KiB", http.StatusRequestEntityTooLarge)
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, 64*1024)
	proxy := httputil.ReverseProxy{
		Transport: c.Transport, FlushInterval: -1,
		Rewrite: func(req *httputil.ProxyRequest) {
			req.SetURL(target)
			req.Out.Host = target.Host
			req.Out.URL.Path, req.Out.URL.RawPath = path, ""
			// Reject stale addresses if another worker receives the request.
			req.Out.Header.Set("Agenty-Worker-UID", workerID)
			req.Out.Header.Del("Agenty-Run-ID")
			req.Out.Header.Del("Authorization")
			req.Out.Header.Del("Cookie")
		},
		ErrorHandler: func(w http.ResponseWriter, _ *http.Request, err error) {
			var sizeError *http.MaxBytesError
			if errors.As(err, &sizeError) {
				http.Error(w, "Worker request exceeds 64 KiB", http.StatusRequestEntityTooLarge)
				return
			}
			log.Printf("proxy to worker %s: %v", workerID, err)
			http.Error(w, "Worker is unavailable", http.StatusBadGateway)
		},
	}
	proxy.ServeHTTP(w, r)
}
