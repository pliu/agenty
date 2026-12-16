package worker

import (
	"net"
	"net/http"
	"time"
)

// Client speaks the worker HTTP protocol. Address resolution and run state
// transitions belong to the caller.
type Client struct{ Transport *http.Transport }

func New() *Client {
	return &Client{Transport: &http.Transport{
		DialContext: (&net.Dialer{Timeout: 3 * time.Second}).DialContext,
		// Allow 30s for the provider plus admission and terminal history writes (6.5s each).
		ResponseHeaderTimeout: 45 * time.Second,
		IdleConnTimeout:       60 * time.Second,
	}}
}
