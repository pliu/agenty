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
		// Allow the worker to report its 30-second provider RPC timeout.
		ResponseHeaderTimeout: 35 * time.Second,
		IdleConnTimeout:       60 * time.Second,
	}}
}
