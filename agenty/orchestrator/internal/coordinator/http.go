package coordinator

import (
	"database/sql"
	"embed"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strconv"
	"strings"

	core "k8s.io/api/core/v1"
)

//go:embed ui/*
var ui embed.FS

func (a *App) Handler() http.Handler {
	router := http.NewServeMux()
	router.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	router.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !a.informer.HasSynced() {
			http.Error(w, "Waiting for Kubernetes", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	router.HandleFunc("GET /agenty", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/agenty/", http.StatusPermanentRedirect)
	})
	files, err := fs.Sub(ui, "ui")
	if err != nil {
		panic(err)
	}
	router.Handle("GET /agenty/", http.StripPrefix("/agenty", http.FileServer(http.FS(files))))
	router.HandleFunc("GET /api/sessions", a.list)
	router.HandleFunc("POST /api/sessions", a.create)
	router.HandleFunc("GET /api/sessions/{id}", a.get)
	router.HandleFunc("DELETE /api/sessions/{id}", a.stop)
	for _, route := range []struct{ method, path string }{
		{"GET", "/events"}, {"GET", "/messages"}, {"POST", "/messages"},
		{"GET", "/requests"}, {"POST", "/requests/{request}"}, {"POST", "/interrupt"},
	} {
		router.HandleFunc(route.method+" /api/sessions/{id}"+route.path, a.proxy(route.path))
	}
	return router
}

func jsonResponse(w http.ResponseWriter, status int, result any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(result); err != nil {
		log.Printf("write JSON response: %v", err)
	}
}

func requestError(w http.ResponseWriter, err error) {
	if errors.Is(err, sql.ErrNoRows) {
		http.Error(w, "Session does not exist", http.StatusNotFound)
		return
	}
	log.Printf("session request: %v", err)
	http.Error(w, "Could not load sessions", http.StatusInternalServerError)
}

func (a *App) list(w http.ResponseWriter, r *http.Request) {
	sessions, err := a.store.list(r.Context(), false)
	if err != nil {
		requestError(w, err)
		return
	}
	jsonResponse(w, http.StatusOK, sessions)
}

func (a *App) create(w http.ResponseWriter, r *http.Request) {
	var input struct {
		Provider string `json:"provider"`
		Model    string `json:"model"`
	}
	r.Body = http.MaxBytesReader(w, r.Body, 4096)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if decoder.Decode(&input) != nil || decoder.Decode(new(any)) != io.EOF {
		http.Error(w, "Expected a JSON object with provider and optional model", http.StatusBadRequest)
		return
	}
	if input.Provider != "claude" && input.Provider != "codex" {
		http.Error(w, "Provider must be claude or codex", http.StatusBadRequest)
		return
	}
	key := r.Header.Get("Idempotency-Key")
	model := strings.TrimSpace(input.Model)
	if len(model) > 128 || len(key) > 128 {
		http.Error(w, "Model or idempotency key is too long", http.StatusBadRequest)
		return
	}
	session, err := a.store.create(r.Context(), input.Provider, model, key)
	if errors.Is(err, errIdempotencyConflict) {
		http.Error(w, err.Error(), http.StatusConflict)
		return
	}
	if err != nil {
		requestError(w, err)
		return
	}
	a.signal()
	w.Header().Set("Location", "/api/sessions/"+session.ID)
	jsonResponse(w, http.StatusAccepted, session)
}

func (a *App) get(w http.ResponseWriter, r *http.Request) {
	session, err := a.store.get(r.Context(), r.PathValue("id"))
	if err != nil {
		requestError(w, err)
		return
	}
	jsonResponse(w, http.StatusOK, session)
}

func (a *App) stop(w http.ResponseWriter, r *http.Request) {
	session, err := a.store.stop(r.Context(), r.PathValue("id"))
	if err != nil {
		requestError(w, err)
		return
	}
	a.signal()
	jsonResponse(w, http.StatusAccepted, session)
}

func (a *App) proxy(workerPath string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		session, err := a.store.get(r.Context(), r.PathValue("id"))
		if err != nil {
			requestError(w, err)
			return
		}
		if session.State != ready {
			http.Error(w, "Worker is "+session.State, http.StatusConflict)
			return
		}
		object, found, err := a.informer.GetStore().GetByKey(a.config.Namespace + "/" + podName(session.ID))
		if err != nil {
			requestError(w, err)
			return
		}
		if !found || !matchingPod(object.(*core.Pod), session) {
			http.Error(w, "Worker is unavailable", http.StatusServiceUnavailable)
			return
		}
		pod := object.(*core.Pod)
		if state, _ := podState(pod); state != ready {
			http.Error(w, "Worker is unavailable", http.StatusServiceUnavailable)
			return
		}
		target := &url.URL{Scheme: "http", Host: net.JoinHostPort(pod.Status.PodIP, strconv.Itoa(workerPort))}
		path := workerPath
		if request := r.PathValue("request"); request != "" {
			if strings.ContainsAny(request, "/\\") {
				http.Error(w, "Invalid request ID", http.StatusBadRequest)
				return
			}
			path = "/requests/" + request
		}
		r.Body = http.MaxBytesReader(w, r.Body, 64*1024)
		proxy := httputil.ReverseProxy{
			Transport: a.transport, FlushInterval: -1,
			Rewrite: func(req *httputil.ProxyRequest) {
				req.SetURL(target)
				req.Out.Host = target.Host
				req.Out.URL.Path, req.Out.URL.RawPath = path, ""
				req.Out.Header.Del("Authorization")
				req.Out.Header.Del("Cookie")
			},
			ErrorHandler: func(w http.ResponseWriter, _ *http.Request, err error) {
				log.Printf("proxy to worker %s: %v", session.ID, err)
				http.Error(w, "Worker is unavailable", http.StatusBadGateway)
			},
		}
		proxy.ServeHTTP(w, r)
	}
}
