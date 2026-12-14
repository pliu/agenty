package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/api"
	"github.com/pliu/agenty/agenty/orchestrator/internal/auth"
	"github.com/pliu/agenty/agenty/orchestrator/internal/controller"
	"github.com/pliu/agenty/agenty/orchestrator/internal/coordination"
	"github.com/pliu/agenty/agenty/orchestrator/internal/metrics"
	"github.com/pliu/agenty/agenty/orchestrator/internal/profile"
	profilekube "github.com/pliu/agenty/agenty/orchestrator/internal/profile/kubernetes"
	"github.com/pliu/agenty/agenty/orchestrator/internal/provider"
	"github.com/pliu/agenty/agenty/orchestrator/internal/runtime"
	"github.com/pliu/agenty/agenty/orchestrator/internal/runtime/kubernetes"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
	"github.com/pliu/agenty/agenty/orchestrator/internal/storage/postgres"
	"github.com/pliu/agenty/agenty/orchestrator/internal/turns"
	"github.com/pliu/agenty/agenty/orchestrator/internal/worker"
)

var role = flag.String("role", "all", "coordinator role: api, controller, or all")

func main() {
	flag.Parse()
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func startupTimeout(value string) (time.Duration, error) {
	if value == "" {
		return controller.DefaultStartupTimeout, nil
	}
	d, err := time.ParseDuration(value)
	if err != nil || d <= 0 {
		return 0, errors.New("invalid WORKER_STARTUP_TIMEOUT")
	}
	return d, nil
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	listen := os.Getenv("LISTEN_ADDR")
	if listen == "" {
		listen = ":8080"
	}
	if *role != "api" && *role != "controller" && *role != "all" {
		return errors.New("invalid --role")
	}
	limit := postgres.DefaultPoolSize
	if raw := os.Getenv("DB_MAX_OPEN_CONNS"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 {
			return errors.New("DB_MAX_OPEN_CONNS must be a positive integer")
		}
		limit = n
	}
	store, err := postgres.OpenWithLimit(os.Getenv("DATABASE_URL"), limit)
	if err != nil {
		return err
	}
	defer store.Close()
	client := worker.New()
	defer client.Transport.CloseIdleConnections()
	var queues [session.ShardCount]atomic.Pointer[controller.Queue]
	monitor := metrics.ForRole(*role, func() int {
		depth := 0
		for i := range queues {
			if q := queues[i].Load(); q != nil {
				depth += q.Depth()
			}
		}
		return depth
	})

	var group sync.WaitGroup
	defer func() { stop(); group.Wait() }()
	var apiReady, controllerReady, workOnline atomic.Bool
	workOnline.Store(true) // an idle replica needs no subscription
	controllerSynced := func() bool { return controllerReady.Load() && workOnline.Load() }
	var public http.Handler

	if *role != "controller" {
		source, err := profilekube.New(os.Getenv("POD_NAMESPACE"))
		if err != nil {
			return err
		}
		profiles := profile.NewCatalog(os.Getenv("DEFAULT_PROFILE"))
		group.Go(func() { source.Run(ctx, profiles) })
		login, err := auth.New(ctx, auth.Config{
			PublicURL: os.Getenv("AGENTY_PUBLIC_URL"), Issuer: os.Getenv("OIDC_ISSUER"), ClientID: os.Getenv("OIDC_CLIENT_ID"),
			ClientSecret: os.Getenv("OIDC_CLIENT_SECRET"), LocalDexURL: os.Getenv("LOCAL_DEX_URL"),
			RequestGroups: os.Getenv("OIDC_REQUEST_GROUPS") == "true",
		}, store)
		if err != nil {
			return err
		}
		measured := monitor.Store(store)
		sessions := session.New(measured)
		sessions.OnTransition = monitor.Transition
		updates := &api.Updates{}
		group.Go(func() {
			err := store.ListenUpdates(ctx, func(id string) { updates.Publish(ctx, sessions, id) }, func(ok bool) {
				apiReady.Store(false)
				updates.Reset()
				apiReady.Store(ok)
			})
			if ctx.Err() == nil {
				log.Printf("API listener stopped: %v", err)
				stop()
			}
		})
		directory := runtime.StoredDirectory{Catalog: provider.Catalog(os.Getenv("CLAUDE_ENABLED") != "false", os.Getenv("CODEX_ENABLED") != "false"), Synced: func() bool { return apiReady.Load() && (*role != "all" || controllerSynced()) }}
		app := api.App{Auth: login, Profiles: profiles, Sessions: sessions, Runtime: directory, Worker: client, Updates: updates}
		mux := http.NewServeMux()
		mux.HandleFunc("POST /internal/turns/{id}", turns.Handler(measured, monitor.Record))
		mux.Handle("/", app.Handler())
		public = mux
	}
	if *role != "api" {
		config, err := kubernetes.ConfigFromEnv()
		if err != nil {
			return err
		}
		timeout, err := startupTimeout(os.Getenv("WORKER_STARTUP_TIMEOUT"))
		if err != nil {
			return err
		}
		manager, err := coordination.New(config.Namespace, config.LeaseGroup, os.Getenv("POD_NAME"), os.Getenv("POD_UID"))
		if err != nil {
			return err
		}
		factory, err := kubernetes.NewFactory(config)
		if err != nil {
			return err
		}
		pool := controllerPool{lifetime: ctx, subscriptions: make(chan session.WorkSubscription, 2*session.ShardCount), factory: factory, timeout: timeout, store: store, verify: manager.Verify, client: client, monitor: monitor, current: &queues, slots: make(chan struct{}, controller.Concurrency)}
		group.Go(func() {
			err := store.ListenWork(ctx, pool.subscriptions, workOnline.Store)
			if ctx.Err() == nil {
				log.Printf("controller listener stopped: %v", err)
				stop()
			}
		})
		group.Go(func() { manager.Run(ctx, pool.serve, controllerReady.Store) })
	}
	if *role == "controller" {
		probes := http.NewServeMux()
		probes.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
		probes.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
			if !controllerSynced() {
				w.WriteHeader(http.StatusServiceUnavailable)
			}
		})
		public = probes
	}

	handler := monitor.Handler(public)
	server := &http.Server{
		Addr: listen,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/readyz" {
				check, cancel := context.WithTimeout(r.Context(), 2*time.Second)
				defer cancel()
				if store.Ping(check) != nil {
					http.Error(w, "Waiting for PostgreSQL", http.StatusServiceUnavailable)
					return
				}
			}
			if strings.HasSuffix(r.URL.Path, "/events") {
				stream, cancel := context.WithCancel(r.Context())
				defer cancel()
				defer context.AfterFunc(ctx, cancel)()
				r = r.WithContext(stream)
			}
			handler.ServeHTTP(w, r)
		}),
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       75 * time.Second,
	}
	group.Go(func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdown); err != nil {
			log.Printf("HTTP shutdown: %v", err)
			_ = server.Close()
		}
	})
	log.Printf("coordinator role=%s listening on %s", *role, listen)
	if err := server.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
