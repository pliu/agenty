package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/controller"
	"github.com/pliu/agenty/agenty/orchestrator/internal/storage/postgres"
	"github.com/pliu/agenty/agenty/orchestrator/internal/worker"
)

func main() {
	role := flag.String("role", "", "required coordinator role (api or controller)")
	flag.Parse()
	if err := run(*role); err != nil {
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

func poolSize(name string) (int, error) {
	raw := os.Getenv(name)
	if raw == "" {
		return postgres.DefaultPoolSize, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 1 {
		return 0, errors.New(name + " must be a positive integer")
	}
	return n, nil
}

func run(role string) error {
	if role != "api" && role != "controller" {
		return errors.New("set --role=api or --role=controller")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	listen := os.Getenv("LISTEN_ADDR")
	if listen == "" {
		listen = ":8080"
	}
	limit, err := poolSize("DB_MAX_OPEN_CONNS")
	if err != nil {
		return err
	}
	store, err := postgres.OpenWithLimit(os.Getenv("DATABASE_URL"), limit)
	if err != nil {
		return err
	}
	defer store.Close()
	historyURL := os.Getenv("HISTORY_DATABASE_URL")
	if host := os.Getenv("HISTORY_PGHOST"); historyURL == "" && host != "" {
		u := url.URL{Scheme: "postgres", Host: host, User: url.UserPassword("agenty", os.Getenv("HISTORY_PGPASSWORD")), Path: "/agenty", RawQuery: "sslmode=disable&connect_timeout=5"}
		historyURL = u.String()
	}
	historyLimit, err := poolSize("HISTORY_DB_MAX_OPEN_CONNS")
	if err != nil {
		return err
	}
	openHistory, start := postgres.OpenHistory, startAPI
	if role == "controller" {
		openHistory, start = postgres.OpenHistoryForCleanup, startController
	}
	transcripts, err := openHistory(historyURL, historyLimit)
	if err != nil {
		return err
	}
	defer transcripts.Close()
	client := worker.New()
	defer client.Transport.CloseIdleConnections()
	var group sync.WaitGroup
	defer func() { stop(); group.Wait() }()
	app, err := start(ctx, &group, store, transcripts, client)
	if err != nil {
		return err
	}
	return serve(ctx, stop, &group, role, listen, app)
}

type roleServer struct {
	handler http.Handler
	listen  func() error
}

// The database check runs inside the role's instrumentation.
func withDatabaseProbe(next http.Handler, ping func(context.Context) error) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/", next)
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		check, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if ping(check) != nil {
			http.Error(w, "Waiting for PostgreSQL", http.StatusServiceUnavailable)
			return
		}
		next.ServeHTTP(w, r)
	})
	return mux
}

func serve(ctx context.Context, stop context.CancelFunc, group *sync.WaitGroup, role, listen string, app roleServer) error {
	// A listener failure is fatal. Shut down HTTP before returning the cause.
	listenerResult := make(chan error, 1)
	group.Go(func() {
		err := app.listen()
		if ctx.Err() != nil {
			err = nil
		} else if err == nil {
			err = errors.New("database listener stopped unexpectedly")
		}
		listenerResult <- err
		stop()
	})
	server := &http.Server{
		Addr:              listen,
		Handler:           app.handler,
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
	log.Printf("coordinator role=%s listening on %s", role, listen)
	if err := server.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return <-listenerResult
}
