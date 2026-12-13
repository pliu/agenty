package main

import (
	"context"
	"errors"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/api"
	"github.com/pliu/agenty/agenty/orchestrator/internal/controller"
	"github.com/pliu/agenty/agenty/orchestrator/internal/metrics"
	"github.com/pliu/agenty/agenty/orchestrator/internal/runtime/kubernetes"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
	"github.com/pliu/agenty/agenty/orchestrator/internal/storage/sqlite"
	"github.com/pliu/agenty/agenty/orchestrator/internal/worker"
)

func main() {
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
	timeout, err := startupTimeout(os.Getenv("WORKER_STARTUP_TIMEOUT"))
	if err != nil {
		return err
	}
	config, err := kubernetes.ConfigFromEnv()
	if err != nil {
		return err
	}
	database := os.Getenv("SESSION_DB")
	if database == "" {
		database = "/state/sessions.sqlite3"
	}
	store, err := sqlite.Open(database)
	if err != nil {
		return err
	}
	defer store.Close()

	updates := &api.Updates{}
	client := worker.New()
	defer client.Transport.CloseIdleConnections()

	control := controller.NewQueue()
	defer control.Close()
	monitor := metrics.New(control.Depth)
	monitor.Reported = updates.Publish
	control.OnProcessed = monitor.Reconciled
	measured := monitor.Store(store)
	sessions := session.New(measured, func(id string) {
		control.Enqueue(id)
		updates.Publish(id)
	})
	sessions.OnTransition = monitor.Transition
	workers, err := kubernetes.New(config, control.Enqueue)
	if err != nil {
		return err
	}
	reconciler := controller.Reconciler{Sessions: sessions, Runtime: workers, StartupTimeout: timeout, Sender: client}
	app := &api.App{Sessions: sessions, Runtime: workers, Worker: client, Updates: updates}

	var group sync.WaitGroup
	group.Go(func() { workers.Run(ctx) })
	group.Go(func() {
		if workers.WaitForSync(ctx) {
			control.Run(ctx, reconciler)
		}
	})
	defer func() { stop(); group.Wait() }()

	server := &http.Server{
		Addr:              listen,
		Handler:           monitor.Handler(measured, app.Handler()),
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       75 * time.Second,
		BaseContext:       func(_ net.Listener) context.Context { return ctx },
	}
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdown); err != nil {
			log.Printf("HTTP shutdown: %v", err)
		}
	}()
	log.Printf("coordinator listening on %s", listen)
	if err := server.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
