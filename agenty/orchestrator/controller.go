package main

import (
	"context"
	"net/http"
	"os"
	"sync"
	"sync/atomic"

	"github.com/pliu/agenty/agenty/orchestrator/internal/controller"
	"github.com/pliu/agenty/agenty/orchestrator/internal/coordination"
	"github.com/pliu/agenty/agenty/orchestrator/internal/metrics"
	"github.com/pliu/agenty/agenty/orchestrator/internal/runtime/kubernetes"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
	"github.com/pliu/agenty/agenty/orchestrator/internal/storage/postgres"
	"github.com/pliu/agenty/agenty/orchestrator/internal/worker"
)

func startController(ctx context.Context, group *sync.WaitGroup, store *postgres.Store, transcripts *postgres.Transcripts, client *worker.Client) (roleServer, error) {
	var queues [session.ShardCount]atomic.Pointer[controller.Queue]
	monitor := metrics.NewController(func() int {
		depth := 0
		for i := range queues {
			if q := queues[i].Load(); q != nil {
				depth += q.Depth()
			}
		}
		return depth
	})

	store.OnOperation = monitor.Storage
	transcripts.OnOperation = monitor.Storage
	var controllerReady, workOnline atomic.Bool
	config, err := kubernetes.ConfigFromEnv()
	if err != nil {
		return roleServer{}, err
	}
	timeout, err := startupTimeout(os.Getenv("WORKER_STARTUP_TIMEOUT"))
	if err != nil {
		return roleServer{}, err
	}
	manager, err := coordination.New(config.Namespace, config.LeaseGroup, os.Getenv("POD_NAME"), os.Getenv("POD_UID"))
	if err != nil {
		return roleServer{}, err
	}
	factory, err := kubernetes.NewFactory(config)
	if err != nil {
		return roleServer{}, err
	}
	pool := controllerPool{deleteHistory: transcripts.DeleteHistory, lifetime: ctx, subscriptions: make(chan session.WorkSubscription, 2*session.ShardCount), factory: factory, timeout: timeout, store: store, verify: manager.Verify, client: client, monitor: monitor, current: &queues, slots: make(chan struct{}, controller.Concurrency)}
	listen := func() error { return store.ListenWork(ctx, pool.subscriptions, workOnline.Store) }
	group.Go(func() { manager.Run(ctx, pool.serve, controllerReady.Store) })

	probes := http.NewServeMux()
	probes.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	probes.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !controllerReady.Load() || !workOnline.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	})
	return roleServer{monitor.Handler(withDatabaseProbe(probes, store.Ping)), listen}, nil
}
