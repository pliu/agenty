package main

import (
	"context"
	"net/http"
	"os"
	"sync"
	"sync/atomic"

	"github.com/pliu/agenty/agenty/orchestrator/internal/api"
	"github.com/pliu/agenty/agenty/orchestrator/internal/auth"
	"github.com/pliu/agenty/agenty/orchestrator/internal/metrics"
	"github.com/pliu/agenty/agenty/orchestrator/internal/profile"
	profilekube "github.com/pliu/agenty/agenty/orchestrator/internal/profile/kubernetes"
	"github.com/pliu/agenty/agenty/orchestrator/internal/provider"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
	"github.com/pliu/agenty/agenty/orchestrator/internal/storage/postgres"
	"github.com/pliu/agenty/agenty/orchestrator/internal/turns"
	"github.com/pliu/agenty/agenty/orchestrator/internal/worker"
)

func startAPI(ctx context.Context, group *sync.WaitGroup, store *postgres.Store, transcripts *postgres.Transcripts, client *worker.Client) (roleServer, error) {
	monitor := metrics.NewAPI()
	store.OnOperation = monitor.Storage
	transcripts.OnOperation = monitor.Storage
	var apiReady atomic.Bool
	source, err := profilekube.New(os.Getenv("POD_NAMESPACE"))
	if err != nil {
		return roleServer{}, err
	}
	profiles := profile.NewCatalog(os.Getenv("DEFAULT_PROFILE"))
	group.Go(func() { source.Run(ctx, profiles) })
	login, err := auth.New(ctx, auth.Config{
		PublicURL: os.Getenv("AGENTY_PUBLIC_URL"), Issuer: os.Getenv("OIDC_ISSUER"), ClientID: os.Getenv("OIDC_CLIENT_ID"),
		ClientSecret: os.Getenv("OIDC_CLIENT_SECRET"), LocalDexURL: os.Getenv("LOCAL_DEX_URL"),
		RequestGroups: os.Getenv("OIDC_REQUEST_GROUPS") == "true",
	}, store)
	if err != nil {
		return roleServer{}, err
	}
	monitor.RegisterPopulation(store)
	sessions := session.New(store)
	sessions.OnCreated = monitor.Created

	updates := &api.Updates{}
	listen := func() error {
		return store.ListenUpdates(ctx, func(id string) { updates.Publish(ctx, sessions, id) }, func(ok bool) {
			apiReady.Store(false)
			updates.Reset()
			apiReady.Store(ok)
		})
	}
	providers := provider.DisabledFromEnv().Catalog()
	app := api.App{History: transcripts, Auth: login, Profiles: profiles, Sessions: sessions, Providers: providers, Ready: apiReady.Load, Shutdown: ctx, Worker: client, Updates: updates}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /internal/history/{id}", app.WriteHistory)
	mux.HandleFunc("POST /internal/turns/{id}", turns.Handler(store, monitor.Record))
	mux.Handle("/", app.Handler())
	return roleServer{monitor.Handler(withDatabaseProbe(mux, store.Ping)), listen}, nil
}
