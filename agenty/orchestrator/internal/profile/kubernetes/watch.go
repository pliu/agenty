// Package kubernetes loads the namespace's AgentProfiles for one API replica.
package kubernetes

import (
	"context"
	"errors"
	"log"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/api/v1alpha1"
	"github.com/pliu/agenty/agenty/orchestrator/internal/profile"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/gentype"
	"k8s.io/client-go/rest"
)

type Source struct {
	client interface {
		List(context.Context, metav1.ListOptions) (*v1alpha1.AgentProfileList, error)
		Watch(context.Context, metav1.ListOptions) (watch.Interface, error)
	}
}

func New(namespace string) (*Source, error) {
	if namespace == "" {
		return nil, errors.New("set POD_NAMESPACE to watch AgentProfiles")
	}
	config, err := rest.InClusterConfig()
	if err != nil {
		return nil, err
	}
	scheme := runtime.NewScheme()
	v1alpha1.AddToScheme(scheme)
	config.GroupVersion = &v1alpha1.GroupVersion
	config.APIPath = "/apis"
	config.NegotiatedSerializer = serializer.NewCodecFactory(scheme).WithoutConversion()
	client, err := rest.RESTClientFor(config)
	if err != nil {
		return nil, err
	}
	return &Source{gentype.NewClientWithList("agentprofiles", client, runtime.NewParameterCodec(scheme), namespace,
		func() *v1alpha1.AgentProfile { return &v1alpha1.AgentProfile{} },
		func() *v1alpha1.AgentProfileList { return &v1alpha1.AgentProfileList{} },
	)}, nil
}

func (s *Source) Run(ctx context.Context, catalog *profile.Catalog) {
	defer catalog.Replace(nil)
	for ctx.Err() == nil {
		if err := s.sync(ctx, catalog); err != nil && ctx.Err() == nil {
			catalog.Replace(nil)
			log.Printf("watch AgentProfiles: %v", err)
			select {
			case <-ctx.Done():
			case <-time.After(2 * time.Second):
			}
		}
	}
}

// Relist after each watch so a disconnect or expired resource version cannot
// leave deleted profiles behind. Bound both calls in case a connection stalls.
func (s *Source) sync(ctx context.Context, catalog *profile.Catalog) error {
	listCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	items, err := s.client.List(listCtx, metav1.ListOptions{})
	cancel()
	if err != nil {
		return err
	}
	profiles := make(profile.Set)
	for i := range items.Items {
		update(profiles, &items.Items[i], false)
	}
	// Publish the list before opening the watch. A blocked handshake must
	// never extend grants that the list has already withdrawn.
	catalog.Replace(profiles)
	timeout := int64(120)
	watchCtx, stop := context.WithTimeout(ctx, time.Duration(timeout)*time.Second+10*time.Second)
	defer stop()
	stream, err := s.client.Watch(watchCtx, metav1.ListOptions{ResourceVersion: items.GetResourceVersion(), TimeoutSeconds: &timeout})
	if err != nil {
		return err
	}
	defer stream.Stop()
	for {
		select {
		case <-watchCtx.Done():
			return watchCtx.Err()
		case event, ok := <-stream.ResultChan():
			if !ok {
				return nil
			}
			if event.Type == watch.Bookmark {
				continue
			}
			obj, ok := event.Object.(*v1alpha1.AgentProfile)
			if !ok || event.Type == watch.Error {
				return errors.New("AgentProfile watch failed, relisting")
			}
			update(profiles, obj, event.Type == watch.Deleted)
			catalog.Replace(profiles)
		}
	}
}

func update(profiles profile.Set, obj *v1alpha1.AgentProfile, deleted bool) {
	delete(profiles, obj.Name)
	if deleted || obj.DeletionTimestamp != nil {
		return
	}
	spec := obj.Spec
	policy, ok := profile.NewPolicy(profile.Description{ID: obj.Name, Name: spec.DisplayName, Identity: spec.Identity, Mode: spec.Mode, Policy: spec.Policy}, spec.AllowedGroups)
	if !ok {
		log.Printf("ignoring invalid AgentProfile %q", obj.Name)
		return
	}
	profiles[obj.Name] = policy
}
