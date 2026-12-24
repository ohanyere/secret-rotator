package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"k8s.io/apimachinery/pkg/runtime"
)

func TestLeaderElection(t *testing.T) {
	scheme := runtime.NewScheme()
	for _, target := range []string{"apps", "other"} {
		opts := managerOptions(scheme, target, "rotation-system")
		if !opts.LeaderElection || opts.LeaderElectionResourceLock != "leases" ||
			opts.LeaderElectionID != "secret-rotator."+target || opts.LeaderElectionNamespace != "rotation-system" ||
			opts.LeaderElectionReleaseOnCancel || opts.Controller.NeedLeaderElection == nil || !*opts.Controller.NeedLeaderElection {
			t.Fatal("manager must restrict reconciliation to the target's Lease holder")
		}
		if _, ok := opts.Cache.DefaultNamespaces[target]; !ok || len(opts.Cache.DefaultNamespaces) != 1 {
			t.Fatal("watch scope differs from Lease scope")
		}
	}
}

func TestStandbyReadiness(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	synced := false
	check := probe(ctx, func() bool { return synced })
	assertStatus := func(want int) {
		t.Helper()
		w := httptest.NewRecorder()
		check(w, httptest.NewRequest(http.MethodGet, "/readyz", nil))
		if w.Code != want {
			t.Fatalf("got %d, want %d", w.Code, want)
		}
	}
	assertStatus(http.StatusServiceUnavailable)
	synced = true
	assertStatus(http.StatusOK)
	cancel()
	assertStatus(http.StatusServiceUnavailable)
}
