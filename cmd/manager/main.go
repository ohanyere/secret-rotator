// Command manager runs one namespaced controller under a Kubernetes lease.
package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"time"

	api "github.com/ohanyere/secret-rotator/api/v1alpha1"
	"github.com/ohanyere/secret-rotator/internal/controller"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))
	target := flag.String("namespace", os.Getenv("TARGET_NAMESPACE"), "namespace of SecretRotation objects")
	vault := flag.String("operator-namespace", os.Getenv("POD_NAMESPACE"), "restricted recovery and lease namespace")
	flag.Parse()
	if *target == *vault || len(validation.IsDNS1123Label(*target))+len(validation.IsDNS1123Label(*vault)) != 0 {
		slog.Error("set distinct valid target and operator namespaces", "component", "manager")
		os.Exit(2)
	}
	if run(ctrl.SetupSignalHandler(), *target, *vault) != nil {
		slog.Error("manager startup or runtime failure", "component", "manager")
		os.Exit(1)
	}
}

func managerOptions(scheme *runtime.Scheme, target, vault string) ctrl.Options {
	drain := 20 * time.Second
	leaderOnly := true
	return ctrl.Options{
		Scheme: scheme, Cache: cache.Options{DefaultNamespaces: map[string]cache.Config{target: {}}},
		LeaderElection: true, LeaderElectionNamespace: vault, LeaderElectionID: "secret-rotator." + target,
		LeaderElectionResourceLock: resourcelock.LeasesResourceLock,
		Controller:                 config.Controller{NeedLeaderElection: &leaderOnly},
		GracefulShutdownTimeout:    &drain, Metrics: metricsserver.Options{BindAddress: "0"}, HealthProbeBindAddress: "0",
	}
}

func probe(ctx context.Context, healthy func() bool) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		if ctx.Err() != nil || !healthy() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}
}

func run(ctx context.Context, target, vault string) error {
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		return err
	}
	if err := api.AddToScheme(scheme); err != nil {
		return err
	}
	cfg, err := ctrl.GetConfig()
	if err != nil {
		return err
	}
	// Admission warnings may quote fields from Secret and template writes.
	cfg.WarningHandlerWithContext = rest.NoWarnings{}
	mgr, err := ctrl.NewManager(cfg, managerOptions(scheme, target, vault))
	if err != nil {
		return err
	}
	direct, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		return err
	}
	reconciler := &controller.Reconciler{Client: direct, Vault: vault, Now: time.Now, Events: mgr.GetEventRecorder("secret-rotator"), Metrics: controller.NewMetrics(metrics.Registry)}
	if err = ctrl.NewControllerManagedBy(mgr).For(&api.SecretRotation{}).Complete(reconciler); err != nil {
		return err
	}
	// Every replica watches rotations. Only the Lease holder starts workers.
	rotations, err := mgr.GetCache().GetInformer(ctx, &api.SecretRotation{}, cache.BlockUntilSynced(false))
	if err != nil {
		return err
	}
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(metrics.Registry, promhttp.HandlerOpts{}))
	mux.HandleFunc("/healthz", probe(ctx, func() bool { return !rotations.IsStopped() }))
	mux.HandleFunc("/readyz", probe(ctx, func() bool { return rotations.HasSynced() && !rotations.IsStopped() }))
	srv := &http.Server{Addr: ":8080", Handler: mux, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 15 * time.Second, IdleTimeout: time.Minute}
	return serve(ctx, mgr, srv)
}

func serve(ctx context.Context, mgr manager.Manager, s *http.Server) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stopped := make(chan error, 1)
	go func() { stopped <- s.ListenAndServe(); cancel() }()
	err := mgr.Start(ctx)
	if err != nil {
		// Exit promptly on leadership loss, even with a slow metrics client.
		return errors.Join(err, s.Close())
	}
	drain, stop := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer stop()
	shutdown := s.Shutdown(drain)
	if e := <-stopped; !errors.Is(e, http.ErrServerClosed) {
		return e
	}
	return errors.Join(err, shutdown)
}
