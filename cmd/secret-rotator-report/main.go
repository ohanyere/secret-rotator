// Command secret-rotator-report lists drift and remaining old-role sessions.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"sort"
	"syscall"
	"time"

	api "github.com/ohanyere/secret-rotator/api/v1alpha1"
	"github.com/ohanyere/secret-rotator/internal/provider"
	"github.com/ohanyere/secret-rotator/internal/rollout"
	apps "k8s.io/api/apps/v1"
	core "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/config"
)

func main() {
	ns := flag.String("namespace", os.Getenv("TARGET_NAMESPACE"), "namespace to inspect")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	if flag.NArg() != 0 || len(validation.IsDNS1123Label(*ns)) != 0 {
		flag.Usage()
		os.Exit(2)
	}
	if err := run(ctx, *ns); err != nil {
		slog.New(slog.NewJSONHandler(os.Stderr, nil)).Error("report failed", "component", "report", "reason", err.Error())
		os.Exit(1)
	}
}

func run(ctx context.Context, ns string) error {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{core.AddToScheme, apps.AddToScheme, api.AddToScheme} {
		if add(scheme) != nil {
			return errors.New("cannot register Kubernetes types")
		}
	}
	cfg, err := config.GetConfig()
	if err != nil {
		return errors.New("cannot load Kubernetes configuration")
	}
	cfg.WarningHandlerWithContext = rest.NoWarnings{}
	c, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		return errors.New("cannot initialize Kubernetes client")
	}
	return report(ctx, c, ns, os.Stdout)
}

func report(ctx context.Context, c client.Reader, ns string, out io.Writer) error {
	return writeReport(ctx, c, ns, out, func(ctx context.Context, s *core.Secret) (string, int, error) {
		p, err := provider.Resolve(ctx, c, s)
		if err != nil {
			return "", 0, errors.New("cannot verify DatabaseRequest or trusted binding")
		}
		return p.Sessions(ctx, s.Data)
	})
}

// Only return diagnostics suitable for stderr. Client errors may contain credentials.
func writeReport(ctx context.Context, c client.Reader, ns string, out io.Writer, sessions func(context.Context, *core.Secret) (string, int, error)) error {
	list := new(api.SecretRotationList)
	if err := c.List(ctx, list, client.InNamespace(ns)); err != nil {
		return errors.New("cannot list SecretRotations")
	}
	var rows []string
	for _, r := range list.Items {
		s := new(core.Secret)
		key := client.ObjectKey{Namespace: ns, Name: r.Spec.SecretRef.Name}
		if c.Get(ctx, key, s) != nil || s.DeletionTimestamp != nil {
			return fmt.Errorf("%s/%s target Secret unavailable", ns, r.Name)
		}
		hash := rollout.Hash(s.Data)
		for _, t := range r.Spec.RolloutTargets {
			snap, _, err := rollout.Capture(ctx, c, ns, t)
			if err != nil {
				return fmt.Errorf("%s/%s cannot read rollout targets", ns, r.Name)
			}
			if snap.Template.Annotations[rollout.Annotation] != hash {
				rows = append(rows, fmt.Sprintf("%s/%s stale %s/%s", ns, r.Name, t.Kind, t.Name))
			}
		}
		if r.Spec.Type == "postgres" {
			role, count, err := sessions(ctx, s)
			if err != nil {
				return fmt.Errorf("%s/%s cannot inspect PostgreSQL sessions, check binding and database access", ns, r.Name)
			}
			rows = append(rows, fmt.Sprintf("%s/%s old-role %s connections=%d", ns, r.Name, role, count))
		}
		// The opposite role and template hash must refer to the same publication.
		live := new(core.Secret)
		if c.Get(ctx, key, live) != nil || live.UID != s.UID || live.ResourceVersion != s.ResourceVersion {
			return fmt.Errorf("%s/%s cannot confirm target Secret version, retry report", ns, r.Name)
		}
	}
	if ctx.Err() != nil {
		return errors.New("report interrupted")
	}
	sort.Strings(rows)
	for _, row := range rows {
		if _, err := fmt.Fprintln(out, row); err != nil {
			return errors.New("cannot write report")
		}
	}
	return nil
}
