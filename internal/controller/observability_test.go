package controller

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	api "github.com/ohanyere/secret-rotator/api/v1alpha1"
	"github.com/ohanyere/secret-rotator/internal/rollout"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	apps "k8s.io/api/apps/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func scrape(t *testing.T, registry *prometheus.Registry) string {
	t.Helper()
	w := httptest.NewRecorder()
	promhttp.HandlerFor(registry, promhttp.HandlerOpts{}).ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if w.Code != http.StatusOK {
		t.Fatal("metrics unavailable")
	}
	return w.Body.String()
}

func TestMetricsAndPhaseEvents(t *testing.T) {
	for _, mode := range []string{"success", "failed"} {
		t.Run(mode, func(t *testing.T) {
			var logs bytes.Buffer
			original := slog.Default()
			defer slog.SetDefault(original)
			slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
			f := newFixture(t)
			f.staged()
			b := f.checkpoint()
			m := f.manager()
			reg := prometheus.NewRegistry()
			m.Metrics = NewMetrics(reg)
			step := func() {
				t.Helper()
				if _, err := m.Reconcile(t.Context(), f.req); err != nil {
					t.Fatal("reconcile failed")
				}
			}
			const blocked = `secretrot_rollouts_blocked{namespace="apps",rotation="demo"} `
			step() // publish
			if !strings.Contains(scrape(t, reg), blocked+"1\n") {
				t.Fatal("publication did not mark rollout blocked")
			}
			step() // stamp
			expected := []string{"Normal Idle", "Normal Rotating", "Normal Verifying"}
			seconds, last := "60", "0"
			success, failed := "1", "0"
			if mode == "success" {
				step() // healthy
				if !strings.Contains(scrape(t, reg), blocked+"0\n") {
					t.Fatal("grace counted as a blocked rollout")
				}
				f.now = f.now.Add(time.Minute)
				last = strconv.FormatFloat(float64(f.now.Unix()), 'g', -1, 64)
				expected = append(expected, "Normal Idle")
			} else {
				d := new(apps.Deployment)
				f.read(d)
				d.Status.AvailableReplicas = 0
				if f.Status().Update(t.Context(), d) != nil {
					t.Fatal("cannot block rollout")
				}
				f.now = f.now.Add(deadline)
				step()
				if f.status().Phase != api.RollingBack || !strings.Contains(scrape(t, reg), blocked+"1\n") {
					t.Fatal("rollback not marked blocked")
				}
				f.read(d)
				d.Status.AvailableReplicas = 1
				if f.Status().Update(t.Context(), d) != nil {
					t.Fatal("cannot restore availability")
				}
				expected = append(expected, "Warning RollingBack", "Warning Failed")
				seconds, success, failed = "900", "0", "1"
			}
			for range 10 {
				step() // include repeated reconciles of terminal status
			}
			samples := scrape(t, reg)
			for _, want := range []string{
				blocked + "0",
				`secretrot_rotations_total{result="success"} ` + success,
				`secretrot_rotations_total{result="failed"} ` + failed,
				"secretrot_rotation_duration_seconds_count 1",
				"secretrot_rotation_duration_seconds_sum " + seconds,
				"secretrot_last_success_timestamp " + last,
			} {
				if !strings.Contains(samples, "\n"+want+"\n") {
					t.Fatal("missing metric sample", want)
				}
			}
			reg = prometheus.NewRegistry()
			m.Metrics = NewMetrics(reg)
			step()
			restarted := scrape(t, reg)
			if !strings.Contains(restarted, "secretrot_last_success_timestamp "+last+"\n") ||
				!strings.Contains(restarted, "secretrot_rotation_duration_seconds_count 0\n") {
				t.Fatal("restart lost status or counted a replay")
			}
			var got []string
			for len(f.events.Events) > 0 {
				event := <-f.events.Events
				got = append(got, strings.Join(strings.Fields(event)[:2], " "))
				logs.WriteString(event)
			}
			if !slices.Equal(got, expected) {
				t.Fatal("missing, duplicate or misclassified event")
			}
			status, err := json.Marshal(f.status())
			if err != nil {
				t.Fatal("cannot inspect status")
			}
			logs.Write(status)
			logs.WriteString(samples + restarted)
			for _, data := range []map[string][]byte{b.Old, b.Next} {
				pass := data["password"]
				digest := sha256.Sum256(pass)
				for _, value := range []string{string(pass), base64.StdEncoding.EncodeToString(pass), hex.EncodeToString(digest[:]), rollout.Hash(data)} {
					if strings.Contains(logs.String(), value) {
						t.Fatal("sensitive observability output")
					}
				}
			}
		})
	}
}

type diagnosticClient struct {
	client.Client
	err error
}

func (c diagnosticClient) Update(context.Context, client.Object, ...client.UpdateOption) error {
	return c.err
}

func TestReconcileErrorRedaction(t *testing.T) {
	f := newFixture(t)
	f.step() // initial Idle
	m := f.manager()
	value := string(f.data()["password"])
	m.Client = diagnosticClient{f.Client, errors.New(value)}
	_, err := m.Reconcile(t.Context(), f.req)
	if err == nil || strings.Contains(err.Error(), value) || len(f.events.Events) != 1 {
		t.Fatal("unsafe diagnostic or event before commit")
	}
}
