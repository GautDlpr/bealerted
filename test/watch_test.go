package test

import (
	"context"
	"fmt"
	"log/slog"
	"net/url"
	"strings"
	"testing"
	"time"

	amlabels "github.com/prometheus/alertmanager/pkg/labels"

	"github.com/bealerted/bealerted/internal/watch"
)

func TestWatchMatches(t *testing.T) {
	a := watch.Alert{Labels: map[string]string{"service": "api", "level": "high"}}
	for text, want := range map[string]bool{
		`service="api", level=~"high|critical"`: true,
		`service="api", level!="high"`:          false,
		`missing=""`:                            true,
		`missing!~".*"`:                         false,
	} {
		ms, err := amlabels.ParseMatchers(text)
		if err != nil {
			t.Fatal(err)
		}
		if got := a.Matches(ms); got != want {
			t.Errorf("%s matched = %v, want %v", text, got, want)
		}
	}
}

func BenchmarkWatchMatches(b *testing.B) {
	a := watch.Alert{Labels: map[string]string{
		"alertname": "HighLatency", "service": "api", "level": "high", "env": "production", "team": "web",
		"cluster": "eu", "region": "west", "namespace": "default", "instance": "node-1", "job": "http",
	}}
	ms, err := amlabels.ParseMatchers(`service="api", level="high"`)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if !a.Matches(ms) {
			b.Fatal("no match")
		}
	}
}

func BenchmarkWatchRefresh(b *testing.B) {
	alerts, silences := make([]string, 2000), make([]string, 500)
	for i := range alerts {
		alerts[i] = fakeAlert(fmt.Sprintf(`{"alertname":"High","host":"db-%d","team":"infra","level":"high"}`, i), "2026-01-01T10:00:00Z", free)
	}
	for i := range silences {
		silences[i] = fmt.Sprintf(`{"id":"s%d","matchers":[{"name":"host","value":"db-%d"}],"comment":"maintenance","createdBy":"ops","endsAt":"2030-01-01T00:00:00Z"}`, i, i)
	}
	for _, name := range []string{"busy", "quiet"} {
		b.Run(name, func(b *testing.B) {
			busy := newFakeServer(b, "["+fakeGroup("ops", alerts...)+"]")
			text := "[" + strings.Join(silences, ",") + "]"
			busy.silences.Store(&text)
			quiet := newFakeServer(b, "[]")
			config := watch.Config{Refresh: time.Hour}
			for id, f := range map[string]*fakeServer{"quiet": quiet, "busy": busy} {
				u, err := url.Parse(f.URL + "/prefix")
				if err != nil {
					b.Fatal(err)
				}
				s := watch.Server{Name: id, Addresses: []*url.URL{u}}
				s.Connection.Timeout = 5 * time.Second
				config.Servers = append(config.Servers, s)
			}
			ctx, cancel := context.WithCancel(b.Context())
			var state watch.State
			w := watch.New(slog.New(slog.DiscardHandler), func(s watch.State) { state = s })
			defer w.Wait()
			defer cancel()
			if err := w.Update(ctx, config, func() {}); err != nil {
				b.Fatal(err)
			}
			w.Refresh(ctx)
			source := w.Source(name)
			for b.Loop() {
				source.Refresh(ctx)
			}
			cancel()
			w.Wait()
			if len(state.Alerts) != len(alerts) || len(state.Silences) != len(silences) || len(watch.Problems(state.Servers)) > 0 {
				b.Fatal("unexpected state", len(state.Alerts), len(state.Silences), state.Servers)
			}
		})
	}
}
