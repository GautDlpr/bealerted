// Package remotewrite sends series to servers that support the remote write
// protocol of Prometheus, version 1.
package remotewrite

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"sync"
	"time"

	"github.com/klauspost/compress/snappy"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/bealerted/bealerted/internal/delivery"
	"github.com/bealerted/bealerted/internal/document"
	"github.com/bealerted/bealerted/internal/httpclient"
)

const (
	maxBatch = 5000
	// maxQueue limits the memory used while a server is down.
	maxQueue    = 200_000
	maxResponse = 1 << 20
)

// Stale is the value that marks the end of a series.
var Stale = math.Float64frombits(0x7ff0000000000002)

// Config describes a server.
type Config struct {
	// Name identifies the server in the logs.
	Name string
	// The URL has the full path of the API.
	httpclient.Config
}

// Series is a series and its new samples, in the order of time. Its name is the
// label __name__.
type Series struct {
	Labels  map[string]string
	Samples []Sample
}

// Sample is a value at a given time.
type Sample struct {
	Time  time.Time
	Value float64
}

// Writer sends the series to every server.
type Writer struct {
	labels  map[string]string
	senders []*sender
}

// New returns a writer that is not started. The external labels are added to the
// series that do not have them.
func New(configs []Config, externalLabels map[string]string, log *slog.Logger) (*Writer, error) {
	w := &Writer{labels: externalLabels}
	for _, config := range configs {
		client, err := httpclient.New(config.Config)
		if err != nil {
			return nil, fmt.Errorf("remote write %q: %w", config.Name, err)
		}
		s := &sender{name: config.Name, client: client, log: log.With("remote_write", config.Name)}
		s.loop = delivery.New("samples", s.log, s.send)
		w.senders = append(w.senders, s)
	}
	return w, nil
}

// Write plans the sending of series and returns at once.
func (w *Writer) Write(series ...Series) {
	if len(series) == 0 {
		return
	}
	encoded := w.encode(series)
	for _, s := range w.senders {
		s.add(encoded)
	}
}

func (w *Writer) encode(series []Series) [][]byte {
	encoded := make([][]byte, len(series))
	var labels []label
	for i, s := range series {
		labels = labels[:0]
		for name, value := range w.labels {
			if _, overridden := s.Labels[name]; !overridden && value != "" {
				labels = append(labels, label{name, value})
			}
		}
		for name, value := range s.Labels {
			if value != "" {
				labels = append(labels, label{name, value})
			}
		}
		slices.SortFunc(labels, func(a, b label) int { return cmp.Compare(a.name, b.name) })
		encoded[i] = encode(labels, s.Samples)
	}
	return encoded
}

// Push sends series to every server and waits for their answers. It does not use the
// queues. The error tells whether another try may succeed, see IsTemporary.
func (w *Writer) Push(ctx context.Context, series []Series) error {
	encoded := w.encode(series)
	errs := make([]error, len(w.senders))
	var wg sync.WaitGroup
	for i, s := range w.senders {
		wg.Go(func() {
			response, err := s.post(ctx, encoded)
			if err == nil && response.StatusCode/100 != 2 {
				err = response.Error()
				if !delivery.Temporary(response.StatusCode) {
					err = refusedError{err}
				}
			}
			if err != nil {
				errs[i] = fmt.Errorf("remote write %q: %w", s.name, err)
			}
		})
	}
	wg.Wait()
	return errors.Join(errs...)
}

type refusedError struct{ error }

// IsTemporary tells whether no server refused the series of Push: the others were only not
// available. A server accepts the same samples twice.
func IsTemporary(err error) bool {
	var refused refusedError
	return !errors.As(err, &refused)
}

// Run sends the series until the context is done. Those that remain wait for Flush
// or Adopt.
func (w *Writer) Run(ctx context.Context) {
	var wg sync.WaitGroup
	for _, s := range w.senders {
		wg.Go(func() { s.loop.Run(ctx) })
	}
	wg.Wait()
}

// Flush tries once to send what remains, after the end of Run.
func (w *Writer) Flush() {
	var wg sync.WaitGroup
	for _, s := range w.senders {
		wg.Go(s.loop.Flush)
	}
	wg.Wait()
}

// Adopt takes what the servers with the same names did not receive from a previous
// one, which must be stopped. It must be called before Run.
func (w *Writer) Adopt(old *Writer) {
	for _, s := range w.senders {
		for _, previous := range old.senders {
			if s.name == previous.name {
				s.adopt(previous)
			}
		}
	}
}

// Status returns the state of the deliveries to each server.
func (w *Writer) Status() []delivery.Status {
	list := make([]delivery.Status, len(w.senders))
	for i, s := range w.senders {
		list[i] = s.status()
	}
	return list
}

type sender struct {
	name   string
	client *httpclient.Client
	log    *slog.Logger
	loop   *delivery.Loop

	mu    sync.Mutex
	queue [][]byte
	// batch is being sent. Only the loop changes it.
	batch [][]byte
}

func (s *sender) add(series [][]byte) {
	s.mu.Lock()
	dropped := len(s.queue) + len(series) - maxQueue
	if dropped > 0 {
		// Release the oldest series without copying the entire queue on every write.
		if len(series) >= maxQueue {
			s.queue = s.queue[:0]
			series = series[len(series)-maxQueue:]
		} else {
			clear(s.queue[:dropped])
			s.queue = s.queue[dropped:]
		}
	}
	s.queue = append(s.queue, series...)
	s.mu.Unlock()
	if dropped > 0 {
		s.log.Error("too many samples wait, the oldest are lost", "count", dropped)
		s.loop.Counters.Dropped.Add(uint64(dropped))
	}
	s.loop.Wake()
}

func (s *sender) adopt(old *sender) {
	s.loop.Counters.Adopt(&old.loop.Counters)
	old.mu.Lock()
	queue := slices.Concat(old.batch, old.queue)
	old.batch, old.queue = nil, nil
	old.mu.Unlock()
	s.add(queue)
}

func (s *sender) status() delivery.Status {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.loop.Counters.Status(s.name, len(s.batch)+len(s.queue))
}

func (s *sender) send(ctx context.Context) (bool, error) {
	if len(s.batch) == 0 {
		s.mu.Lock()
		count := min(len(s.queue), maxBatch)
		s.batch = s.queue[:count:count]
		s.queue = s.queue[count:]
		s.mu.Unlock()
	}
	if len(s.batch) == 0 {
		return false, nil
	}
	response, err := s.post(ctx, s.batch)
	if err != nil {
		return false, err
	}
	if response.StatusCode/100 != 2 {
		if delivery.Temporary(response.StatusCode) {
			return false, response.Error()
		}
		// The same request would fail again.
		s.log.Error("samples refused", "count", len(s.batch), "error", response.Error())
		s.loop.Counters.Refused.Add(uint64(len(s.batch)))
	} else {
		s.loop.Counters.Sent.Add(uint64(len(s.batch)))
	}
	s.mu.Lock()
	// The queue may still point into the same backing array as the completed batch.
	clear(s.batch)
	s.batch = nil
	if len(s.queue) == 0 {
		s.queue = nil
	}
	s.mu.Unlock()
	return true, nil
}

// post sends a request and returns the answer, which may be a refusal.
func (s *sender) post(ctx context.Context, batch [][]byte) (*httpclient.Response, error) {
	var body []byte
	for _, series := range batch {
		body = protowire.AppendTag(body, 1, protowire.BytesType)
		body = protowire.AppendBytes(body, series)
	}
	return s.client.Post(ctx, httpclient.Request{
		ContentType: "application/x-protobuf",
		Body:        snappy.Encode(nil, body),
		Headers: []document.Header{
			{Name: "Content-Encoding", Value: "snappy"},
			{Name: "X-Prometheus-Remote-Write-Version", Value: "0.1.0"},
		},
		MaxResponse: maxResponse,
	})
}

type label struct{ name, value string }

func (l label) size() int {
	return protowire.SizeTag(1) + protowire.SizeBytes(len(l.name)) + protowire.SizeTag(2) + protowire.SizeBytes(len(l.value))
}

func sampleSize(timestamp uint64) int {
	return protowire.SizeTag(1) + protowire.SizeFixed64() + protowire.SizeTag(2) + protowire.SizeVarint(timestamp)
}

// encode writes the nested messages directly into one TimeSeries buffer.
func encode(labels []label, samples []Sample) []byte {
	size := 0
	for _, l := range labels {
		size += protowire.SizeTag(1) + protowire.SizeBytes(l.size())
	}
	for _, sample := range samples {
		timestamp := uint64(sample.Time.UnixMilli()) //nolint:gosec // Encoding of an int64.
		size += protowire.SizeTag(2) + protowire.SizeBytes(sampleSize(timestamp))
	}
	series := make([]byte, 0, size)
	for _, l := range labels {
		series = protowire.AppendTag(series, 1, protowire.BytesType)
		series = protowire.AppendVarint(series, uint64(l.size()))
		series = protowire.AppendTag(series, 1, protowire.BytesType)
		series = protowire.AppendString(series, l.name)
		series = protowire.AppendTag(series, 2, protowire.BytesType)
		series = protowire.AppendString(series, l.value)
	}
	for _, sample := range samples {
		timestamp := uint64(sample.Time.UnixMilli()) //nolint:gosec // Encoding of an int64.
		series = protowire.AppendTag(series, 2, protowire.BytesType)
		series = protowire.AppendVarint(series, uint64(sampleSize(timestamp)))
		series = protowire.AppendTag(series, 1, protowire.Fixed64Type)
		series = protowire.AppendFixed64(series, math.Float64bits(sample.Value))
		series = protowire.AppendTag(series, 2, protowire.VarintType)
		series = protowire.AppendVarint(series, timestamp)
	}
	return series
}
