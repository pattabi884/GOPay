package kafkax

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"

	"gopay/pkg/apperrors"
)

// fakeReader hands out a fixed list of messages, then blocks until the
// context is cancelled, like a real reader with nothing new to read.
type fakeReader struct {
	mu        sync.Mutex
	msgs      []kafka.Message
	committed []int64
	allDone   chan struct{}
}

func newFakeReader(msgs ...kafka.Message) *fakeReader {
	return &fakeReader{msgs: msgs, allDone: make(chan struct{})}
}

func (r *fakeReader) FetchMessage(ctx context.Context) (kafka.Message, error) {
	r.mu.Lock()
	if len(r.msgs) > 0 {
		m := r.msgs[0]
		r.msgs = r.msgs[1:]
		r.mu.Unlock()
		return m, nil
	}
	r.mu.Unlock()
	<-ctx.Done()
	return kafka.Message{}, ctx.Err()
}

func (r *fakeReader) CommitMessages(_ context.Context, msgs ...kafka.Message) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, m := range msgs {
		r.committed = append(r.committed, m.Offset)
	}
	return nil
}

func (r *fakeReader) Close() error { return nil }

func (r *fakeReader) commits() []int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]int64(nil), r.committed...)
}

type fakeWriter struct {
	mu       sync.Mutex
	written  []kafka.Message
	failures int // fail this many writes first
}

func (w *fakeWriter) WriteMessages(_ context.Context, msgs ...kafka.Message) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.failures > 0 {
		w.failures--
		return errors.New("broker unavailable")
	}
	w.written = append(w.written, msgs...)
	return nil
}

func (w *fakeWriter) messages() []kafka.Message {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]kafka.Message(nil), w.written...)
}

func quietLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// runUntil runs the consumer until cond holds (or fails the test after 2s).
func runUntil(t *testing.T, c *Consumer, cond func() bool) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { c.Run(ctx); close(done) }()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			cancel()
			<-done
			t.Fatal("condition not reached in time")
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	<-done
}

func msg(offset int64, value string) kafka.Message {
	return kafka.Message{Topic: "order.created", Partition: 0, Offset: offset, Value: []byte(value)}
}

func noBackoff(int) time.Duration { return time.Millisecond }

func TestSuccessfulMessagesAreCommittedInOrder(t *testing.T) {
	reader := newFakeReader(msg(1, `{}`), msg(2, `{}`), msg(3, `{}`))
	dlq := &fakeWriter{}
	c := New(Config{Name: "test", Reader: reader, DLQ: dlq, Logger: quietLogger(),
		Handler: func(context.Context, kafka.Message) error { return nil }})

	runUntil(t, c, func() bool { return len(reader.commits()) == 3 })

	if got := reader.commits(); fmt.Sprint(got) != "[1 2 3]" {
		t.Fatalf("commits = %v, want [1 2 3]", got)
	}
	if len(dlq.messages()) != 0 {
		t.Fatal("nothing should be dead-lettered")
	}
}

func TestTransientErrorIsRetriedThenSucceeds(t *testing.T) {
	reader := newFakeReader(msg(7, `{}`))
	calls := 0
	c := New(Config{Name: "test", Reader: reader, DLQ: &fakeWriter{}, Logger: quietLogger(), Backoff: noBackoff,
		Handler: func(context.Context, kafka.Message) error {
			calls++
			if calls < 3 {
				return errors.New("database is restarting")
			}
			return nil
		}})

	runUntil(t, c, func() bool { return len(reader.commits()) == 1 })
	if calls != 3 {
		t.Fatalf("handler called %d times, want 3", calls)
	}
}

// The poison-message case: without a DLQ this message would block the
// partition forever.
func TestPoisonMessageGoesToDLQAndPartitionMovesOn(t *testing.T) {
	reader := newFakeReader(msg(1, `{"poison":true}`), msg(2, `{}`))
	dlq := &fakeWriter{}
	calls := map[int64]int{}
	c := New(Config{Name: "payment.order_created", Reader: reader, DLQ: dlq, Logger: quietLogger(),
		MaxRetries: 3, Backoff: noBackoff,
		Handler: func(_ context.Context, m kafka.Message) error {
			calls[m.Offset]++
			if m.Offset == 1 {
				return errors.New("always fails")
			}
			return nil
		}})

	runUntil(t, c, func() bool { return len(reader.commits()) == 2 })

	if calls[1] != 4 {
		t.Fatalf("poison message tried %d times, want 1 + 3 retries = 4", calls[1])
	}
	letters := dlq.messages()
	if len(letters) != 1 {
		t.Fatalf("dead letters = %d, want 1", len(letters))
	}
	var dl DeadLetter
	if err := json.Unmarshal(letters[0].Value, &dl); err != nil {
		t.Fatal(err)
	}
	if dl.Reason != ReasonMaxRetriesExceeded || dl.Attempts != 4 || dl.OriginalOffset != 1 || dl.Consumer != "payment.order_created" {
		t.Fatalf("unexpected dead letter: %+v", dl)
	}
	if letters[0].Topic != DefaultDLQTopic {
		t.Fatalf("DLQ topic = %q", letters[0].Topic)
	}
}

func TestInvalidInputSkipsRetries(t *testing.T) {
	reader := newFakeReader(msg(1, `not json`))
	dlq := &fakeWriter{}
	calls := 0
	c := New(Config{Name: "test", Reader: reader, DLQ: dlq, Logger: quietLogger(), Backoff: noBackoff,
		Handler: func(_ context.Context, m kafka.Message) error {
			calls++
			var v map[string]any
			return DecodeJSON(m, &v)
		}})

	runUntil(t, c, func() bool { return len(reader.commits()) == 1 })
	if calls != 1 {
		t.Fatalf("handler called %d times, want 1 (bad JSON never gets better)", calls)
	}
	var dl DeadLetter
	_ = json.Unmarshal(dlq.messages()[0].Value, &dl)
	if dl.Reason != ReasonInvalidPayload || dl.RawPayload != "not json" {
		t.Fatalf("unexpected dead letter: %+v", dl)
	}
}

func TestErrInvalidInputIsPermanent(t *testing.T) {
	if !IsPermanent(fmt.Errorf("validate: %w", apperrors.ErrInvalidInput)) {
		t.Fatal("ErrInvalidInput should be permanent")
	}
	if IsPermanent(errors.New("timeout")) {
		t.Fatal("a plain error should be retried")
	}
}

// If the DLQ itself is down we must NOT commit: committing would lose the
// message. The loop keeps trying the DLQ until it works.
func TestOffsetNotCommittedUntilDLQWriteSucceeds(t *testing.T) {
	reader := newFakeReader(msg(1, `{}`))
	dlq := &fakeWriter{failures: 2}
	c := New(Config{Name: "test", Reader: reader, DLQ: dlq, Logger: quietLogger(), MaxRetries: -1,
		Handler: func(context.Context, kafka.Message) error { return errors.New("boom") }})

	// DLQ retries wait 1s each, so allow a bit longer here.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	go c.Run(ctx)
	for len(reader.commits()) == 0 {
		if ctx.Err() != nil {
			t.Fatal("message never committed")
		}
		if len(dlq.messages()) == 0 && len(reader.commits()) > 0 {
			t.Fatal("committed before the dead letter was written")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if len(dlq.messages()) != 1 {
		t.Fatalf("dead letters = %d, want 1", len(dlq.messages()))
	}
}
