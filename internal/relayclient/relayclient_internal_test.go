// SPDX-License-Identifier: Apache-2.0
// Copyright Tony Burns

package relayclient

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"

	"go.tbhb.dev/awrel/internal/protocol"
	"go.tbhb.dev/awrel/internal/transport"
)

const (
	providerGitHub          = "github"
	pushEvent               = "push"
	echoEvent               = "echo"
	filterPendingReason     = "filter request pending"
	eventKey                = "event"
	relayIncompatibleReason = "relay incompatible"
	replayPendingReason     = "replay pending"
)

func subA() protocol.Subscription {
	return protocol.Subscription{Provider: providerGitHub, Event: pushEvent, Repository: "o/a"}
}

func subB() protocol.Subscription {
	return protocol.Subscription{Provider: providerGitHub, Event: pushEvent, Repository: "o/b"}
}

// quiet returns Options with short intervals and zero jitter. It discards
// events.
func quiet() Options {
	return Options{
		Dial:           nil,
		OnEvent:        func(context.Context, protocol.Event) {},
		Logger:         slog.New(slog.DiscardHandler),
		Store:          nil,
		OnRestored:     nil,
		OnConnection:   nil,
		Now:            nil,
		Initial:        nil,
		Rand:           func() float64 { return 0 },
		MinBackoff:     tick,
		MaxBackoff:     tick,
		PingInterval:   time.Hour,
		PongTimeout:    time.Hour,
		RequestTimeout: waitLimit,
	}
}

//nolint:paralleltest // fail broken round trips before parallel request tests can block
func TestInitialList(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), waitLimit)
	defer cancel()

	relay := newFakeRelay(t)
	client, _ := relay.start(t, quiet())
	awaitReady(t, client)

	_, err := client.List(ctx)
	if err != nil {
		t.Fatal(err)
	}
}

func TestNewDefaults(t *testing.T) {
	t.Parallel()

	var zero Options

	client := New(zero)

	tests := []struct {
		name string
		got  time.Duration
		want time.Duration
	}{
		{"min backoff", client.opts.MinBackoff, time.Second},
		{"max backoff", client.opts.MaxBackoff, time.Minute},
		{"ping interval", client.opts.PingInterval, 30 * time.Second},
		{"pong timeout", client.opts.PongTimeout, 10 * time.Second},
		{"request timeout", client.opts.RequestTimeout, 10 * time.Second},
	}
	for _, test := range tests {
		if test.got != test.want {
			t.Errorf("%s = %v, want %v", test.name, test.got, test.want)
		}
	}

	if r := client.opts.Rand(); r < 0 || r >= 1 {
		t.Errorf("default Rand() = %v, want [0, 1)", r)
	}
}

func TestNewKeepsSetOptions(t *testing.T) {
	t.Parallel()

	opts := quiet()
	opts.MinBackoff = 3 * time.Second
	client := New(opts)

	if client.opts.MinBackoff != 3*time.Second {
		t.Errorf("MinBackoff = %v", client.opts.MinBackoff)
	}

	if client.opts.Rand() != 0 {
		t.Error("a set Rand was replaced")
	}
}

func TestBackoffDelay(t *testing.T) {
	t.Parallel()

	const (
		lowest  = time.Second
		highest = 60 * time.Second
	)

	tests := []struct {
		attempt int
		wantMax time.Duration // the delay before jitter
	}{
		{0, 1 * time.Second},
		{1, 2 * time.Second},
		{2, 4 * time.Second},
		{3, 8 * time.Second},
		{4, 16 * time.Second},
		{5, 32 * time.Second},
		{6, 60 * time.Second},
		{7, 60 * time.Second},
		{1000, 60 * time.Second},
	}
	for _, test := range tests {
		for _, jitter := range []struct {
			r    float64
			frac float64
		}{{0, 0.5}, {0.5, 0.75}, {1, 1}} {
			got := backoffDelay(lowest, highest, test.attempt, jitter.r)
			want := time.Duration(float64(test.wantMax) * jitter.frac)

			if got != want {
				t.Errorf("backoffDelay(attempt %d, r %v) = %v, want %v", test.attempt, jitter.r, got, want)
			}
		}
	}
}

func TestBackoffDelayLowestAboveHighest(t *testing.T) {
	t.Parallel()

	if got := backoffDelay(10*time.Second, time.Second, 0, 1); got != time.Second {
		t.Errorf("got %v, want the cap", got)
	}
}

func TestNotConnectedError(t *testing.T) {
	t.Parallel()

	err := &NotConnectedError{Cause: errDial}

	if got, want := err.Error(), "not connected to the relay: dial failed"; got != want {
		t.Errorf("Error() = %q, want %q", got, want)
	}

	if !errors.Is(err, errDial) {
		t.Error("NotConnectedError does not unwrap to its cause")
	}
}

func TestNoDialBeforeFirstCall(t *testing.T) {
	t.Parallel()

	relay := newFakeRelay(t)
	client, _ := relay.start(t, quiet())

	time.Sleep(10 * tick)

	if relay.dials.Load() != 0 {
		t.Fatal("dialed before any request")
	}

	_, err := client.List(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	if relay.dials.Load() != 1 {
		t.Errorf("dials = %d, want 1", relay.dials.Load())
	}
}

func TestRunStoppedBeforeFirstCall(t *testing.T) {
	t.Parallel()

	relay := newFakeRelay(t)
	_, stop := relay.start(t, quiet())

	stop()

	if relay.dials.Load() != 0 {
		t.Error("dialed although no request came")
	}
}

// silenceSubscribesOn returns an intercept that leaves the subscribes of the
// given connections unanswered.
func silenceSubscribesOn(conns ...int) func(int, frame) (string, bool) {
	return func(conn int, req frame) (string, bool) {
		return "", slices.Contains(conns, conn) && req.Type == typeSubscribe
	}
}

// currentSession returns the live session, or nil.
func currentSession(client *Client) *session {
	client.mu.Lock()
	defer client.mu.Unlock()

	return client.cur
}

// mirrorOf returns a copy of the client's list of wanted subscriptions.
func mirrorOf(client *Client) []protocol.Subscription {
	client.mu.Lock()
	defer client.mu.Unlock()

	return slices.Clone(client.mirror)
}

// awaitNewSession waits until a session other than old is live.
func awaitNewSession(t *testing.T, client *Client, old *session) {
	t.Helper()

	eventually(t, "a new session", func() bool {
		cur := currentSession(client)

		return cur != nil && cur != old
	})
}

// receive returns the next value from source, failing the test after one second.
//
//nolint:ireturn // a generic helper returns its type parameter
func receive[T any](t *testing.T, source <-chan T, what string) T {
	t.Helper()

	select {
	case value := <-source:
		return value
	case <-time.After(waitLimit):
		t.Fatalf("timed out waiting for %s", what)

		var zero T

		return zero
	}
}

// recorder is a slog handler that stores each record it receives.
type recorder struct {
	records []recorded
	mu      sync.Mutex
}

// recorded is one log record: its message and its attributes by key.
type recorded struct {
	attrs   map[string]slog.Value
	message string
}

func (r *recorder) Enabled(context.Context, slog.Level) bool { return true }

func (r *recorder) Handle(_ context.Context, record slog.Record) error {
	attrs := map[string]slog.Value{}

	record.Attrs(func(attr slog.Attr) bool {
		attrs[attr.Key] = attr.Value

		return true
	})

	r.mu.Lock()
	defer r.mu.Unlock()

	r.records = append(r.records, recorded{attrs: attrs, message: record.Message})

	return nil
}

func (r *recorder) WithAttrs([]slog.Attr) slog.Handler { return r }

func (r *recorder) WithGroup(string) slog.Handler { return r }

// matching returns the records with the given message.
func (r *recorder) matching(message string) []recorded {
	r.mu.Lock()
	defer r.mu.Unlock()

	var out []recorded

	for _, entry := range r.records {
		if entry.message == message {
			out = append(out, entry)
		}
	}

	return out
}

// loud returns Options like quiet, with the logger swapped for a recorder.
func loud() (Options, *recorder) {
	logs := &recorder{records: nil, mu: sync.Mutex{}}
	opts := quiet()
	opts.Logger = slog.New(logs)

	return opts, logs
}

// wantFailedClose checks that every record has a non-nil error attribute.
func wantFailedClose(t *testing.T, records []recorded) {
	t.Helper()

	for _, entry := range records {
		if value, ok := entry.attrs["error"]; !ok || value.Any() == nil {
			t.Errorf("record %+v has no error", entry)
		}
	}
}

// immediately is an After that fires at once and records the requested delay.
func immediately(delays chan<- time.Duration) func(time.Duration) <-chan time.Time {
	return func(delay time.Duration) <-chan time.Time {
		delays <- delay

		fired := make(chan time.Time)
		close(fired)

		return fired
	}
}

// mustSubscribe subscribes to each of subs, failing the test on an error.
func mustSubscribe(t *testing.T, client *Client, subs ...protocol.Subscription) {
	t.Helper()

	for _, sub := range subs {
		_, err := client.Subscribe(t.Context(), sub)
		if err != nil {
			t.Fatal(err)
		}
	}
}

// awaitConnected makes the client's first connection and gets one answer,
// retrying a List that gives up first. A test with a short RequestTimeout
// calls it first, so a slow handshake on a loaded runner can't fail the test:
// the short budget is for the answers the test withholds, not for connecting.
// The retries use request IDs, so a test that needs one reads it from the
// relay's frames.
func awaitConnected(t *testing.T, client *Client) {
	t.Helper()

	deadline := time.Now().Add(connectLimit)

	for {
		_, err := client.List(t.Context())
		if err == nil {
			return
		}

		if time.Now().After(deadline) {
			t.Fatalf("connecting to the fake relay: %v", err)
		}
	}
}

// refusedSub is the subscription the fake relay refuses with a limit error.
func refusedSub() protocol.Subscription {
	return protocol.Subscription{Provider: providerGitHub, Event: pushEvent, Repository: "o/full"}
}

func TestSubscribeUnsubscribeList(t *testing.T) {
	t.Parallel()

	relay := newFakeRelay(t)
	relay.setRefuse(refusedSub())
	client, _ := relay.start(t, quiet())
	awaitConnected(t, client)

	list, err := client.Subscribe(t.Context(), subA())
	if err != nil || !sameSubscriptions(list, subA()) {
		t.Fatalf("Subscribe = %v, %v", list, err)
	}

	list, err = client.Subscribe(t.Context(), subB())
	if err != nil || !sameSubscriptions(list, subA(), subB()) {
		t.Fatalf("Subscribe = %v, %v", list, err)
	}

	list, err = client.Unsubscribe(t.Context(), subA())
	if err != nil || !sameSubscriptions(list, subB()) {
		t.Fatalf("Unsubscribe = %v, %v", list, err)
	}

	list, err = client.List(t.Context())
	if err != nil || !sameSubscriptions(list, subB()) {
		t.Fatalf("List = %v, %v", list, err)
	}
}

func TestRelayErrorReplies(t *testing.T) {
	t.Parallel()

	relay := newFakeRelay(t)
	relay.setRefuse(refusedSub())
	client, _ := relay.start(t, quiet())
	awaitReady(t, client)

	_, err := client.Subscribe(t.Context(), subA())
	if err != nil {
		t.Fatal(err)
	}

	list, err := client.Unsubscribe(t.Context(), subB())
	if list != nil {
		t.Errorf("Unsubscribe of an absent subscription returned %v", list)
	}

	relayErr, ok := errors.AsType[*protocol.Error](err)
	if !ok || relayErr.Code != "not_subscribed" || relayErr.ID != "2" {
		t.Fatalf("err = %v, want a not_subscribed *protocol.Error for request 2", err)
	}

	_, err = client.Subscribe(
		t.Context(),
		protocol.Subscription{Provider: providerGitHub, Event: pushEvent, Repository: "o/full"},
	)
	if got := err.Error(); got != "limit: full" {
		t.Errorf("err = %q, want %q", got, "limit: full")
	}

	frames := relay.onConn(1)
	if len(frames) != 3 || frames[0].ID != "1" || frames[2].ID != "3" {
		t.Errorf("frames = %+v, want three requests with ids 1 to 3", frames)
	}
}

func TestRequestTimeoutDropsLateReply(t *testing.T) {
	t.Parallel()

	relay := newFakeRelay(t)
	relay.setIntercept(func(_ int, req frame) (string, bool) { return "", req.Type == typeSubscribe })

	opts := quiet()
	opts.RequestTimeout = 50 * time.Millisecond
	client, _ := relay.start(t, opts)

	awaitConnected(t, client)

	_, err := client.Subscribe(t.Context(), subA())
	if !errors.Is(err, ErrNoAnswer) {
		t.Fatalf("err = %v, want ErrNoAnswer", err)
	}

	if got, want := err.Error(), "relay did not answer within 50ms"; got != want {
		t.Errorf("err = %q, want %q", got, want)
	}

	client.mu.Lock()
	left := len(client.pending)
	client.mu.Unlock()

	if left != 0 {
		t.Errorf("%d requests still pending", left)
	}

	// The client drops the late reply to the subscribe and keeps working.
	frames := relay.onConn(1)
	subscribeID := frames[len(frames)-1].ID
	relay.push(t, `{"type":"subscriptions","id":"`+subscribeID+`","subscriptions":[]}`)

	list, err := client.List(t.Context())
	if err != nil || len(list) != 0 {
		t.Fatalf("List = %v, %v", list, err)
	}
}

func TestNotConnectedCarriesTheDialError(t *testing.T) {
	t.Parallel()

	relay := newFakeRelay(t)
	relay.failDial.Store(1)

	opts := quiet()
	opts.MinBackoff = time.Hour
	opts.MaxBackoff = time.Hour
	opts.RequestTimeout = 100 * time.Millisecond
	client, _ := relay.start(t, opts)

	_, err := client.List(t.Context())
	if !errors.Is(err, errDial) {
		t.Fatalf("err = %v, want the dial error", err)
	}

	if _, ok := errors.AsType[*NotConnectedError](err); !ok {
		t.Errorf("err = %T, want *NotConnectedError", err)
	}

	if got, want := err.Error(), "not connected to the relay: dial failed"; got != want {
		t.Errorf("err = %q, want %q", got, want)
	}

	// The next request cuts the hour-long backoff short.
	awaitConnected(t, client)
}

func TestNotConnectedWhileDialing(t *testing.T) {
	t.Parallel()

	opts := quiet()
	opts.RequestTimeout = 30 * time.Millisecond
	opts.Dial = func(ctx context.Context) (*transport.Conn, error) {
		<-ctx.Done()

		return nil, ctx.Err()
	}
	client, stop := newFakeRelay(t).start(t, opts)

	_, err := client.List(t.Context())
	if got, want := err.Error(), "not connected to the relay: still connecting"; got != want {
		t.Errorf("err = %q, want %q", got, want)
	}

	stop()
}

func TestRetriesAfterBackoffWithoutAKick(t *testing.T) {
	t.Parallel()

	relay := newFakeRelay(t)
	relay.failDial.Store(2)

	client, _ := relay.start(t, quiet())

	// The request waits through two failed dials and their retry delays.
	_, err := client.List(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	if relay.dials.Load() != 3 {
		t.Errorf("dials = %d, want 3", relay.dials.Load())
	}
}

func TestReconnectResubscribesInOrder(t *testing.T) {
	t.Parallel()

	relay := newFakeRelay(t)
	client, _ := relay.start(t, quiet())
	awaitConnected(t, client)

	mustSubscribe(t, client, subA(), subB())

	old := currentSession(client)

	relay.drop()
	awaitNewSession(t, client, old)

	// A call made right after the reconnect comes after the resubscribes.
	list, err := client.List(t.Context())
	if err != nil || !sameSubscriptions(list, subA(), subB()) {
		t.Fatalf("List = %v, %v", list, err)
	}

	frames := relay.onConn(2)
	if len(frames) != 3 {
		t.Fatalf("frames on the new connection = %+v", frames)
	}

	for i, sub := range []protocol.Subscription{subA(), subB()} {
		if frames[i].Type != typeSubscribe || frames[i].Subscription == nil || !frames[i].Subscription.Equal(sub) {
			t.Errorf("frame %d = %+v, want a subscribe of %v", i, frames[i], sub)
		}
	}

	if frames[2].Type != requestList {
		t.Errorf("frame 2 = %+v, want the list call", frames[2])
	}
}

func TestRejectedResubscribeIsDropped(t *testing.T) {
	t.Parallel()

	relay := newFakeRelay(t)
	client, _ := relay.start(t, quiet())
	awaitConnected(t, client)

	mustSubscribe(t, client, subA(), subB())

	old := currentSession(client)

	relay.setRefuse(subB())
	relay.drop()
	awaitNewSession(t, client, old)

	// Read the mirror directly, because a List reply would reset it.
	if got := mirrorOf(client); !slices.EqualFunc(got, []protocol.Subscription{subA()}, protocol.Subscription.Equal) {
		t.Fatalf("mirror = %v, want only the accepted subscription", got)
	}

	old = currentSession(client)

	relay.drop()
	awaitNewSession(t, client, old)

	if frames := relay.onConn(3); frames[0].Type != typeSubscribe || !frames[0].Subscription.Equal(subA()) {
		t.Errorf("first frame on the third connection = %+v", frames[0])
	}

	_, err := client.List(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	subscribes := 0

	for _, entry := range relay.onConn(3) {
		if entry.Type == typeSubscribe {
			subscribes++
		}
	}

	if subscribes != 1 {
		t.Errorf("third connection resubscribed %d times, want 1", subscribes)
	}
}

func TestEveryResubscribeRejected(t *testing.T) {
	t.Parallel()

	relay := newFakeRelay(t)
	client, _ := relay.start(t, quiet())
	awaitConnected(t, client)

	mustSubscribe(t, client, subA(), subB())

	old := currentSession(client)

	relay.setRefuse(subA(), subB())
	relay.drop()
	awaitNewSession(t, client, old)

	if got := mirrorOf(client); len(got) != 0 {
		t.Fatalf("mirror = %v, want it empty", got)
	}

	old = currentSession(client)

	relay.drop()
	awaitNewSession(t, client, old)

	_, err := client.List(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	for _, entry := range relay.onConn(3) {
		if entry.Type == typeSubscribe {
			t.Errorf("third connection resubscribed %+v, want nothing", entry)
		}
	}
}

func TestResubscribeTimeoutReconnects(t *testing.T) {
	t.Parallel()

	relay := newFakeRelay(t)
	opts := quiet()
	opts.RequestTimeout = 100 * time.Millisecond
	client, _ := relay.start(t, opts)

	awaitConnected(t, client)

	_, err := client.Subscribe(t.Context(), subA())
	if err != nil {
		t.Fatal(err)
	}

	// Connection 2 never answers a subscribe. Its resubscribe times out.
	relay.setIntercept(silenceSubscribesOn(2))
	relay.drop()
	eventually(t, "a third connection", func() bool { return relay.connCount() >= 3 })

	list, err := client.List(t.Context())
	if err != nil || !sameSubscriptions(list, subA()) {
		t.Fatalf("List = %v, %v", list, err)
	}

	if relay.connCount() != 3 {
		t.Errorf("connections = %d, want 3", relay.connCount())
	}
}

func TestInterruptedReplayPreservesMirror(t *testing.T) {
	t.Parallel()

	relay := newFakeRelay(t)
	client, _ := relay.start(t, quiet())
	want := []protocol.Subscription{
		subA(),
		subB(),
		{Provider: providerGitHub, Event: pushEvent, Repository: "o/c"},
	}
	mustSubscribe(t, client, want...)

	resubscribes := 0

	relay.setIntercept(func(conn int, req frame) (string, bool) {
		if conn != 2 || req.Type != typeSubscribe {
			return "", false
		}

		resubscribes++
		if resubscribes == 2 {
			// The first partial reply has been processed before this request.
			// Lose the connection before the second reply can extend the list.
			relay.drop()

			return "", true
		}

		return "", false
	})
	relay.drop()
	eventually(t, "a third connection", func() bool { return relay.connCount() >= 3 })

	list, err := client.List(t.Context())
	if err != nil || !sameSubscriptions(list, want...) {
		t.Errorf("List = %v, %v, want %v, nil", list, err, want)
	}

	var replayed []protocol.Subscription

	for _, req := range relay.onConn(3) {
		if req.Type == typeSubscribe && req.Subscription != nil {
			replayed = append(replayed, *req.Subscription)
		}
	}

	if !sameSubscriptions(replayed, want...) {
		t.Errorf("third connection subscribes = %v, want %v", replayed, want)
	}
}

func TestKeepalivePings(t *testing.T) {
	t.Parallel()

	relay := newFakeRelay(t)
	opts := quiet()
	opts.PingInterval = tick
	opts.PongTimeout = waitLimit
	client, _ := relay.start(t, opts)

	awaitConnected(t, client)

	eventually(t, "three pings answered", func() bool {
		pings := 0

		for _, entry := range relay.onConn(1) {
			if entry.Type == typePing {
				pings++
			}
		}

		return pings >= 3
	})

	if relay.connCount() != 1 {
		t.Error("the connection was replaced although every ping was answered")
	}
}

func TestMissingPongReconnects(t *testing.T) {
	t.Parallel()

	relay := newFakeRelay(t)
	relay.noPong.Store(true)

	opts := quiet()
	opts.PingInterval = tick
	opts.PongTimeout = 2 * tick
	client, _ := relay.start(t, opts)

	awaitConnected(t, client)

	eventually(t, "a second connection", func() bool { return relay.connCount() >= 2 })
}

func TestStalePongDoesNotAnswerAPing(t *testing.T) {
	t.Parallel()

	relay := newFakeRelay(t)
	relay.noPong.Store(true)

	opts := quiet()
	opts.PingInterval = 300 * time.Millisecond
	opts.PongTimeout = 100 * time.Millisecond
	client, _ := relay.start(t, opts)

	awaitConnected(t, client)

	// Send unsolicited pongs before the first ping. The second finds the
	// one-slot channel full.
	relay.push(t, `{"type":"pong"}`)
	relay.push(t, `{"type":"pong"}`)

	eventually(t, "a second connection", func() bool { return relay.connCount() >= 2 })
}

func TestKeepaliveStopsOnWriteError(t *testing.T) {
	t.Parallel()

	relay := newFakeRelay(t)
	opts := quiet()
	opts.PingInterval = tick
	client := New(opts)

	conn, err := relay.dial(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	err = conn.Close()
	if err != nil {
		t.Fatal(err)
	}

	done := make(chan struct{})

	go func() {
		defer close(done)

		client.keepalive(t.Context(), conn, func() { t.Error("aborted although the write failed first") })
	}()

	select {
	case <-done:
	case <-time.After(waitLimit):
		t.Fatal("keepalive kept running on a closed connection")
	}
}

func TestRoundTripWriteError(t *testing.T) {
	t.Parallel()

	relay := newFakeRelay(t)
	client := New(quiet())

	conn, err := relay.dial(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	err = conn.Close()
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), waitLimit)
	defer cancel()

	_, err = client.roundTrip(ctx, &session{conn: conn, done: make(chan struct{})}, protocol.EncodeList)
	if err == nil || errors.Is(err, ErrNoAnswer) {
		t.Fatalf("roundTrip on a closed connection = %v, want the write error", err)
	}

	client.mu.Lock()
	left := len(client.pending)
	client.mu.Unlock()

	if left != 0 {
		t.Errorf("%d requests still pending", left)
	}
}

func TestEventsInOrderAndNoise(t *testing.T) {
	t.Parallel()

	relay := newFakeRelay(t)
	events := make(chan protocol.Event, 8)
	opts, logs := loud()
	opts.OnEvent = func(_ context.Context, ev protocol.Event) { events <- ev }
	client, _ := relay.start(t, opts)

	awaitConnected(t, client)

	relay.push(
		t,
		`{"type":"event","provider":"github","event":"push","delivery":"d1","repository":"o/a","payload":{"n":1}}`,
	)
	relay.push(t, `not json`)
	relay.push(t, `{"type":"future","x":1}`)
	relay.push(t, `{"type":"error","id":null,"code":"bad_message","message":"x"}`)
	relay.push(t, `{"type":"event","provider":"github","event":"ping","delivery":"d2","repository":null,"payload":2}`)

	for _, want := range []string{"d1", "d2"} {
		select {
		case ev := <-events:
			if ev.Delivery != want {
				t.Errorf("delivery = %q, want %q", ev.Delivery, want)
			}
		case <-time.After(waitLimit):
			t.Fatalf("no event %s", want)
		}
	}

	for _, message := range []string{"undecodable message from the relay", "relay error without an id"} {
		if len(logs.matching(message)) != 1 {
			t.Errorf("log %q appeared %d times, want 1", message, len(logs.matching(message)))
		}
	}
}

func TestShutdownClosesNormallyAndFailsPending(t *testing.T) {
	t.Parallel()

	relay := newFakeRelay(t)
	relay.setIntercept(func(_ int, req frame) (string, bool) { return "", req.Type == requestList })

	client, stop := relay.start(t, quiet())
	awaitReady(t, client)

	failed := make(chan error, 1)

	go func() {
		_, err := client.List(t.Context())
		failed <- err
	}()

	eventually(t, "the list request", func() bool { return len(relay.onConn(1)) == 1 })
	stop()

	select {
	case err := <-failed:
		if !errors.Is(err, ErrClosed) {
			t.Errorf("pending call err = %v, want ErrClosed", err)
		}
	case <-time.After(waitLimit):
		t.Fatal("pending call still waiting after shutdown")
	}

	select {
	case code := <-relay.closed:
		if code != websocket.StatusNormalClosure {
			t.Errorf("server saw close code %d, want %d", code, websocket.StatusNormalClosure)
		}
	case <-time.After(waitLimit):
		t.Fatal("server never saw the connection close")
	}
}

func TestShutdownDuringBackoff(t *testing.T) {
	t.Parallel()

	relay := newFakeRelay(t)
	relay.failDial.Store(100)

	opts := quiet()
	opts.MinBackoff = time.Hour
	opts.MaxBackoff = time.Hour
	opts.RequestTimeout = 20 * time.Millisecond
	client, stop := relay.start(t, opts)

	// A List that gives up before the first dial has run reports the dial as
	// still running. Later ones fail with the dial error.
	eventually(t, "a request that fails with the dial error", func() bool {
		_, err := client.List(t.Context())

		return errors.Is(err, errDial)
	})

	stop()
}

func TestShutdownWhileResubscribing(t *testing.T) {
	t.Parallel()

	relay := newFakeRelay(t)
	opts := quiet()
	opts.RequestTimeout = 2 * waitLimit
	client, stop := relay.start(t, opts)

	_, err := client.Subscribe(t.Context(), subA())
	if err != nil {
		t.Fatal(err)
	}

	relay.setIntercept(silenceSubscribesOn(2))
	relay.drop()
	eventually(t, "the resubscribe", func() bool { return len(relay.onConn(2)) == 1 })
	stop()
}

// TestConcurrentCalls checks that requests from many goroutines get their own
// replies.
func TestConcurrentCalls(t *testing.T) {
	t.Parallel()

	relay := newFakeRelay(t)
	client, _ := relay.start(t, quiet())
	awaitConnected(t, client)

	var group sync.WaitGroup

	for range 8 {
		group.Go(func() {
			_, err := client.List(t.Context())
			if err != nil {
				t.Error(err)
			}
		})
	}

	group.Wait()
}

func TestShutdownWhileAwaitingPong(t *testing.T) {
	t.Parallel()

	relay := newFakeRelay(t)
	relay.noPong.Store(true)

	opts := quiet()
	opts.PingInterval = tick
	client, stop := relay.start(t, opts)

	awaitConnected(t, client)

	eventually(t, "a ping", func() bool { return len(relay.onConn(1)) >= 2 })
	stop()
}

func TestBackoffGrowsAndResets(t *testing.T) {
	t.Parallel()

	relay := newFakeRelay(t)
	delays := make(chan time.Duration, 16)
	opts := quiet()
	opts.MinBackoff = time.Second
	opts.MaxBackoff = 4 * time.Second
	opts.Dial = relay.dial
	client := New(opts)
	client.after = immediately(delays)

	relay.run(t, client)
	relay.failDial.Store(2)

	_, err := client.List(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	// The lost connection restarts the sequence, and the next two dials fail.
	relay.failDial.Store(2)
	relay.drop()

	want := []time.Duration{
		500 * time.Millisecond, time.Second,
		500 * time.Millisecond, time.Second, 2 * time.Second,
	}
	for i, wantDelay := range want {
		if got := receive(t, delays, "a delay"); got != wantDelay {
			t.Errorf("delay %d = %v, want %v", i, got, wantDelay)
		}
	}
}

func TestResubscribeFailuresKeepBackingOff(t *testing.T) {
	t.Parallel()

	relay := newFakeRelay(t)
	relay.setIntercept(silenceSubscribesOn(2, 3))

	delays := make(chan time.Duration, 16)
	opts := quiet()
	opts.MinBackoff = time.Second
	opts.MaxBackoff = 4 * time.Second
	opts.RequestTimeout = 50 * time.Millisecond
	opts.Dial = relay.dial
	client := New(opts)
	client.after = immediately(delays)

	relay.run(t, client)
	awaitConnected(t, client)
	mustSubscribe(t, client, subA())
	relay.drop()

	want := []time.Duration{500 * time.Millisecond, time.Second, 2 * time.Second}
	for i, wantDelay := range want {
		if got := receive(t, delays, "a delay"); got != wantDelay {
			t.Errorf("delay %d = %v, want %v", i, got, wantDelay)
		}
	}
}

// eventuallyNotConnected waits until a request fails as not connected with the
// given cause.
func eventuallyNotConnected(t *testing.T, client *Client, cause error) {
	t.Helper()

	eventually(t, "a not-connected error with the cause", func() bool {
		_, err := client.List(t.Context())
		_, notConnected := errors.AsType[*NotConnectedError](err)

		return notConnected && errors.Is(err, cause)
	})
}

func TestCauseAfterResubscribeFailure(t *testing.T) {
	t.Parallel()

	relay := newFakeRelay(t)
	relay.setIntercept(silenceSubscribesOn(2))

	opts := quiet()
	opts.RequestTimeout = 50 * time.Millisecond
	opts.Dial = relay.dialFirst(2)
	client, _ := relay.start(t, opts)

	awaitConnected(t, client)
	mustSubscribe(t, client, subA())
	relay.drop()

	eventuallyNotConnected(t, client, ErrNoAnswer)
}

func TestCauseAfterConnectionLoss(t *testing.T) {
	t.Parallel()

	relay := newFakeRelay(t)
	opts := quiet()
	opts.RequestTimeout = 50 * time.Millisecond
	opts.Dial = relay.dialFirst(1)
	client, _ := relay.start(t, opts)

	awaitConnected(t, client)

	relay.drop()

	eventuallyNotConnected(t, client, ErrClosed)
}

func TestLiveReadErrorIsLoggedAtInfo(t *testing.T) {
	t.Parallel()

	var logs bytes.Buffer

	relay := newFakeRelay(t)
	lost := make(chan ConnectionChange, 1)
	opts := quiet()
	opts.Logger = slog.New(slog.NewJSONHandler(&logs, nil))
	opts.MinBackoff = time.Hour
	opts.MaxBackoff = time.Hour
	opts.OnConnection = func(_ context.Context, change ConnectionChange) { lost <- change }
	client, stop := relay.start(t, opts)

	ctx, cancel := context.WithTimeout(t.Context(), waitLimit)
	defer cancel()

	_, err := client.List(ctx)
	if err != nil {
		t.Fatal(err)
	}

	relay.drop()
	receive(t, lost, "connection loss")
	stop()

	found := false

	for line := range strings.SplitSeq(strings.TrimSpace(logs.String()), "\n") {
		var record map[string]any

		decodeErr := json.Unmarshal([]byte(line), &record)
		if decodeErr != nil {
			t.Fatal(decodeErr)
		}

		if record["msg"] != "relay connection closed" {
			continue
		}

		found = true

		if record["level"] != "WARN" || record["error"] == nil || record["error"] == "" {
			t.Errorf("read error record = %v, want WARN with an error", record)
		}
	}

	if !found {
		t.Fatalf("no relay connection closed record in %s", &logs)
	}
}

func TestConnectionCloseIsLogged(t *testing.T) {
	t.Parallel()

	for _, withFrame := range []bool{false, true} {
		t.Run(fmt.Sprintf("close_frame=%t", withFrame), func(t *testing.T) {
			t.Parallel()

			relay := newFakeRelay(t)
			lost := make(chan ConnectionChange, 1)
			opts, logs := loud()
			opts.MinBackoff = time.Hour
			opts.MaxBackoff = time.Hour
			opts.OnConnection = func(_ context.Context, change ConnectionChange) { lost <- change }
			client, stop := relay.start(t, opts)

			awaitConnected(t, client)

			if withFrame {
				relay.mu.Lock()
				conn := relay.current
				relay.mu.Unlock()

				ignore(conn.Close(websocket.StatusGoingAway, "restarting"))
			} else {
				relay.drop()
			}

			receive(t, lost, "connection loss")
			stop()

			records := logs.matching("relay connection closed")
			if len(records) != 1 {
				t.Fatalf("close records = %d, want 1", len(records))
			}

			attrs := records[0].attrs
			if attrs["close_frame"].Bool() != withFrame {
				t.Errorf("close_frame = %v, want %t", attrs["close_frame"], withFrame)
			}

			if withFrame && (attrs["close_code"].Int64() != int64(websocket.StatusGoingAway) ||
				attrs["close_reason"].String() != "restarting") {
				t.Errorf("close attrs = %v, want code 1001 and reason restarting", attrs)
			}
		})
	}
}

func TestCancelledReadErrorIsSilentAtInfo(t *testing.T) {
	t.Parallel()

	for _, timeout := range []bool{false, true} {
		t.Run(fmt.Sprintf("keepalive_timeout=%t", timeout), func(t *testing.T) {
			t.Parallel()

			var logs bytes.Buffer

			relay := newFakeRelay(t)
			lost := make(chan ConnectionChange, 1)
			opts := quiet()
			opts.Logger = slog.New(slog.NewTextHandler(&logs, nil))
			opts.MinBackoff = time.Hour
			opts.MaxBackoff = time.Hour
			opts.OnConnection = func(_ context.Context, change ConnectionChange) { lost <- change }

			if timeout {
				relay.noPong.Store(true)

				opts.PingInterval = tick
				opts.PongTimeout = tick
			}

			client, stop := relay.start(t, opts)

			ctx, cancel := context.WithTimeout(t.Context(), waitLimit)
			defer cancel()

			_, err := client.List(ctx)
			if err != nil {
				t.Fatal(err)
			}

			if timeout {
				receive(t, lost, "keepalive connection loss")
			}

			stop()

			if strings.Contains(logs.String(), "relay connection closed") {
				t.Fatalf("cancelled read error reached the INFO handler: %s", &logs)
			}
		})
	}
}

func TestShutdownCloseIsLogged(t *testing.T) {
	t.Parallel()

	relay := newFakeRelay(t)
	opts, logs := loud()
	client, stop := relay.start(t, opts)

	awaitConnected(t, client)

	stop()

	// The clean close succeeds. The second close, after the reader ended, fails.
	for _, message := range []string{"close the relay connection", "read from the relay"} {
		records := logs.matching(message)
		if len(records) != 1 {
			t.Fatalf("%q failures logged = %d, want 1", message, len(records))
		}

		wantFailedClose(t, records)
	}
}

func TestRequestIDsAreDecimal(t *testing.T) {
	t.Parallel()

	const requests = 12

	relay := newFakeRelay(t)
	client, _ := relay.start(t, quiet())
	awaitReady(t, client)

	for range requests {
		_, err := client.List(t.Context())
		if err != nil {
			t.Fatal(err)
		}
	}

	frames := relay.onConn(1)
	if len(frames) != requests {
		t.Fatalf("frames = %d, want %d", len(frames), requests)
	}

	for i, entry := range frames {
		if want := strconv.Itoa(i + 1); entry.ID != want {
			t.Errorf("frame %d has id %q, want %q", i, entry.ID, want)
		}
	}
}

const (
	testFailure           = "failure"
	testTimedOut          = "timed_out"
	unsubscribeCapability = "unsubscribe capability"
	mutatedValue          = "mutated"
	retainedUnsubscribe   = "unsubscribe retained"
)

func filteredSub() protocol.Subscription {
	return protocol.Subscription{
		Provider:     providerGitHub,
		Event:        "workflow_run",
		Repository:   "Owner/Repo",
		Action:       []string{"completed"},
		Conclusion:   []string{testFailure, testFailure, testTimedOut},
		Name:         " CI / result ",
		WorkflowPath: ".github/workflows/ci.yml",
	}
}

//nolint:gocognit,cyclop // exercises the entire subscribe, reconnect and remove session
func TestFilteredSubscribeReplayAndRemove(t *testing.T) {
	t.Parallel()
	relay := newFakeRelay(t)
	client, _ := relay.start(t, quiet())
	awaitReady(t, client)

	sub := filteredSub()

	list, err := client.Subscribe(t.Context(), sub)
	if err != nil || len(list) != 1 || !list[0].Equal(sub) {
		t.Fatalf("subscribe: %v %v", list, err)
	}

	first := relay.onConn(1)
	if len(first) != 2 || first[0].Type != requestList || !first[0].SubscriptionFilters ||
		first[1].Type != typeSubscribe ||
		!first[1].SubscriptionFilters {
		t.Fatalf("frames: %+v", first)
	}

	list[0].Action[0] = mutatedValue
	sub.Action[0] = mutatedValue
	snapshot := client.snapshot()
	snapshot[0].Conclusion[0] = mutatedValue

	client.mu.Lock()
	expectedLeft := len(client.expected)
	client.mu.Unlock()

	if expectedLeft != 0 {
		t.Fatalf("request metadata leaked: %d", expectedLeft)
	}

	original := filteredSub()
	if got := client.snapshot(); len(got) != 1 || !got[0].Equal(original) {
		t.Fatalf("mirror aliased: %+v", got)
	}

	old := currentSession(client)

	relay.drop()
	awaitNewSession(t, client, old)

	replay := relay.onConn(2)
	if len(replay) != 2 || replay[0].Type != requestList || !replay[0].SubscriptionFilters ||
		!replay[1].Subscription.Equal(original) {
		t.Fatalf("replay: %+v", replay)
	}

	got, err := client.List(t.Context())
	if err != nil || len(got) != 1 || !got[0].Equal(original) {
		t.Fatalf("list: %v %v", got, err)
	}

	original.Conclusion = []string{testTimedOut, testFailure}

	got, err = client.Unsubscribe(t.Context(), original)
	if err != nil || len(got) != 0 || len(client.snapshot()) != 0 {
		t.Fatalf("unsubscribe: %v %v", got, err)
	}
	// Capability is probed once per connection, including repeated subscribes.
	_, err = client.Subscribe(t.Context(), original)
	if err != nil {
		t.Fatal(err)
	}

	frames := relay.onConn(2)
	probes := 0

	for _, frame := range frames {
		if frame.Type == requestList && frame.SubscriptionFilters {
			probes++
		}
	}

	if probes != 1 {
		t.Fatalf("probes = %d", probes)
	}
}

func TestOldRelayRefusedBeforeFilteredSubscribe(t *testing.T) {
	t.Parallel()
	relay := newFakeRelay(t)
	relay.setIntercept(func(_ int, req frame) (string, bool) {
		return `{"type":"subscriptions","id":"` + req.ID + `","subscriptions":[]}`, true
	})

	client, stop := relay.start(t, quiet())
	awaitReady(t, client)

	_, err := client.Subscribe(t.Context(), filteredSub())
	if !errors.Is(err, ErrRelayTooOld) {
		t.Fatalf("error: %v", err)
	}

	stop()

	frames := relay.received()
	if len(frames) != 1 || frames[0].frame.Type != requestList || !frames[0].frame.SubscriptionFilters {
		t.Fatalf("frames: %+v", frames)
	}

	_, err = client.Subscribe(t.Context(), subA())
	if !errors.Is(err, ErrRelayTooOld) {
		t.Fatalf("terminal error: %v", err)
	}

	if len(client.snapshot()) != 0 || relay.dials.Load() != 1 {
		t.Fatal("changed mirror or retried incompatible relay")
	}

	if !strings.Contains(ErrRelayTooOld.Error(), "relay too old") {
		t.Fatal(ErrRelayTooOld)
	}
}

//nolint:gocognit,cyclop // each fake reply omits a different contract field
func TestFilterEchoMismatch(t *testing.T) {
	t.Parallel()

	for _, mode := range []string{
		"missing capability", "false capability", "null capability", "string capability",
		unsubscribeCapability,
		"dropped action", "dropped conclusion", "dropped name",
		"dropped path", retainedUnsubscribe,
	} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			relay := newFakeRelay(t)
			relay.setIntercept(func(_ int, req frame) (string, bool) {
				if req.Type == requestList {
					return "", false
				}

				if (mode == retainedUnsubscribe || mode == unsubscribeCapability) && req.Type == typeSubscribe {
					return "", false
				}

				sub := *req.Subscription
				capability := `,"subscription_filters":true`

				switch mode {
				case "missing capability", unsubscribeCapability:
					capability = ""
				case "false capability":
					capability = `,"subscription_filters":false`
				case "null capability":
					capability = `,"subscription_filters":null`
				case "string capability":
					capability = `,"subscription_filters":"true"`
				case "dropped action":
					sub.Action = nil
				case "dropped conclusion":
					sub.Conclusion = nil
				case "dropped name":
					sub.Name = ""
				case "dropped path":
					sub.WorkflowPath = ""
				}

				data := subscriptionJSON(t, []protocol.Subscription{sub})

				return `{"type":"subscriptions","id":"` + req.ID + `"` + capability + `,"subscriptions":` + string(
					data,
				) + `}`, true
			})
			client, stop := relay.start(t, quiet())
			awaitConnected(t, client)

			_, err := client.Subscribe(t.Context(), filteredSub())
			if mode == retainedUnsubscribe || mode == unsubscribeCapability {
				if err != nil {
					t.Fatal(err)
				}

				_, err = client.Unsubscribe(t.Context(), filteredSub())
			}

			if !errors.Is(err, ErrRelayTooOld) {
				t.Fatalf("error: %v", err)
			}

			stop()

			want := 0
			if mode == retainedUnsubscribe || mode == unsubscribeCapability {
				want = 1
			}

			if len(client.snapshot()) != want {
				t.Fatal("invalid reply replaced mirror")
			}
		})
	}
}

func TestReconnectRechecksFilters(t *testing.T) {
	t.Parallel()
	relay := newFakeRelay(t)
	client, stop := relay.start(t, quiet())
	awaitConnected(t, client)

	sub := filteredSub()

	_, err := client.Subscribe(t.Context(), sub)
	if err != nil {
		t.Fatal(err)
	}

	secondProbe := make(chan struct{})

	relay.setIntercept(func(conn int, req frame) (string, bool) {
		if conn == 2 {
			close(secondProbe)

			return `{"type":"subscriptions","id":"` + req.ID + `","subscriptions":[]}`, true
		}

		return "", false
	})
	relay.drop()
	receive(t, secondProbe, "second capability probe")
	eventually(t, "incompatibility", client.incompatible.Load)
	stop()

	if relay.connCount() != 2 || len(relay.onConn(2)) != 1 {
		t.Fatal("sent filtered subscription or retried")
	}

	if got := client.snapshot(); len(got) != 1 || !got[0].Equal(sub) {
		t.Fatalf("mirror lost filters: %+v", got)
	}
}

func TestFilteredEventsGatedUntilAcknowledgement(t *testing.T) {
	t.Parallel()
	relay := newFakeRelay(t)
	events := make(chan protocol.Event, 4)
	opts := quiet()
	opts.OnEvent = func(_ context.Context, event protocol.Event) { events <- event }
	request := make(chan frame, 1)

	relay.setIntercept(func(_ int, req frame) (string, bool) {
		if req.Type == typeSubscribe {
			request <- req

			return "", true
		}

		return "", false
	})
	client, _ := relay.start(t, opts)
	awaitConnected(t, client)

	done := make(chan error, 1)

	go func() { _, err := client.Subscribe(t.Context(), filteredSub()); done <- err }()

	req := receive(t, request, "filtered subscribe")
	event := `{"type":"event","provider":"github","event":"workflow_run",` +
		`"delivery":"before","repository":"owner/repo","payload":{}}`
	relay.push(t, event)
	relay.push(t, `{"type":"event","provider":"awrel","event":"notice","delivery":"removed","payload":{}}`)

	if got := receive(t, events, "notice before acknowledgement"); got.Delivery != "removed" {
		t.Fatalf("delivered %q before acknowledgement", got.Delivery)
	}

	data := subscriptionJSON(t, []protocol.Subscription{filteredSub().Canonical()})
	relay.push(
		t,
		`{"type":"subscriptions","id":"`+req.ID+`","subscription_filters":true,"subscriptions":`+string(data)+`}`,
	)

	err := receive(t, done, "subscribe reply")
	if err != nil {
		t.Fatal(err)
	}

	relay.push(t, strings.Replace(event, "before", "after", 1))

	if got := receive(t, events, "acknowledged event"); got.Delivery != "after" {
		t.Fatal("delivered before acknowledgement")
	}
}

func TestCanonicalRemovalAndCopies(t *testing.T) {
	t.Parallel()

	client := New(quiet())
	first := filteredSub()
	second := first
	second.Name = "other"
	client.replaceMirror([]protocol.Subscription{first, second})
	first.Conclusion = []string{testTimedOut, testFailure, testTimedOut}
	first.Repository = "OWNER/REPO"
	client.dropFromMirror(first)

	got := client.snapshot()
	if len(got) != 1 || !got[0].Equal(second) {
		t.Fatalf("mirror: %+v", got)
	}
}

func TestLocalAttachmentBoundary(t *testing.T) {
	t.Parallel()

	target := protocol.Subscription{
		Provider:     providerGitHub,
		Event:        "workflow_run",
		Repository:   "o/target",
		WorkflowPath: "x",
	}

	var base []protocol.Subscription
	for protocol.AttachmentBudget-protocol.AttachmentBytes(append(slices.Clone(base), target)) > 255 {
		base = append(
			base,
			protocol.Subscription{Provider: providerGitHub, Event: "push", Repository: fmt.Sprintf("o/r%d", len(base))},
		)
	}

	gap := protocol.AttachmentBudget - protocol.AttachmentBytes(append(slices.Clone(base), target))
	target.WorkflowPath = strings.Repeat("x", gap+1)

	candidate := append(slices.Clone(base), target)
	if got := protocol.AttachmentBytes(candidate); got != 12288 {
		t.Fatalf("boundary: %d", got)
	}

	relay := newFakeRelay(t)
	client, _ := relay.start(t, quiet())
	awaitConnected(t, client)
	// Seed the mirror with a valid attachment to isolate the local budget estimate.
	client.replaceMirror(base)

	_, err := client.Subscribe(t.Context(), target)
	if err != nil {
		t.Fatal(err)
	}

	client.replaceMirror(base)

	target.WorkflowPath += "x"
	if got := protocol.AttachmentBytes(append(slices.Clone(base), target)); got != 12289 {
		t.Fatalf("one byte over budget = %d", got)
	}

	before := len(relay.received())
	_, err = client.Subscribe(t.Context(), target)

	var relayErr *protocol.Error
	if !errors.As(err, &relayErr) || relayErr.Code != "limit" ||
		relayErr.Message != "subscriptions would exceed 12288 bytes" {
		t.Fatalf("limit: %v", err)
	}

	if len(relay.received()) != before {
		t.Fatal("over-budget request sent")
	}
	// Repeating a subscription at the boundary fits the same attachment.
	target.WorkflowPath = strings.TrimSuffix(target.WorkflowPath, "x")

	client.replaceMirror(candidate)

	_, err = client.Subscribe(t.Context(), target)
	if err != nil {
		t.Fatal(err)
	}
}

func TestInvalidFilterRejectedLocally(t *testing.T) {
	t.Parallel()

	client := New(quiet())
	sub := filteredSub()

	sub.Action = []string{}

	_, err := client.Subscribe(t.Context(), sub)
	if errors.Unwrap(err) == nil || err.Error() != "subscription: bad subscription filter: action needs 1 to 8 values" {
		t.Fatal("invalid filter cause missing")
	}
}

func TestFilteredUnsubscribeFirstProbes(t *testing.T) {
	t.Parallel()
	relay := newFakeRelay(t)
	client, _ := relay.start(t, quiet())
	awaitReady(t, client)
	_, err := client.Unsubscribe(t.Context(), filteredSub())

	var relayErr *protocol.Error
	if !errors.As(err, &relayErr) || relayErr.Code != "not_subscribed" {
		t.Fatalf("%v", err)
	}

	frames := relay.onConn(1)
	if len(frames) != 2 || frames[0].Type != requestList || !frames[1].SubscriptionFilters {
		t.Fatalf("%+v", frames)
	}
}

func TestMessageBoundary(t *testing.T) {
	t.Parallel()
	relay := newFakeRelay(t)
	client, _ := relay.start(t, quiet())

	sess, err := client.acquire(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	for _, size := range []int{4096, 4097} {
		build := func(id string) []byte {
			data := protocol.EncodeList(id)

			return append(data, []byte(strings.Repeat(" ", size-len(data)))...)
		}

		_, err = client.roundTrip(t.Context(), sess, build)
		if size == 4096 && err != nil {
			t.Fatal(err)
		}

		if size == 4097 && (err == nil || err.Error() != "bad_message: messages must be at most 4096 bytes") {
			t.Fatalf("error: %v", err)
		}
	}

	if len(relay.received()) != 1 {
		t.Fatal("oversized message sent")
	}
}

func TestIncompatibleConnectionSuppressesEventsAndPendingCalls(t *testing.T) {
	t.Parallel()
	relay := newFakeRelay(t)

	conn, err := relay.dial(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	defer func() { ignore(conn.Close()) }()

	client := New(quiet())
	client.incompatible.Store(true)
	client.opts.OnEvent = func(context.Context, protocol.Event) { t.Error("incompatible event delivered") }
	client.handle(t.Context(), protocol.Event{Repository: nil, Provider: "", Event: "", Delivery: "", Payload: nil})

	_, err = client.subscriptionTrip(
		t.Context(),
		&session{conn: conn, done: make(chan struct{})},
		requestSubscribe,
		filteredSub(),
	)
	if !errors.Is(err, ErrRelayTooOld) {
		t.Fatalf("queued subscription error: %v", err)
	}

	done := make(chan struct{})
	close(done)

	_, err = client.roundTrip(t.Context(), &session{conn: conn, done: done}, protocol.EncodeList)
	if !errors.Is(err, ErrRelayTooOld) {
		t.Fatalf("pending error: %v", err)
	}
}

func sameSubscriptions(got []protocol.Subscription, want ...protocol.Subscription) bool {
	return slices.EqualFunc(got, want, protocol.Subscription.Equal)
}

func subscriptionJSON(t *testing.T, subs []protocol.Subscription) []byte {
	t.Helper()

	data, err := json.Marshal(subs)
	if err != nil {
		t.Fatal(err)
	}

	return data
}

func TestFilteredTimeoutClosesConnection(t *testing.T) {
	t.Parallel()
	relay := newFakeRelay(t)
	relay.setIntercept(silenceSubscribesOn(1))

	opts := quiet()
	opts.RequestTimeout = 100 * time.Millisecond
	client, stop := relay.start(t, opts)
	awaitConnected(t, client)

	_, err := client.Subscribe(t.Context(), filteredSub())
	if !errors.Is(err, ErrNoAnswer) {
		t.Fatalf("timeout = %v", err)
	}

	receive(t, relay.closed, "closed filtered connection")
	stop()

	if len(client.snapshot()) != 0 {
		t.Fatal("unacknowledged filters stored")
	}
}

func TestUnsolicitedListCannotChangeMirror(t *testing.T) {
	t.Parallel()

	client := New(quiet())
	sub := filteredSub()
	client.replaceMirror([]protocol.Subscription{sub})
	client.handle(t.Context(), protocol.Subscriptions{ID: "orphan", Subscriptions: []protocol.Subscription{}})

	if got := client.snapshot(); len(got) != 1 || !got[0].Equal(sub) {
		t.Fatalf("unsolicited reply changed mirror: %+v", got)
	}
}

func TestReconnectSubscribeEchoKeepsCompleteMirror(t *testing.T) {
	t.Parallel()
	relay := newFakeRelay(t)
	client, stop := relay.start(t, quiet())
	awaitConnected(t, client)

	first := filteredSub()
	second := first
	second.Name = "other"

	mustSubscribe(t, client, first)
	mustSubscribe(t, client, second)
	relay.setIntercept(func(conn int, req frame) (string, bool) {
		if conn == 2 && req.Type == typeSubscribe && req.Subscription.Name == second.Name {
			return `{"type":"subscriptions","id":"` + req.ID + `","subscriptions":[]}`, true
		}

		return "", false
	})
	relay.drop()
	eventually(t, "replay echo mismatch", client.incompatible.Load)
	stop()

	if got := client.snapshot(); !sameSubscriptions(got, first, second) {
		t.Fatalf("partial replay lost mirror: %+v", got)
	}

	frames := relay.onConn(2)
	if len(frames) != 3 || frames[0].Type != requestList || !frames[1].Subscription.Equal(first) ||
		!frames[2].Subscription.Equal(second) {
		t.Fatalf("replay frames: %+v", frames)
	}
}

func TestReplyValidationBeforeMirrorChanges(t *testing.T) {
	t.Parallel()

	sub := filteredSub().Canonical()
	old := subA()

	cases := []struct {
		name                                                 string
		expected                                             expectation
		registered, replaying, capability, accepted, changed bool
	}{
		{
			"unfiltered list",
			expectation{kind: requestList, subscription: nil, filters: false},
			true,
			false,
			false,
			true,
			true,
		},
		{
			"filtered subscribe",
			expectation{kind: requestSubscribe, subscription: &sub, filters: true},
			true,
			false,
			true,
			true,
			true,
		},
		{
			"capability probe",
			expectation{kind: requestList, subscription: nil, filters: true},
			true,
			false,
			true,
			true,
			false,
		},
		{
			"unregistered reply",
			expectation{kind: requestList, subscription: nil, filters: false},
			false,
			false,
			false,
			true,
			false,
		},
		{
			"replay reply",
			expectation{kind: requestSubscribe, subscription: &sub, filters: true},
			true,
			true,
			true,
			true,
			false,
		},
		{
			"invalid capability",
			expectation{kind: requestSubscribe, subscription: &sub, filters: true},
			true,
			false,
			false,
			false,
			false,
		},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			client := New(quiet())
			client.replaceMirror([]protocol.Subscription{old})
			client.replaying.Store(test.replaying)

			if test.registered {
				client.register("reply", newSignal[reply](), test.expected)
			}

			got := client.handle(
				t.Context(),
				protocol.Subscriptions{
					ID:                  "reply",
					Subscriptions:       []protocol.Subscription{sub},
					SubscriptionFilters: test.capability,
				},
			)
			if got != test.accepted {
				t.Fatalf("accepted = %v", got)
			}

			want := old
			if test.changed {
				want = sub
			}

			if subs := client.snapshot(); !sameSubscriptions(subs, want) {
				t.Fatalf("mirror = %+v", subs)
			}
		})
	}
}

func TestIncompatibleSubscribeStopsRun(t *testing.T) {
	t.Parallel()
	relay := newFakeRelay(t)
	relay.setIntercept(func(_ int, req frame) (string, bool) {
		if req.Type == typeSubscribe {
			return `{"type":"subscriptions","id":"` + req.ID + `","subscriptions":[]}`, true
		}

		return "", false
	})

	opts := quiet()
	opts.Dial = relay.dial
	client := New(opts)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	finished := make(chan error, 1)
	go func() { finished <- client.Run(ctx) }()

	awaitConnected(t, client)

	_, err := client.Subscribe(t.Context(), filteredSub())
	if !errors.Is(err, ErrRelayTooOld) {
		t.Fatalf("subscribe = %v", err)
	}

	err = receive(t, finished, "incompatible Run exit")
	if err != nil {
		t.Fatal(err)
	}

	if relay.dials.Load() != 1 {
		t.Fatal("retried incompatible relay")
	}
}

func TestProbeTimeoutClosesConnection(t *testing.T) {
	t.Parallel()
	relay := newFakeRelay(t)
	relay.setIntercept(func(_ int, req frame) (string, bool) { return "", req.SubscriptionFilters })

	opts := quiet()
	opts.RequestTimeout = 100 * time.Millisecond
	client, stop := relay.start(t, opts)
	awaitConnected(t, client)

	_, err := client.Subscribe(t.Context(), filteredSub())
	if !errors.Is(err, ErrNoAnswer) {
		t.Fatalf("probe = %v", err)
	}

	receive(t, relay.closed, "closed probe timeout connection")
	stop()

	for _, msg := range relay.received() {
		if msg.frame.Type == typeSubscribe {
			t.Fatal("sent subscribe without probe acknowledgement")
		}
	}
}

func TestStatus(t *testing.T) {
	t.Parallel()

	client := New(quiet())
	if connected, count, gated := client.Status(); gated != 0 || connected || count != 0 {
		t.Fatalf("initial status = %t, %d", connected, count)
	}

	client.replaceMirror([]protocol.Subscription{subA(), subB()})

	if connected, count, gated := client.Status(); gated != 0 || connected || count != 2 {
		t.Fatalf("offline mirror = %t, %d", connected, count)
	}

	client.markReady(&session{conn: nil, done: make(chan struct{})})

	if connected, count, gated := client.Status(); gated != 0 || !connected || count != 2 {
		t.Fatalf("connected mirror = %t, %d", connected, count)
	}

	client.markNotReady()

	if connected, count, gated := client.Status(); gated != 0 || connected || count != 2 {
		t.Fatalf("disconnected mirror = %t, %d", connected, count)
	}
}

func TestGatedEventOutcomes(t *testing.T) {
	t.Parallel()

	for _, reason := range []string{filterPendingReason, replayPendingReason, relayIncompatibleReason} {
		t.Run(reason, func(t *testing.T) {
			t.Parallel()

			var logs bytes.Buffer

			opts := quiet()
			opts.Logger = slog.New(slog.NewJSONHandler(&logs, nil))
			opts.OnEvent = func(context.Context, protocol.Event) { t.Error("gated event delivered") }
			client := New(opts)

			setEventGate(client, reason)

			repo := "o/r"

			event := protocol.Event{
				Provider:   providerGitHub,
				Event:      "issue_comment",
				Delivery:   "d1",
				Repository: &repo,
				Payload:    json.RawMessage(`{"action":"created","secret":"never log me"}`),
			}
			if !client.handle(t.Context(), event) {
				t.Fatal("event ended reader")
			}

			assertGatedLog(t, &logs, reason, repo)

			// The handler's slog writer serializes concurrent writes to this buffer.
			var workers sync.WaitGroup
			for range 31 {
				workers.Go(func() { client.handle(t.Context(), event) })
			}

			workers.Wait()

			_, _, gated := client.Status()
			if gated != 32 {
				t.Fatalf("gated count = %d", gated)
			}

			client.gated.Store(0)
			client.incompatible.Store(false)
			client.opts.OnEvent = func(context.Context, protocol.Event) {}
			client.handle(t.Context(), event)

			_, _, after := client.Status()
			if after != gated {
				t.Fatalf("forwarded event counted: %d", after)
			}
		})
	}
}

func assertGatedLog(t *testing.T, logs *bytes.Buffer, reason, repo string) {
	t.Helper()

	var line map[string]any

	err := json.Unmarshal(logs.Bytes(), &line)
	if err != nil {
		t.Fatal(err)
	}

	delete(line, "time")

	want := gatedLogLine("d1", providerGitHub, "issue_comment", reason)
	want["repository"] = repo
	want["action"] = "created"

	if !maps.Equal(line, want) {
		t.Fatalf("log = %v, want %v", line, want)
	}
}

func setEventGate(client *Client, reason string) {
	switch reason {
	case filterPendingReason:
		client.gated.Store(1)
	case replayPendingReason:
		client.gated.Store(1)
		client.replaying.Store(true)
	case relayIncompatibleReason:
		client.incompatible.Store(true)
	}
}

func TestEchoRoundTrip(t *testing.T) {
	t.Parallel()

	relay := newFakeRelay(t)
	got := make(chan protocol.Event, 1)
	opts := quiet()
	opts.OnEvent = func(_ context.Context, event protocol.Event) { got <- event }
	client, _ := relay.start(t, opts)
	awaitReady(t, client)
	client.replaceMirror([]protocol.Subscription{subA()})
	relay.setIntercept(func(_ int, req frame) (string, bool) {
		if req.Type != echoEvent {
			return "", false
		}

		if req.Nonce != "nonce_1-ABC" || req.ID == "" {
			t.Errorf("request = %+v", req)
		}

		relay.push(
			t,
			`{"type":"event","provider":"awrel","event":"echo","delivery":"nonce_1-ABC",`+
				`"payload":{"echo":"nonce_1-ABC","relay_received_at":"2026-11-10T00:00:00Z"}}`,
		)

		return `{"type":"echoed","id":"` + req.ID + `"}`, true
	})

	err := client.Echo(t.Context(), "nonce_1-ABC")
	if err != nil {
		t.Fatal(err)
	}

	select {
	case event := <-got:
		want := protocol.Event{
			Repository: nil, Provider: awrelProvider, Event: echoEvent, Delivery: "nonce_1-ABC",
			Payload: json.RawMessage(`{"echo":"nonce_1-ABC","relay_received_at":"2026-11-10T00:00:00Z"}`),
		}
		if !reflect.DeepEqual(event, want) {
			t.Fatalf("event = %+v, want %+v", event, want)
		}
	default:
		t.Fatal("echo returned before OnEvent")
	}

	if !reflect.DeepEqual(client.snapshot(), []protocol.Subscription{subA()}) {
		t.Fatal("echo changed mirror")
	}
}

func TestEchoErrors(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name        string
		code        string
		message     string
		unsupported bool
	}{
		{"new client old relay", "bad_message", "unknown message type", true},
		{"different code", "limit", "unknown message type", false},
		{"different message", "bad_message", "invalid nonce", false},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			relay := newFakeRelay(t)
			relay.setIntercept(func(_ int, req frame) (string, bool) {
				return fmt.Sprintf(
					`{"type":"error","id":%q,"code":%q,"message":%q}`,
					req.ID,
					test.code,
					test.message,
				), true
			})
			client, _ := relay.start(t, quiet())
			awaitReady(t, client)
			err := client.Echo(t.Context(), "n")
			assertEchoError(t, err, test.unsupported, test.code, test.message)

			if connected, _, _ := client.Status(); !connected {
				t.Fatal("echo error disconnected client")
			}
		})
	}
}

func TestEchoTimeout(t *testing.T) {
	t.Parallel()

	relay := newFakeRelay(t)
	relay.setIntercept(func(_ int, _ frame) (string, bool) { return "", true })

	opts := quiet()
	opts.RequestTimeout = 10 * tick
	client, _ := relay.start(t, opts)
	awaitReady(t, client)

	started := time.Now()
	err := client.Echo(t.Context(), "n")

	if !errors.Is(err, ErrNoAnswer) || time.Since(started) < opts.RequestTimeout {
		t.Fatalf("Echo = %v, elapsed %s", err, time.Since(started))
	}
}

func TestEchoNotConnected(t *testing.T) {
	t.Parallel()

	opts := quiet()
	opts.RequestTimeout = tick
	client := New(opts)
	err := client.Echo(t.Context(), "n")

	_, disconnected := errors.AsType[*NotConnectedError](err)
	if !disconnected {
		t.Fatalf("Echo = %v", err)
	}
}

func assertEchoError(t *testing.T, err error, unsupported bool, code, message string) {
	t.Helper()

	if unsupported {
		if !errors.Is(err, ErrEchoUnsupported) {
			t.Fatalf("Echo = %v", err)
		}

		return
	}

	rejected, ok := errors.AsType[*protocol.Error](err)
	if !ok || rejected.Code != code || rejected.Message != message {
		t.Fatalf("Echo = %v", err)
	}
}

func TestGatedAwrelEventsLogWithoutCounting(t *testing.T) {
	t.Parallel()

	for _, reason := range []string{filterPendingReason, replayPendingReason, relayIncompatibleReason} {
		for _, name := range []string{echoEvent, "self_test", "future_test"} {
			var logs bytes.Buffer

			opts := quiet()
			opts.Logger = slog.New(slog.NewJSONHandler(&logs, nil))
			opts.OnEvent = func(context.Context, protocol.Event) { t.Error("gated event delivered") }
			client := New(opts)
			setEventGate(client, reason)
			client.gatedEvents.Store(7)

			event := protocol.Event{
				Provider: awrelProvider, Event: name, Delivery: "d1", Repository: nil, Payload: json.RawMessage(`{}`),
			}
			if !client.handle(t.Context(), event) {
				t.Fatal("event ended reader")
			}

			_, _, gated := client.Status()
			if gated != 7 {
				t.Fatalf("%s %s gated count = %d", name, reason, gated)
			}

			var line map[string]any

			err := json.Unmarshal(logs.Bytes(), &line)
			if err != nil {
				t.Fatal(err)
			}

			delete(line, "time")

			want := gatedLogLine("d1", awrelProvider, name, reason)
			if !maps.Equal(line, want) {
				t.Fatalf("log = %v, want %v", line, want)
			}
		}
	}
}

func removalNotice() protocol.Event {
	return protocol.Event{
		Provider: awrelProvider, Event: noticeEvent, Delivery: "n1", Repository: nil,
		Payload: json.RawMessage(`{"code":"subscription_removed","reason":"rate_cap"}`),
	}
}

// TestNoticesPassPendingGates checks that a pending filter request or replay
// lets through the relay's notice and nothing else.
func TestNoticesPassPendingGates(t *testing.T) {
	t.Parallel()

	repo := "o/r"
	notice := removalNotice()
	others := []protocol.Event{
		{
			Provider:   providerGitHub,
			Event:      noticeEvent,
			Delivery:   "d1",
			Repository: &repo,
			Payload:    json.RawMessage(`{}`),
		},
		{Provider: awrelProvider, Event: echoEvent, Delivery: "d2", Repository: nil, Payload: json.RawMessage(`{}`)},
	}

	events := make([]protocol.Event, 0, len(others)+1)
	events = append(events, others...)
	events = append(events, notice)

	for _, reason := range []string{filterPendingReason, replayPendingReason} {
		var got []protocol.Event

		opts := quiet()
		opts.OnEvent = func(_ context.Context, event protocol.Event) { got = append(got, event) }
		client := New(opts)
		setEventGate(client, reason)

		for _, event := range events {
			if !client.handle(t.Context(), event) {
				t.Fatal("event ended reader")
			}
		}

		// Only the GitHub event counts: awrel's own events never do.
		_, _, gated := client.Status()
		if gated != 1 || !reflect.DeepEqual(got, []protocol.Event{notice}) {
			t.Fatalf("%s: delivered %+v, gated count = %d", reason, got, gated)
		}
	}
}

// TestIncompatibleRelayGatesNotices checks that an incompatible relay delivers
// no notice, with or without a filter request or replay pending.
func TestIncompatibleRelayGatesNotices(t *testing.T) {
	t.Parallel()

	for _, pending := range []string{"", filterPendingReason, replayPendingReason} {
		var logs bytes.Buffer

		opts := quiet()
		opts.Logger = slog.New(slog.NewJSONHandler(&logs, nil))
		opts.OnEvent = func(context.Context, protocol.Event) { t.Error("incompatible notice delivered") }
		client := New(opts)
		setEventGate(client, pending)
		setEventGate(client, relayIncompatibleReason)

		if !client.handle(t.Context(), removalNotice()) {
			t.Fatal("event ended reader")
		}

		var line map[string]any

		err := json.Unmarshal(logs.Bytes(), &line)
		if err != nil {
			t.Fatal(err)
		}

		delete(line, "time")

		want := gatedLogLine("n1", awrelProvider, noticeEvent, relayIncompatibleReason)
		if !maps.Equal(line, want) {
			t.Fatalf("pending %q: log = %v, want %v", pending, line, want)
		}
	}
}

func TestAwrelEventsForwardWithoutCounting(t *testing.T) {
	t.Parallel()

	for _, name := range []string{echoEvent, "self_test", noticeEvent} {
		var got protocol.Event

		opts := quiet()
		opts.OnEvent = func(_ context.Context, event protocol.Event) { got = event }
		client := New(opts)
		client.gatedEvents.Store(7)

		event := protocol.Event{
			Provider: awrelProvider, Event: name, Delivery: "d1", Repository: nil, Payload: json.RawMessage(`{}`),
		}
		if !client.handle(t.Context(), event) {
			t.Fatal("event ended reader")
		}

		_, _, gated := client.Status()
		if gated != 7 || !reflect.DeepEqual(got, event) {
			t.Fatalf("forwarded event = %+v, gated count = %d", got, gated)
		}
	}
}

// TestConnectionOutages steps retries explicitly; no wall-clock delay determines
// outage timestamps or how many failures happen before recovery.
func TestConnectionOutages(t *testing.T) {
	t.Parallel()

	relay := newFakeRelay(t)
	changes := &ledger[ConnectionChange]{items: nil, mu: sync.Mutex{}}
	logs := &bytes.Buffer{}
	base := time.Date(2026, time.November, 10, 12, 0, 0, 0, time.UTC)
	clockCalls := 0
	notified := make(chan struct{}, 8)
	opts := quiet()
	opts.Initial = []protocol.Subscription{subA()}
	opts.Logger = slog.New(slog.NewTextHandler(logs, nil))
	opts.Now = func() time.Time {
		at := base.Add(time.Duration(clockCalls) * time.Minute)
		clockCalls++

		return at
	}
	opts.OnConnection = func(_ context.Context, change ConnectionChange) {
		changes.add(change)

		notified <- struct{}{}
	}
	client := New(opts)
	client.opts.Dial = relay.dial
	retrying := make(chan struct{}, 16)
	resume := make(chan time.Time, 16)
	client.after = func(time.Duration) <-chan time.Time {
		retrying <- struct{}{}

		return resume
	}
	first := make(chan struct{})
	client.opts.OnRestored = func(context.Context, int) { close(first) }
	client, stop := relay.run(t, client)
	waitRetry(t, first)

	assertConnectionChanges(t, changes, nil)

	want := make([]ConnectionChange, 0, 4)

	for outage := range 2 {
		relay.failDial.Store(3)
		relay.drop()
		waitRetry(t, retrying)

		wantDown := ConnectionChange{
			Up: false, Since: base.Add(time.Duration(outage*2) * time.Minute),
			At: base.Add(time.Duration(outage*2) * time.Minute),
		}
		want = append(want, wantDown)
		assertConnectionChanges(t, changes, want)

		failReconnects(t, relay, retrying, resume, base)
		assertConnectionChanges(t, changes, want)

		relay.setIntercept(nil)

		resume <- base

		waitRetry(t, notified)
		waitRetry(t, notified)

		if currentSession(client) == nil {
			t.Fatal("recovery callback before ready")
		}

		want = append(want, ConnectionChange{Up: true, Since: wantDown.Since, At: wantDown.At.Add(time.Minute)})
		assertConnectionChanges(t, changes, want)
	}

	stop()

	assertCompletedOutages(t, changes, logs, clockCalls)
}

func waitRetry(t *testing.T, retrying <-chan struct{}) {
	t.Helper()

	select {
	case <-retrying:
	case <-time.After(waitLimit):
		t.Fatal("no retry")
	}
}

func TestRecoveryAnnouncesOnceAndShutdownIsSilent(t *testing.T) {
	t.Parallel()

	changes := &ledger[ConnectionChange]{items: nil, mu: sync.Mutex{}}
	since := time.Date(2026, time.November, 10, 12, 0, 0, 0, time.UTC)
	recovered := since.Add(time.Minute)
	clockCalls := 0
	opts := quiet()
	opts.OnConnection = func(_ context.Context, change ConnectionChange) { changes.add(change) }
	opts.Now = func() time.Time {
		clockCalls++

		return recovered
	}
	client := New(opts)
	client.outage = &ConnectionChange{Up: false, Since: since, At: since}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	client.connectionRestored(ctx)
	assertConnectionChanges(t, changes, nil)
	client.connectionRestored(t.Context())
	client.connectionRestored(t.Context())
	assertConnectionChanges(t, changes, []ConnectionChange{{Up: true, Since: since, At: recovered}})

	if clockCalls != 1 {
		t.Errorf("clock called %d times, want once", clockCalls)
	}
}

func assertConnectionChanges(t *testing.T, changes *ledger[ConnectionChange], want []ConnectionChange) {
	t.Helper()

	if got := changes.seen(); !slices.Equal(got, want) {
		t.Fatalf("changes = %+v, want %+v", got, want)
	}
}

// failReconnects steps three refused dials and a failed replay.
func failReconnects(t *testing.T, relay *fakeRelay, retrying <-chan struct{}, resume chan<- time.Time, base time.Time) {
	t.Helper()

	for range 3 {
		resume <- base

		waitRetry(t, retrying)
	}

	// Abort a replay by ending its connection before it answers.
	relay.setIntercept(func(_ int, _ frame) (string, bool) {
		relay.drop()

		return "", true
	})

	resume <- base

	waitRetry(t, retrying)
}

func TestInitialReplayFailuresAndShutdownAreSilent(t *testing.T) {
	t.Parallel()

	relay := newFakeRelay(t)
	relay.failDial.Store(2)
	relay.setIntercept(func(number int, _ frame) (string, bool) {
		if number < 3 {
			relay.drop()

			return "", true
		}

		return "", false
	})

	ready := make(chan struct{})
	opts := quiet()
	opts.Initial = []protocol.Subscription{subA()}
	opts.Dial = relay.dial
	opts.OnRestored = func(context.Context, int) { close(ready) }
	opts.OnConnection = func(_ context.Context, change ConnectionChange) {
		t.Errorf("initial failures or shutdown reported %+v", change)
	}
	client := New(opts)
	client.after = immediately(make(chan time.Duration, 16))
	_, stop := relay.run(t, client)
	waitRetry(t, ready)
	stop()
}

func assertCompletedOutages(t *testing.T, changes *ledger[ConnectionChange], logs *bytes.Buffer, clockCalls int) {
	t.Helper()

	if got := changes.seen(); len(got) != 4 {
		t.Fatalf("shutdown reported %v", got)
	}

	if clockCalls != 4 {
		t.Errorf("clock called %d times, want 4", clockCalls)
	}

	for _, want := range []string{
		"level=WARN msg=\"relay connection lost\"", "level=INFO msg=\"relay connection restored\"",
		"since=2026-11-10T12:00:00.000Z down_for=0s", "since=2026-11-10T12:00:00.000Z down_for=1m0s",
	} {
		if !strings.Contains(logs.String(), want) {
			t.Errorf("logs lack %q:\n%s", want, logs)
		}
	}
}

// gatedLogLine is the log line the client writes for an event it gates.
func gatedLogLine(delivery, provider, event, reason string) map[string]any {
	return map[string]any{
		"level": "INFO", "msg": eventKey, "outcome": "gated", "delivery": delivery,
		"provider": provider, eventKey: event, "reason": reason,
	}
}
