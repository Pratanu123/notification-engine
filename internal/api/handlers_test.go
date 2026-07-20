package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Pratanu123/notification-engine/internal/api"
	"github.com/Pratanu123/notification-engine/internal/breaker"
	"github.com/Pratanu123/notification-engine/internal/model"
	"github.com/Pratanu123/notification-engine/internal/queue"
	"github.com/Pratanu123/notification-engine/internal/store"
	"github.com/Pratanu123/notification-engine/internal/vendors"
)

type fakeVendor struct{ name string }

func (f fakeVendor) Name() string { return f.name }
func (f fakeVendor) Send(ctx context.Context, msg vendors.Message) error { return nil }

type fakeRegistry struct{}

func (fakeRegistry) VendorsFor(channel string) ([]vendors.Vendor, error) {
	switch channel {
	case "sms":
		return []vendors.Vendor{fakeVendor{"MockSmsVendorA"}, fakeVendor{"MockSmsVendorB"}}, nil
	case "email":
		return []vendors.Vendor{fakeVendor{"MockEmailVendorA"}}, nil
	case "whatsapp":
		return []vendors.Vendor{fakeVendor{"MockWaVendorA"}}, nil
	default:
		return nil, errors.New("unsupported channel")
	}
}

func (fakeRegistry) SupportedChannels() []string {
	return []string{"sms", "email", "whatsapp"}
}

type recordingNotifier struct {
	mu        sync.Mutex
	dispatches atomic.Int32
	started   chan struct{}
	once      sync.Once
	store     *store.MemoryStore
	retries   *queue.MemoryQueue
}

func newRecordingNotifier(st *store.MemoryStore, retries *queue.MemoryQueue) *recordingNotifier {
	return &recordingNotifier{
		store:   st,
		retries: retries,
		started: make(chan struct{}),
	}
}

func (n *recordingNotifier) RunInitialDispatch(ctx context.Context, id string, channels []string, mode, to, message string) {
	n.dispatches.Add(1)
	n.once.Do(func() { close(n.started) })

	results := map[string]model.ChannelResult{}
	for _, ch := range channels {
		results[ch] = model.ChannelResult{
			Status:   model.StatusDelivered,
			Vendor:   "MockSmsVendorA",
			Attempts: []model.Attempt{{Vendor: "MockSmsVendorA", Success: true, At: time.Now().UTC()}},
		}
	}
	_ = n.store.SaveResults(ctx, id, model.StatusDelivered, results)
}

func (n *recordingNotifier) ReplayDLQ(ctx context.Context, dlqID string) (*model.DLQEntry, error) {
	entry, err := n.store.GetDLQ(ctx, dlqID)
	if err != nil {
		return nil, err
	}
	_ = n.retries.EnqueueImmediate(ctx, queue.Item{
		NotificationID: entry.NotificationID,
		Channel:        entry.Channel,
		To:             entry.Recipient,
		Message:        entry.Message,
		Mode:           entry.Mode,
		Attempt:        1,
		Attempts:       entry.Attempts,
	})
	_ = n.store.MarkDLQReplayed(ctx, dlqID)
	_ = n.store.SaveChannelResult(ctx, entry.NotificationID, entry.Channel, model.ChannelResult{
		Status:       model.StatusRetrying,
		Attempts:     entry.Attempts,
		InRetryQueue: true,
		InDLQ:        false,
	})
	entry.Replayed = true
	return entry, nil
}

func setupHandler(t *testing.T) (*api.Handler, *store.MemoryStore, *recordingNotifier, *breaker.Registry, *queue.MemoryQueue) {
	t.Helper()
	st := store.NewMemoryStore()
	retries := queue.NewMemoryQueue(queue.Config{Workers: 1, PollInterval: time.Millisecond, BaseDelay: time.Millisecond, MaxDelay: time.Millisecond})
	notifier := newRecordingNotifier(st, retries)
	breakers := breaker.NewRegistry(breaker.Config{FailureThreshold: 3, Cooldown: time.Minute}, nil)
	h := api.NewHandler(st, notifier, fakeRegistry{}, breakers, retries, model.ModeSequential, nil)
	return h, st, notifier, breakers, retries
}

func TestPostNotifyReturns202Immediately(t *testing.T) {
	h, _, notifier, _, _ := setupHandler(t)
	srv := httptest.NewServer(h.Routes())
	t.Cleanup(srv.Close)

	body := `{"channel":"sms","to":"+1555","message":"hello"}`
	start := time.Now()
	resp, err := http.Post(srv.URL+"/notify", "application/json", bytes.NewBufferString(body))
	require.NoError(t, err)
	defer resp.Body.Close()

	assert.Equal(t, http.StatusAccepted, resp.StatusCode)
	assert.Less(t, time.Since(start), 200*time.Millisecond, "must not block on full dispatch")

	var out model.NotifyResponse
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&out))
	assert.NotEmpty(t, out.ID)
	assert.Equal(t, model.StatusPending, out.OverallStatus)

	select {
	case <-notifier.started:
	case <-time.After(time.Second):
		t.Fatal("dispatch never started asynchronously")
	}
}

func TestGetNotifyPerChannelBreakdown(t *testing.T) {
	h, st, notifier, _, _ := setupHandler(t)
	srv := httptest.NewServer(h.Routes())
	t.Cleanup(srv.Close)

	resp, err := http.Post(srv.URL+"/notify", "application/json", bytes.NewBufferString(
		`{"channels":["sms","email"],"to":"+1","message":"hi"}`,
	))
	require.NoError(t, err)
	var created model.NotifyResponse
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&created))
	resp.Body.Close()

	<-notifier.started
	// Wait until SaveResults finishes.
	require.Eventually(t, func() bool {
		n, err := st.Get(context.Background(), created.ID)
		return err == nil && n.OverallStatus == model.StatusDelivered
	}, time.Second, 10*time.Millisecond)

	getResp, err := http.Get(srv.URL + "/notify/" + created.ID)
	require.NoError(t, err)
	defer getResp.Body.Close()
	assert.Equal(t, http.StatusOK, getResp.StatusCode)

	var got model.GetNotifyResponse
	require.NoError(t, json.NewDecoder(getResp.Body).Decode(&got))
	assert.Equal(t, created.ID, got.ID)
	require.Contains(t, got.Channels, "sms")
	require.Contains(t, got.Channels, "email")
	assert.Equal(t, model.StatusDelivered, got.Channels["sms"].Status)
	assert.Equal(t, model.StatusDelivered, got.Channels["email"].Status)
	assert.NotEmpty(t, got.Channels["sms"].Attempts)
}

func TestPostDLQReplayRequeues(t *testing.T) {
	h, st, _, _, retries := setupHandler(t)
	srv := httptest.NewServer(h.Routes())
	t.Cleanup(srv.Close)

	n := &model.Notification{
		ID: "notif-1", OverallStatus: model.StatusFailed, To: "+1", Message: "x", Mode: "sequential",
		RequestedChannels: []string{"sms"},
		Channels:          map[string]model.ChannelResult{"sms": {Status: model.StatusFailed, InDLQ: true}},
		CreatedAt:         time.Now().UTC(), UpdatedAt: time.Now().UTC(),
	}
	require.NoError(t, st.CreatePending(context.Background(), n))
	entry := &model.DLQEntry{
		ID: "dlq-1", NotificationID: "notif-1", Channel: "sms", Recipient: "+1",
		Message: "x", Mode: "sequential", FailureReason: "exhausted", Attempts: []model.Attempt{},
	}
	require.NoError(t, st.InsertDLQ(context.Background(), entry))

	resp, err := http.Post(srv.URL+"/dlq/dlq-1/replay", "application/json", nil)
	require.NoError(t, err)
	defer resp.Body.Close()
	assert.Equal(t, http.StatusAccepted, resp.StatusCode)

	var out map[string]any
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&out))
	assert.Equal(t, "requeued", out["status"])

	ok, err := retries.ContainsNotification(context.Background(), "notif-1", "sms")
	require.NoError(t, err)
	assert.True(t, ok)

	got, err := st.GetDLQ(context.Background(), "dlq-1")
	require.NoError(t, err)
	assert.True(t, got.Replayed)
}

func TestGetInternalBreakersReflectsState(t *testing.T) {
	h, _, _, breakers, _ := setupHandler(t)
	srv := httptest.NewServer(h.Routes())
	t.Cleanup(srv.Close)

	b := breakers.Get("MockSmsVendorA")
	require.True(t, b.Allow())
	b.RecordFailure()
	b.RecordFailure()
	b.RecordFailure()
	assert.Equal(t, breaker.Open, b.State())

	resp, err := http.Get(srv.URL + "/internal/breakers")
	require.NoError(t, err)
	defer resp.Body.Close()
	assert.Equal(t, http.StatusOK, resp.StatusCode)

	var out struct {
		Breakers []breaker.Snapshot `json:"breakers"`
	}
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&out))

	var found *breaker.Snapshot
	for i := range out.Breakers {
		if out.Breakers[i].Vendor == "MockSmsVendorA" {
			found = &out.Breakers[i]
			break
		}
	}
	require.NotNil(t, found)
	assert.Equal(t, "open", found.State)
	assert.Equal(t, int32(3), found.ConsecutiveFails)
}

func TestPostNotifyIdempotencyReturnsCached(t *testing.T) {
	h, _, notifier, _, _ := setupHandler(t)
	srv := httptest.NewServer(h.Routes())
	t.Cleanup(srv.Close)

	body := `{"channel":"sms","to":"+1","message":"hi","idempotency_key":"same-key"}`
	resp1, err := http.Post(srv.URL+"/notify", "application/json", bytes.NewBufferString(body))
	require.NoError(t, err)
	assert.Equal(t, http.StatusAccepted, resp1.StatusCode)
	var first model.NotifyResponse
	require.NoError(t, json.NewDecoder(resp1.Body).Decode(&first))
	resp1.Body.Close()
	<-notifier.started

	resp2, err := http.Post(srv.URL+"/notify", "application/json", bytes.NewBufferString(body))
	require.NoError(t, err)
	defer resp2.Body.Close()
	assert.Equal(t, http.StatusOK, resp2.StatusCode)
	var second model.NotifyResponse
	require.NoError(t, json.NewDecoder(resp2.Body).Decode(&second))
	assert.Equal(t, first.ID, second.ID)
	assert.Equal(t, int32(1), notifier.dispatches.Load(), "must not dispatch twice for same idempotency key")
}
