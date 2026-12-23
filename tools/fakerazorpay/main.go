// Command fakerazorpay is a tiny stand-in for Razorpay, for local runs and the
// chaos harness. It never talks to the real Razorpay.
//
// It does the two things payment-service relies on:
//
//  1. POST /v1/orders creates an "order" and returns an id, like Razorpay's
//     Orders API (same JSON shape, amount in paise, basic auth required).
//  2. POST /dev/orders/{id}/pay pretends a customer paid (or failed to pay)
//     and sends a SIGNED webhook to payment-service, retrying until it gets
//     a 2xx, the way Razorpay retries webhooks.
//
// Run it:
//
//	RAZORPAY_WEBHOOK_SECRET=dev_webhook_secret go run ./tools/fakerazorpay
package main

import (
	"bytes"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"
)

type order struct {
	ID         string     `json:"id"`
	Entity     string     `json:"entity"`
	Amount     int64      `json:"amount"`
	Currency   string     `json:"currency"`
	Receipt    string     `json:"receipt"`
	Status     string     `json:"status"`
	CreatedAt  int64      `json:"created_at"`
	Deliveries []delivery `json:"webhook_deliveries"`
}

type delivery struct {
	EventID    string `json:"event_id"`
	Event      string `json:"event"`
	Attempts   int    `json:"attempts"`
	LastStatus int    `json:"last_status"`
	Done       bool   `json:"done"`
}

type server struct {
	mu            sync.Mutex
	orders        map[string]*order
	webhookURL    string
	webhookSecret string
	maxAttempts   int
	retryEvery    time.Duration
	client        *http.Client
	log           *slog.Logger
}

func main() {
	log := slog.New(slog.NewTextHandler(os.Stdout, nil)).With(slog.String("service", "fake-razorpay"))
	s := &server{
		orders:        map[string]*order{},
		webhookURL:    env("WEBHOOK_URL", "http://127.0.0.1:8082/webhooks/razorpay"),
		webhookSecret: env("RAZORPAY_WEBHOOK_SECRET", "dev_webhook_secret"),
		maxAttempts:   envInt("WEBHOOK_MAX_ATTEMPTS", 120),
		retryEvery:    time.Duration(envInt("WEBHOOK_RETRY_MS", 1000)) * time.Millisecond,
		client:        &http.Client{Timeout: 5 * time.Second},
		log:           log,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("POST /v1/orders", s.createOrder)
	mux.HandleFunc("POST /dev/orders/{id}/pay", s.pay)
	mux.HandleFunc("GET /dev/orders/{id}", s.getOrder)
	mux.HandleFunc("GET /dev/orders", s.listOrders)

	addr := env("FAKE_RAZORPAY_ADDR", ":9000")
	log.Info("fake razorpay listening", slog.String("addr", addr), slog.String("webhook_url", s.webhookURL))
	if err := http.ListenAndServe(addr, mux); err != nil {
		log.Error("listen", slog.String("error", err.Error()))
		os.Exit(1)
	}
}

func (s *server) createOrder(w http.ResponseWriter, r *http.Request) {
	if user, _, ok := r.BasicAuth(); !ok || user == "" {
		writeJSON(w, http.StatusUnauthorized, map[string]any{"error": map[string]string{"code": "BAD_REQUEST_ERROR", "description": "Authentication failed"}})
		return
	}
	var req struct {
		Amount   int64  `json:"amount"`
		Currency string `json:"currency"`
		Receipt  string `json:"receipt"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Amount <= 0 || len(req.Currency) != 3 {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": map[string]string{"code": "BAD_REQUEST_ERROR", "description": "amount and currency are required"}})
		return
	}
	o := &order{
		ID: "order_" + randomID(), Entity: "order", Amount: req.Amount, Currency: req.Currency,
		Receipt: req.Receipt, Status: "created", CreatedAt: time.Now().Unix(), Deliveries: []delivery{},
	}
	s.mu.Lock()
	s.orders[o.ID] = o
	s.mu.Unlock()
	s.log.Info("order created", slog.String("razorpay_order_id", o.ID), slog.Int64("amount_paise", o.Amount), slog.String("receipt", o.Receipt))
	writeJSON(w, http.StatusOK, o)
}

// pay body: {"outcome":"captured"|"failed","copies":1}
// copies > 1 sends the SAME event (same event id) several times, to show
// that payment-service processes it once.
func (s *server) pay(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	var req struct {
		Outcome string `json:"outcome"`
		Copies  int    `json:"copies"`
	}
	_ = json.NewDecoder(r.Body).Decode(&req)
	if req.Outcome == "" {
		req.Outcome = "captured"
	}
	if req.Copies <= 0 {
		req.Copies = 1
	}
	if req.Outcome != "captured" && req.Outcome != "failed" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "outcome must be captured or failed"})
		return
	}

	s.mu.Lock()
	o, ok := s.orders[id]
	if !ok {
		s.mu.Unlock()
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "no such order"})
		return
	}
	if req.Outcome == "captured" {
		o.Status = "paid"
	} else {
		o.Status = "attempted"
	}
	amount, currency := o.Amount, o.Currency
	s.mu.Unlock()

	eventID := "evt_" + randomID()
	eventName := "payment." + req.Outcome
	errorDescription := ""
	if req.Outcome == "failed" {
		errorDescription = "Payment was declined by the bank (fake)"
	}
	body, _ := json.Marshal(map[string]any{
		"entity":     "event",
		"event":      eventName,
		"created_at": time.Now().Unix(),
		"payload": map[string]any{
			"payment": map[string]any{
				"entity": map[string]any{
					"id":                "pay_" + randomID(),
					"order_id":          id,
					"amount":            amount,
					"currency":          currency,
					"status":            req.Outcome,
					"error_description": errorDescription,
				},
			},
		},
	})

	for i := 0; i < req.Copies; i++ {
		s.mu.Lock()
		o.Deliveries = append(o.Deliveries, delivery{EventID: eventID, Event: eventName})
		idx := len(o.Deliveries) - 1
		s.mu.Unlock()
		go s.deliver(o, idx, eventID, body)
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"event_id": eventID, "event": eventName, "copies": req.Copies})
}

// deliver POSTs the webhook until payment-service answers 2xx.
func (s *server) deliver(o *order, idx int, eventID string, body []byte) {
	signature := sign(s.webhookSecret, body)
	for attempt := 1; attempt <= s.maxAttempts; attempt++ {
		status := 0
		req, _ := http.NewRequest(http.MethodPost, s.webhookURL, bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Razorpay-Signature", signature)
		req.Header.Set("X-Razorpay-Event-Id", eventID)
		if resp, err := s.client.Do(req); err == nil {
			status = resp.StatusCode
			resp.Body.Close()
		}
		s.mu.Lock()
		o.Deliveries[idx].Attempts = attempt
		o.Deliveries[idx].LastStatus = status
		done := status >= 200 && status < 300
		o.Deliveries[idx].Done = done
		s.mu.Unlock()
		if done {
			s.log.Info("webhook delivered", slog.String("event_id", eventID), slog.Int("attempt", attempt), slog.Int("status", status))
			return
		}
		s.log.Warn("webhook not accepted, will retry", slog.String("event_id", eventID), slog.Int("attempt", attempt), slog.Int("status", status))
		time.Sleep(s.retryEvery)
	}
	s.log.Error("webhook gave up", slog.String("event_id", eventID))
}

func (s *server) getOrder(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	o, ok := s.orders[r.PathValue("id")]
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "no such order"})
		return
	}
	writeJSON(w, http.StatusOK, o)
}

// listOrders handles GET /dev/orders?receipt=<our order id>. The chaos
// harness uses it to count orphan Razorpay orders.
func (s *server) listOrders(w http.ResponseWriter, r *http.Request) {
	receipt := r.URL.Query().Get("receipt")
	s.mu.Lock()
	defer s.mu.Unlock()
	out := []*order{}
	for _, o := range s.orders {
		if receipt == "" || o.Receipt == receipt {
			out = append(out, o)
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"orders": out})
}

// sign is the same HMAC-SHA256-over-raw-body that Razorpay uses.
func sign(secret string, body []byte) string {
	h := hmac.New(sha256.New, []byte(secret))
	h.Write(body)
	return hex.EncodeToString(h.Sum(nil))
}

func randomID() string {
	b := make([]byte, 7)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envInt(key string, fallback int) int {
	if n, err := strconv.Atoi(os.Getenv(key)); err == nil {
		return n
	}
	return fallback
}
