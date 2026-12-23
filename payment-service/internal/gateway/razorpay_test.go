package gateway

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/shopspring/decimal"
)

// A local HTTP server plays Razorpay, so the test never leaves the machine.
func TestCreateOrderSendsPaiseAndBasicAuth(t *testing.T) {
	var got struct {
		Amount   int64  `json:"amount"`
		Currency string `json:"currency"`
		Receipt  string `json:"receipt"`
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/orders" || r.Method != http.MethodPost {
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
		}
		user, pass, ok := r.BasicAuth()
		if !ok || user != "rzp_test_key" || pass != "key_secret" {
			t.Errorf("basic auth = %q/%q/%v", user, pass, ok)
		}
		_ = json.NewDecoder(r.Body).Decode(&got)
		w.Write([]byte(`{"id":"order_ABC123","status":"created","amount":50050,"entity":"order"}`))
	}))
	defer srv.Close()

	client := NewRazorpayClient(srv.URL, "rzp_test_key", "key_secret")
	res, err := client.CreateOrder(context.Background(), decimal.RequireFromString("500.50"), "INR", "order-uuid")
	if err != nil {
		t.Fatal(err)
	}
	if got.Amount != 50050 {
		t.Fatalf("sent amount %d paise, want 50050 (₹500.50)", got.Amount)
	}
	if got.Currency != "INR" || got.Receipt != "order-uuid" {
		t.Fatalf("sent %+v", got)
	}
	if res.ProviderOrderID != "order_ABC123" || res.Status != "created" {
		t.Fatalf("result = %+v", res)
	}
}

// err == nil from http.Client only means "we got an answer". A 401 is an
// answer too, and must become an error.
func TestCreateOrderTurnsNon200IntoError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		w.Write([]byte(`{"error":{"description":"Authentication failed"}}`))
	}))
	defer srv.Close()

	_, err := NewRazorpayClient(srv.URL, "bad", "bad").CreateOrder(context.Background(), decimal.NewFromInt(1), "INR", "r")
	if err == nil || !strings.Contains(err.Error(), "401") {
		t.Fatalf("err = %v, want a 401 error", err)
	}
}
