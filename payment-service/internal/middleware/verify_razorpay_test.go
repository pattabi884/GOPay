package middleware

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
)

const secret = "test_secret"
const body = `{"event":"payment.captured"}`

// Computed independently with:
//
//	printf '%s' '{"event":"payment.captured"}' | openssl dgst -sha256 -hmac test_secret
const opensslSignature = "7b4759e8bd54e78e807cd4f81e67b5a830c452a0d5ddee7c5cc53c1e25bcdaaa"

func TestSignMatchesOpenSSL(t *testing.T) {
	if got := Sign(secret, []byte(body)); got != opensslSignature {
		t.Fatalf("Sign = %s, want %s", got, opensslSignature)
	}
}

// newRouter puts the middleware in front of a handler that echoes the body,
// which also proves the middleware put the body back after reading it.
func newRouter() *gin.Engine {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.POST("/hook", VerifyRazorpay(secret), func(c *gin.Context) {
		b, _ := io.ReadAll(c.Request.Body)
		c.String(http.StatusOK, string(b))
	})
	return r
}

func send(t *testing.T, signature, payload string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/hook", strings.NewReader(payload))
	if signature != "" {
		req.Header.Set("X-Razorpay-Signature", signature)
	}
	w := httptest.NewRecorder()
	newRouter().ServeHTTP(w, req)
	return w
}

func TestValidSignaturePassesAndBodyIsRestored(t *testing.T) {
	w := send(t, opensslSignature, body)
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", w.Code)
	}
	if w.Body.String() != body {
		t.Fatalf("handler saw body %q, want %q (body not restored?)", w.Body.String(), body)
	}
}

func TestForgedSignatureIsRejected(t *testing.T) {
	if w := send(t, "deadbeef", body); w.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", w.Code)
	}
}

func TestMissingSignatureIsRejected(t *testing.T) {
	if w := send(t, "", body); w.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", w.Code)
	}
}

// One changed byte (here: an extra space) and the signature no longer
// matches. This is why the HMAC must be computed over the raw bytes.
func TestTamperedBodyIsRejected(t *testing.T) {
	if w := send(t, opensslSignature, `{"event": "payment.captured"}`); w.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", w.Code)
	}
}
