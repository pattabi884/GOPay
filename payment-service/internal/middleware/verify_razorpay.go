package middleware

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"

	"github.com/gin-gonic/gin"
)

// Sign returns the hex HMAC-SHA256 of body with secret: exactly what
// Razorpay puts in X-Razorpay-Signature. Exported so tests and the fake
// Razorpay can produce valid signatures with the same code.
func Sign(secret string, body []byte) string {
	h := hmac.New(sha256.New, []byte(secret))
	_, _ = h.Write(body)
	return hex.EncodeToString(h.Sum(nil))
}

func VerifyRazorpay(secret string) gin.HandlerFunc {
	//this closure remebes the secret forever
	return func(c *gin.Context) {
		//read the sign for req header
		signature := c.GetHeader("X-Razorpay-Signature")
		if signature == "" {
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{
				"error": "missing razorpay signature",
			})
			return
		}

		// razorpay computes the signature over the request body, which is a stream of bytes
		body, err := io.ReadAll(c.Request.Body)
		if err != nil {
			c.AbortWithStatusJSON(http.StatusBadRequest, gin.H{
				"error": "invalid request body",
			})
			return
		}

		// HMAC over the RAW bytes, before anything parses them. Razorpay
		// signed these exact bytes; re-encoded JSON would not match.
		computedHex := Sign(secret, body)

		if !hmac.Equal(
			[]byte(signature),
			[]byte(computedHex),
		) {
			c.AbortWithStatusJSON(
				http.StatusUnauthorized,
				gin.H{
					"error": "invalid razorpay signature",
				},
			)
			return
		}

		// Restore the request body so downstream handlers can read it.
		c.Request.Body = io.NopCloser(bytes.NewBuffer(body))

		c.Next()
	}
}
