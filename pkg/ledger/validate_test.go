package ledger

import (
	"errors"
	"testing"

	"github.com/shopspring/decimal"
)

func d(s string) decimal.Decimal { return decimal.RequireFromString(s) }

func TestValidate(t *testing.T) {
	cases := []struct {
		name     string
		postings []Posting
		ok       bool
	}{
		{"balanced settle", []Posting{
			{"gateway:razorpay:receivable", d("500.00"), "INR"},
			{"merchant:payable", d("-490.00"), "INR"},
			{"platform:fees", d("-10.00"), "INR"},
		}, true},
		{"only one leg", []Posting{{"a", d("1"), "INR"}}, false},
		{"does not sum to zero", []Posting{
			{"a", d("500"), "INR"},
			{"b", d("-499.99"), "INR"},
		}, false},
		{"mixed currency", []Posting{
			{"a", d("5"), "INR"},
			{"b", d("-5"), "USD"},
		}, false},
		{"zero leg", []Posting{
			{"a", d("5"), "INR"},
			{"b", d("-5"), "INR"},
			{"c", d("0"), "INR"},
		}, false},
		{"empty account", []Posting{
			{"", d("5"), "INR"},
			{"b", d("-5"), "INR"},
		}, false},
		{"three decimals", []Posting{
			{"a", d("5.001"), "INR"},
			{"b", d("-5.001"), "INR"},
		}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := Validate(tc.postings)
			if tc.ok && err != nil {
				t.Fatalf("expected valid, got %v", err)
			}
			if !tc.ok && !errors.Is(err, ErrInvalidPostings) {
				t.Fatalf("expected ErrInvalidPostings, got %v", err)
			}
		})
	}
}
