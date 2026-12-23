package risk

import (
	"testing"
	"time"

	"github.com/shopspring/decimal"
)

func d(s string) decimal.Decimal { return decimal.RequireFromString(s) }

// 14:00 IST, a normal afternoon.
var afternoon = time.Date(2026, 12, 23, 8, 30, 0, 0, time.UTC)

// 02:30 IST.
var night = time.Date(2026, 12, 22, 21, 0, 0, 0, time.UTC)

func codes(a Assessment) map[string]bool {
	m := map[string]bool{}
	for _, r := range a.Reasons {
		m[r.Code] = true
	}
	return m
}

func TestAssess(t *testing.T) {
	regular := Profile{PriorPayments: 10, MeanAmount: d("500"), StdDevAmount: d("50"), HasAmountStatistic: true}

	cases := []struct {
		name        string
		profile     Profile
		amount      string
		at          time.Time
		wantCodes   []string
		wantFlagged bool
	}{
		{"ordinary payment", regular, "520", afternoon, nil, false},
		{"brand new customer, small amount", Profile{}, "300", afternoon, nil, false},
		{"brand new customer, big amount", Profile{}, "15000", afternoon, []string{CodeNewCustomerHigh}, false},
		{"burst of payments", Profile{PriorPayments: 5, RecentPayments: 3, MeanAmount: d("500"), StdDevAmount: d("50"), HasAmountStatistic: true}, "500", afternoon, []string{CodeVelocity}, false},
		{"amount spike", regular, "800", afternoon, []string{CodeAmountSpike}, false}, // z = 6
		{"spike with flat history", Profile{PriorPayments: 4, MeanAmount: d("100"), StdDevAmount: d("0"), HasAmountStatistic: true}, "400", afternoon, []string{CodeAmountSpike}, false},
		{"night, high value", regular, "5200", night, []string{CodeAmountSpike, CodeOddHoursHighValue}, true},
		{"night, low value", regular, "500", night, nil, false},
		{"burst + spike = flagged", Profile{PriorPayments: 10, RecentPayments: 4, MeanAmount: d("500"), StdDevAmount: d("50"), HasAmountStatistic: true}, "900", afternoon, []string{CodeVelocity, CodeAmountSpike}, true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a := Assess(tc.profile, d(tc.amount), tc.at)
			got := codes(a)
			if len(got) != len(tc.wantCodes) {
				t.Fatalf("reasons = %+v, want codes %v", a.Reasons, tc.wantCodes)
			}
			for _, c := range tc.wantCodes {
				if !got[c] {
					t.Fatalf("missing %s in %+v", c, a.Reasons)
				}
			}
			if a.Flagged != tc.wantFlagged {
				t.Fatalf("flagged = %v (score %d), want %v", a.Flagged, a.Score, tc.wantFlagged)
			}
		})
	}
}
