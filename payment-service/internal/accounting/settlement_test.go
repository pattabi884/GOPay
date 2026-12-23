package accounting

import (
	"testing"

	"github.com/shopspring/decimal"

	"gopay/pkg/ledger"
)

func TestSettlementPostingsAlwaysBalance(t *testing.T) {
	// Awkward amounts on purpose: 2% of 0.01, 33.33, 99999.99 ...
	for _, amt := range []string{"0.01", "0.49", "1.00", "33.33", "500.00", "1234.57", "99999.99"} {
		for _, bps := range []int64{0, 1, 200, 333, 10000} {
			p := SettlementPostings(decimal.RequireFromString(amt), "INR", bps)
			if err := ledger.Validate(p); err != nil {
				t.Fatalf("amount %s, fee %d bps: %v (%+v)", amt, bps, err, p)
			}
		}
	}
}

func TestSettlementOf500AtTwoPercent(t *testing.T) {
	p := SettlementPostings(decimal.RequireFromString("500.00"), "INR", 200)
	want := map[string]string{
		AccountGatewayReceivable: "500",
		AccountMerchantPayable:   "-490",
		AccountPlatformFees:      "-10",
	}
	for _, leg := range p {
		if !leg.Amount.Equal(decimal.RequireFromString(want[leg.Account])) {
			t.Fatalf("%s = %s, want %s", leg.Account, leg.Amount, want[leg.Account])
		}
	}
}
