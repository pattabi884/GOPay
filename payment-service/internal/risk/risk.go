// Package risk scores a payment with a few plain, deterministic rules.
//
// The rules only FLAG a payment (store a score and reasons); they never block
// it. Deciding what to do with a flag is a business policy, and keeping the
// mechanism (scoring) separate from the policy (blocking, manual review)
// means each can change without touching the other.
//
// Why rules instead of machine learning? Every flag can be explained in one
// sentence ("4 payments in 10 minutes"), tested with a table of inputs, and
// tuned by changing a number. In a money system that is worth more than a
// clever score nobody can explain.
package risk

import (
	"fmt"
	"time"

	"github.com/shopspring/decimal"
)

// Profile is what we know about the customer BEFORE this payment.
// The repository fills it from the payments table.
type Profile struct {
	PriorPayments      int             // all earlier payments
	RecentPayments     int             // earlier payments in the last VelocityWindow
	MeanAmount         decimal.Decimal // average of earlier amounts
	StdDevAmount       decimal.Decimal // population standard deviation of earlier amounts
	HasAmountStatistic bool            // false when there is no history
}

// Reason is one rule that fired.
type Reason struct {
	Code   string `json:"code"`
	Points int    `json:"points"`
	Detail string `json:"detail"`
}

// Assessment is the result. Flagged = Score >= FlagThreshold.
type Assessment struct {
	Score   int      `json:"score"`
	Flagged bool     `json:"flagged"`
	Reasons []Reason `json:"reasons"`
}

// The knobs. Exported so the guide and tests can refer to them by name.
var (
	VelocityWindow    = 10 * time.Minute
	VelocityLimit     = 3 // this many earlier payments inside the window fires the rule
	NewCustomerHigh   = decimal.NewFromInt(10_000)
	SpikeZScore       = decimal.NewFromInt(3)
	SpikeMinHistory   = 3
	OddHoursAmountMin = decimal.NewFromInt(5_000)
	FlagThreshold     = 50
	// IST is used for the odd-hours rule because the customers are in India.
	IST = time.FixedZone("IST", 5*60*60+30*60)
)

const (
	CodeVelocity          = "VELOCITY"
	CodeNewCustomerHigh   = "NEW_CUSTOMER_HIGH_AMOUNT"
	CodeAmountSpike       = "AMOUNT_SPIKE"
	CodeOddHoursHighValue = "ODD_HOURS_HIGH_VALUE"
)

// Assess applies every rule. It is a pure function: same inputs, same answer.
func Assess(p Profile, amount decimal.Decimal, at time.Time) Assessment {
	a := Assessment{Reasons: []Reason{}}
	add := func(code string, points int, detail string) {
		a.Score += points
		a.Reasons = append(a.Reasons, Reason{Code: code, Points: points, Detail: detail})
	}

	if p.RecentPayments >= VelocityLimit {
		add(CodeVelocity, 40, fmt.Sprintf("%d earlier payments in the last %s", p.RecentPayments, VelocityWindow))
	}

	if p.PriorPayments == 0 && amount.GreaterThanOrEqual(NewCustomerHigh) {
		add(CodeNewCustomerHigh, 30, fmt.Sprintf("first payment is %s, at or above %s", amount.StringFixed(2), NewCustomerHigh.String()))
	}

	if p.PriorPayments >= SpikeMinHistory && p.HasAmountStatistic {
		if p.StdDevAmount.IsPositive() {
			z := amount.Sub(p.MeanAmount).Div(p.StdDevAmount)
			if z.GreaterThanOrEqual(SpikeZScore) {
				add(CodeAmountSpike, 30, fmt.Sprintf("amount is %s standard deviations above this customer's average of %s",
					z.StringFixed(1), p.MeanAmount.StringFixed(2)))
			}
		} else if p.MeanAmount.IsPositive() && amount.GreaterThan(p.MeanAmount.Mul(decimal.NewFromInt(3))) {
			// Every earlier payment was the same amount (stddev 0): fall
			// back to "more than 3x the usual".
			add(CodeAmountSpike, 30, fmt.Sprintf("amount is over 3x this customer's usual %s", p.MeanAmount.StringFixed(2)))
		}
	}

	hour := at.In(IST).Hour()
	if hour < 5 && amount.GreaterThanOrEqual(OddHoursAmountMin) {
		add(CodeOddHoursHighValue, 20, fmt.Sprintf("%s at %02d:%02d IST", amount.StringFixed(2), hour, at.In(IST).Minute()))
	}

	a.Flagged = a.Score >= FlagThreshold
	return a
}
