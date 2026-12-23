// Package accounting decides WHICH ledger legs a business event produces.
// pkg/ledger decides HOW they are stored safely. Keeping the chart of
// accounts here, in the payment service, keeps the ledger package generic.
package accounting

import (
	"github.com/google/uuid"
	"github.com/shopspring/decimal"

	"gopay/pkg/ledger"
)

// The chart of accounts. GOPay has one merchant (the shop selling the
// products), so there is a single merchant account.
const (
	// Razorpay collected the customer's money and owes it to us.
	AccountGatewayReceivable = "gateway:razorpay:receivable"
	// We owe this to the merchant (their sale minus our fee).
	AccountMerchantPayable = "merchant:payable"
	// Our revenue.
	AccountPlatformFees = "platform:fees"
)

// SettleKey is the idempotency key for settling one payment. Because the
// ledger's idempotency_key column is UNIQUE, a payment can be settled once.
func SettleKey(paymentID uuid.UUID) string { return "settle:" + paymentID.String() }

// Fee is amount * feeBps / 10000, rounded to paise. 200 bps = 2%.
func Fee(amount decimal.Decimal, feeBps int64) decimal.Decimal {
	return amount.Mul(decimal.NewFromInt(feeBps)).Div(decimal.NewFromInt(10_000)).Round(2)
}

// SettlementPostings: a ₹500.00 payment with a 2% fee becomes
//
//	gateway:razorpay:receivable  +500.00   Razorpay owes us the full amount
//	merchant:payable             -490.00   we owe the merchant the rest
//	platform:fees                 -10.00   we keep the fee
//	                             -------
//	                                0.00
//
// The merchant's share is computed as amount - fee (not amount * 0.98) so
// rounding can never make the legs miss zero by a paisa.
func SettlementPostings(amount decimal.Decimal, currency string, feeBps int64) []ledger.Posting {
	fee := Fee(amount, feeBps)
	postings := []ledger.Posting{
		{Account: AccountGatewayReceivable, Amount: amount, Currency: currency},
	}
	// A leg of 0.00 is not allowed (it moves nothing), so skip empty ones.
	if merchant := amount.Sub(fee); !merchant.IsZero() {
		postings = append(postings, ledger.Posting{Account: AccountMerchantPayable, Amount: merchant.Neg(), Currency: currency})
	}
	if !fee.IsZero() {
		postings = append(postings, ledger.Posting{Account: AccountPlatformFees, Amount: fee.Neg(), Currency: currency})
	}
	return postings
}
