// Package ledger is a small double-entry ledger on top of Postgres.
//
// Instead of a `balance` column that we read, change and write back (which
// needs locks and drifts when a crash splits two updates), we only ever
// APPEND rows that describe movements of money. A balance is the sum of those
// rows, so it is always consistent with the history.
//
// Three guarantees, from weakest to strongest:
//
//  1. Post checks the legs in Go before touching the database.
//  2. A deferred trigger re-checks every transaction at COMMIT, so even a
//     hand-written INSERT cannot leave the books unbalanced.
//  3. idempotency_key is UNIQUE, so the same business event (for example
//     "settle payment X") can be posted at most once, no matter how many
//     times a retry calls Post.
package ledger

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/shopspring/decimal"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// ErrInvalidPostings means the legs break a ledger rule (see Validate).
var ErrInvalidPostings = errors.New("invalid ledger postings")

// Posting is one leg of a transaction. Positive Amount = debit (money comes
// into this account from the ledger's point of view), negative = credit.
type Posting struct {
	Account  string
	Amount   decimal.Decimal
	Currency string
}

type transactionModel struct {
	ID             uuid.UUID `gorm:"type:uuid;primaryKey"`
	IdempotencyKey string    `gorm:"not null"`
	Description    string    `gorm:"not null"`
	CreatedAt      time.Time `gorm:"not null"`
}

func (transactionModel) TableName() string { return "ledger_transactions" }

type entryModel struct {
	ID            int64           `gorm:"primaryKey"`
	TransactionID uuid.UUID       `gorm:"type:uuid;not null"`
	Account       string          `gorm:"not null"`
	Amount        decimal.Decimal `gorm:"type:numeric(14,2);not null"`
	Currency      string          `gorm:"not null"`
	CreatedAt     time.Time       `gorm:"not null"`
}

func (entryModel) TableName() string { return "ledger_entries" }

// Validate checks the rules every transaction must follow:
// at least two legs, every leg has an account, a non-zero amount with at most
// two decimal places, one shared currency, and the amounts sum to zero.
func Validate(postings []Posting) error {
	if len(postings) < 2 {
		return fmt.Errorf("need at least 2 legs, got %d: %w", len(postings), ErrInvalidPostings)
	}
	currency := postings[0].Currency
	if len(currency) != 3 {
		return fmt.Errorf("currency %q is not a 3-letter code: %w", currency, ErrInvalidPostings)
	}
	sum := decimal.Zero
	for i, p := range postings {
		if strings.TrimSpace(p.Account) == "" {
			return fmt.Errorf("leg %d has no account: %w", i, ErrInvalidPostings)
		}
		if p.Amount.IsZero() {
			return fmt.Errorf("leg %d (%s) has a zero amount: %w", i, p.Account, ErrInvalidPostings)
		}
		if p.Amount.Exponent() < -2 && !p.Amount.Equal(p.Amount.Round(2)) {
			return fmt.Errorf("leg %d (%s) has more than 2 decimals: %w", i, p.Account, ErrInvalidPostings)
		}
		if p.Currency != currency {
			return fmt.Errorf("leg %d mixes %s with %s: %w", i, p.Currency, currency, ErrInvalidPostings)
		}
		sum = sum.Add(p.Amount)
	}
	if !sum.IsZero() {
		return fmt.Errorf("legs sum to %s, must be 0: %w", sum.String(), ErrInvalidPostings)
	}
	return nil
}

// Post writes one balanced transaction. Pass the *gorm.DB of an open DB
// transaction to make the posting part of a bigger atomic change (the webhook
// handler does this); GORM turns the inner Transaction into a SAVEPOINT.
//
// posted is false when idempotencyKey was already used. Callers treat that as
// success: the money moved exactly once, earlier.
func Post(ctx context.Context, db *gorm.DB, idempotencyKey, description string, postings []Posting) (posted bool, err error) {
	if strings.TrimSpace(idempotencyKey) == "" {
		return false, fmt.Errorf("empty idempotency key: %w", ErrInvalidPostings)
	}
	if err := Validate(postings); err != nil {
		return false, err
	}

	now := time.Now().UTC()
	txn := transactionModel{
		ID:             uuid.New(),
		IdempotencyKey: idempotencyKey,
		Description:    description,
		CreatedAt:      now,
	}

	err = db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		res := tx.Clauses(clause.OnConflict{
			Columns:   []clause.Column{{Name: "idempotency_key"}},
			DoNothing: true,
		}).Create(&txn)
		if res.Error != nil {
			return fmt.Errorf("insert ledger transaction: %w", res.Error)
		}
		if res.RowsAffected == 0 {
			return nil // already posted: exactly-once by construction
		}

		entries := make([]entryModel, 0, len(postings))
		for _, p := range postings {
			entries = append(entries, entryModel{
				TransactionID: txn.ID,
				Account:       p.Account,
				Amount:        p.Amount,
				Currency:      p.Currency,
				CreatedAt:     now,
			})
		}
		if err := tx.Create(&entries).Error; err != nil {
			return fmt.Errorf("insert ledger entries: %w", err)
		}
		posted = true
		return nil
	})
	if err != nil {
		return false, fmt.Errorf("post ledger transaction %s: %w", idempotencyKey, err)
	}
	return posted, nil
}

// Balance is the sum of every leg ever posted to account in currency.
// There is no stored balance to disagree with: this query IS the balance.
func Balance(ctx context.Context, db *gorm.DB, account, currency string) (decimal.Decimal, error) {
	var total decimal.NullDecimal
	err := db.WithContext(ctx).
		Model(&entryModel{}).
		Select("SUM(amount)").
		Where("account = ? AND currency = ?", account, currency).
		Scan(&total).Error
	if err != nil {
		return decimal.Zero, fmt.Errorf("sum ledger account %s: %w", account, err)
	}
	if !total.Valid {
		return decimal.Zero, nil
	}
	return total.Decimal, nil
}

// AccountBalance is one row of Balances.
type AccountBalance struct {
	Account  string          `json:"account"`
	Currency string          `json:"currency"`
	Balance  decimal.Decimal `json:"balance"`
}

// Balances returns every account's balance.
func Balances(ctx context.Context, db *gorm.DB) ([]AccountBalance, error) {
	var rows []AccountBalance
	err := db.WithContext(ctx).Raw(`
		SELECT account, currency, SUM(amount) AS balance
		  FROM ledger_entries
		 GROUP BY account, currency
		 ORDER BY account, currency`).Scan(&rows).Error
	if err != nil {
		return nil, fmt.Errorf("list ledger balances: %w", err)
	}
	return rows, nil
}

// Violation is one broken invariant found by Verify.
type Violation struct {
	Check  string `json:"check"`
	Detail string `json:"detail"`
}

// Verify re-checks the invariants over the whole ledger. With the triggers in
// place it should always return an empty list; it exists so we can PROVE that
// (GET /ledger/verify, the chaos harness and the property test all call it).
//
//	I1: every transaction's legs sum to zero.
//	I2: every transaction has at least two legs.
//	I3: for each currency, all legs in the whole ledger sum to zero
//	    (follows from I1, checked independently as a second opinion).
func Verify(ctx context.Context, db *gorm.DB) ([]Violation, error) {
	violations := []Violation{}

	type unbalanced struct {
		TransactionID string
		Total         decimal.Decimal
	}
	var rows []unbalanced
	if err := db.WithContext(ctx).Raw(`
		SELECT transaction_id, SUM(amount) AS total
		  FROM ledger_entries
		 GROUP BY transaction_id
		HAVING SUM(amount) <> 0`).Scan(&rows).Error; err != nil {
		return nil, fmt.Errorf("verify I1: %w", err)
	}
	for _, r := range rows {
		violations = append(violations, Violation{
			Check:  "I1_transaction_balanced",
			Detail: fmt.Sprintf("transaction %s sums to %s", r.TransactionID, r.Total.String()),
		})
	}

	var thin []string
	if err := db.WithContext(ctx).Raw(`
		SELECT t.id::text
		  FROM ledger_transactions t
		  LEFT JOIN ledger_entries e ON e.transaction_id = t.id
		 GROUP BY t.id
		HAVING COUNT(e.id) < 2`).Scan(&thin).Error; err != nil {
		return nil, fmt.Errorf("verify I2: %w", err)
	}
	for _, id := range thin {
		violations = append(violations, Violation{
			Check:  "I2_transaction_has_two_legs",
			Detail: fmt.Sprintf("transaction %s has fewer than 2 legs", id),
		})
	}

	type perCurrency struct {
		Currency string
		Total    decimal.Decimal
	}
	var totals []perCurrency
	if err := db.WithContext(ctx).Raw(`
		SELECT currency, SUM(amount) AS total
		  FROM ledger_entries
		 GROUP BY currency
		HAVING SUM(amount) <> 0`).Scan(&totals).Error; err != nil {
		return nil, fmt.Errorf("verify I3: %w", err)
	}
	for _, r := range totals {
		violations = append(violations, Violation{
			Check:  "I3_currency_zero_sum",
			Detail: fmt.Sprintf("all %s legs sum to %s", r.Currency, r.Total.String()),
		})
	}
	return violations, nil
}

// CountByKey returns how many transactions use idempotencyKey (0 or 1, the
// UNIQUE constraint makes anything else impossible). Used by tests and the
// chaos harness.
func CountByKey(ctx context.Context, db *gorm.DB, idempotencyKey string) (int64, error) {
	var n int64
	err := db.WithContext(ctx).Model(&transactionModel{}).
		Where("idempotency_key = ?", idempotencyKey).Count(&n).Error
	return n, err
}
