-- Rule-based risk flags. A flag never blocks a payment (that would be a
-- policy decision); it records a score and the human-readable reasons.
ALTER TABLE payments ADD COLUMN IF NOT EXISTS risk_score INTEGER NOT NULL DEFAULT 0;
ALTER TABLE payments ADD COLUMN IF NOT EXISTS risk_flagged BOOLEAN NOT NULL DEFAULT FALSE;
ALTER TABLE payments ADD COLUMN IF NOT EXISTS risk_reasons JSONB NOT NULL DEFAULT '[]'::jsonb;

-- The risk rules ask "what did this customer pay before?".
CREATE INDEX IF NOT EXISTS idx_payments_customer_created ON payments (customer_id, created_at);
