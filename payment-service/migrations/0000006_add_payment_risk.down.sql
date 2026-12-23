DROP INDEX IF EXISTS idx_payments_customer_created;
ALTER TABLE payments DROP COLUMN IF EXISTS risk_reasons;
ALTER TABLE payments DROP COLUMN IF EXISTS risk_flagged;
ALTER TABLE payments DROP COLUMN IF EXISTS risk_score;
