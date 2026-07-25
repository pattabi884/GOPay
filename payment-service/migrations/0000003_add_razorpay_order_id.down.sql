DROP INDEX IF NOT EXISTS idx_payments_razorpay_order_id;
ALTER TABLE payments DROP COLUMN IF NOT EXISTS razorpay_order_id;