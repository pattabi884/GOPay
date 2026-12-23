DROP INDEX IF EXISTS idx_payments_razorpay_order_id;
ALTER TABLE payments DROP COLUMN IF EXISTS razorpay_order_id;
