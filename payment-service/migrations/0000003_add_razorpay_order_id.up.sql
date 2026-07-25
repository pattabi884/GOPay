ALTER TABLE payments ADD COLUMN IF NOT EXISTS razorpay_order_id TEXT;

-- we use index here becasue adding a unique index handels the upcomming order to be unique checked as they will be indexxed and also the 
--allow the legacy payments to have emprty column without throwing a unique error 
CREATE UNIQUE INDEX IF NOT EXISTS idx_payments_razorpay_order_id
ON payments(razorpay_order_id)
WHERE razorpay_order_id IS NOT NULL;