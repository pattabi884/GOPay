-- Double-entry ledger.
--
-- A ledger_transaction is one money movement ("settle payment X").
-- It owns two or more ledger_entries ("legs"). Each leg moves a signed amount
-- in or out of an account: + is a debit, - is a credit.
--
-- The golden rule: the legs of every transaction add up to exactly zero.
-- Money is never created or destroyed, it only moves from one account to
-- another. Account balances are never stored: they are SUM(amount) over the
-- account's legs, so they cannot drift away from the history.

CREATE TABLE IF NOT EXISTS ledger_transactions (
    id              UUID PRIMARY KEY,
    -- One business event = one key, e.g. 'settle:<payment_id>'.
    -- UNIQUE makes double-posting impossible: the database rejects it.
    idempotency_key TEXT NOT NULL UNIQUE,
    description     TEXT NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS ledger_entries (
    id             BIGSERIAL PRIMARY KEY,
    transaction_id UUID NOT NULL REFERENCES ledger_transactions(id),
    account        TEXT NOT NULL,
    amount         NUMERIC(14,2) NOT NULL CHECK (amount <> 0),
    currency       CHAR(3) NOT NULL,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_ledger_entries_account ON ledger_entries (account, currency);
CREATE INDEX IF NOT EXISTS idx_ledger_entries_transaction ON ledger_entries (transaction_id);

-- Invariant 1, enforced by the database itself: at COMMIT time every
-- transaction that got new legs must have >= 2 legs, one currency, and a zero
-- sum. The trigger is DEFERRED so the legs can be inserted one by one inside
-- the same DB transaction; the check runs once they are all there.
CREATE OR REPLACE FUNCTION ledger_check_transaction(txn_id UUID) RETURNS VOID AS $$
DECLARE
    leg_count      INT;
    currency_count INT;
    total          NUMERIC;
BEGIN
    SELECT COUNT(*), COUNT(DISTINCT currency), COALESCE(SUM(amount), 0)
      INTO leg_count, currency_count, total
      FROM ledger_entries
     WHERE transaction_id = txn_id;

    IF leg_count < 2 THEN
        RAISE EXCEPTION 'ledger transaction % has % legs, needs at least 2', txn_id, leg_count
            USING ERRCODE = 'check_violation';
    END IF;
    IF currency_count <> 1 THEN
        RAISE EXCEPTION 'ledger transaction % mixes % currencies', txn_id, currency_count
            USING ERRCODE = 'check_violation';
    END IF;
    IF total <> 0 THEN
        RAISE EXCEPTION 'ledger transaction % is unbalanced: legs sum to %', txn_id, total
            USING ERRCODE = 'check_violation';
    END IF;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE FUNCTION ledger_entries_balanced() RETURNS TRIGGER AS $$
BEGIN
    PERFORM ledger_check_transaction(NEW.transaction_id);
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE FUNCTION ledger_transactions_have_legs() RETURNS TRIGGER AS $$
BEGIN
    PERFORM ledger_check_transaction(NEW.id);
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS ledger_entries_balanced ON ledger_entries;
CREATE CONSTRAINT TRIGGER ledger_entries_balanced
    AFTER INSERT ON ledger_entries
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION ledger_entries_balanced();

DROP TRIGGER IF EXISTS ledger_transactions_have_legs ON ledger_transactions;
CREATE CONSTRAINT TRIGGER ledger_transactions_have_legs
    AFTER INSERT ON ledger_transactions
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION ledger_transactions_have_legs();

-- Append-only: history is never edited. A mistake is fixed with a new,
-- reversing transaction, the way accountants have done it for centuries.
CREATE OR REPLACE FUNCTION ledger_forbid_change() RETURNS TRIGGER AS $$
BEGIN
    RAISE EXCEPTION 'the ledger is append-only: % on % is not allowed', TG_OP, TG_TABLE_NAME
        USING ERRCODE = 'insufficient_privilege';
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS ledger_entries_append_only ON ledger_entries;
CREATE TRIGGER ledger_entries_append_only
    BEFORE UPDATE OR DELETE ON ledger_entries
    FOR EACH ROW EXECUTE FUNCTION ledger_forbid_change();

DROP TRIGGER IF EXISTS ledger_transactions_append_only ON ledger_transactions;
CREATE TRIGGER ledger_transactions_append_only
    BEFORE UPDATE OR DELETE ON ledger_transactions
    FOR EACH ROW EXECUTE FUNCTION ledger_forbid_change();
