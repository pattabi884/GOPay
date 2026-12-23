DROP TABLE IF EXISTS ledger_entries;
DROP TABLE IF EXISTS ledger_transactions;
DROP FUNCTION IF EXISTS ledger_entries_balanced();
DROP FUNCTION IF EXISTS ledger_transactions_have_legs();
DROP FUNCTION IF EXISTS ledger_check_transaction(UUID);
DROP FUNCTION IF EXISTS ledger_forbid_change();
