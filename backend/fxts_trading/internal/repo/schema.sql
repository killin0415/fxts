-- Trading's own Postgres schema, applied on every start.
--
-- Idempotent by design: every statement is IF NOT EXISTS, so booting against a
-- fresh database and booting against a populated one run the same SQL. There is
-- no migration tool here on purpose — the service owns its ledger tables and balance movement receipts
-- and nothing else. See docs/adr/fxts_trading/0007-schema-is-idempotent-startup-sql.md.
--
-- Timestamps are bigint Unix nanoseconds, not timestamptz. They come from the
-- command envelope and must compare exactly with the timestamps on the wire; a
-- timestamptz round trip would normalize them. The gateway uses timestamptz for
-- its own tables, which is a deliberate divergence, recorded in docs/fxts_trading/DATABASE.md.
--
-- recv_at and commit_at are process-clock readings, like updated_at rather than like
-- created_at: what they measure is what the envelope cannot — how long a command
-- waited, and when its write became durable. They stay bigint for the reason above, so
-- they are comparable with the envelope's timestamp on the same row.
--
-- Money is numeric(38,10): exact decimal, 10 fixed decimals, no float anywhere.

CREATE TABLE IF NOT EXISTS accounts (
    account_id uuid PRIMARY KEY,
    user_id    uuid NOT NULL,
    -- Balance is the operator's number plus realized PnL. Opening a position does
    -- not move it: margin is collateral, not a fee.
    balance    numeric(38, 10) NOT NULL,
    -- Quota is free margin: balance minus the margin still locked by open orders.
    -- It is stored rather than summed on every order because an order check is on
    -- the hot path. Both columns may go negative — an operator may withdraw more
    -- than the account holds, and we do not clamp or margin-call.
    quota      numeric(38, 10) NOT NULL,
    status     text NOT NULL DEFAULT 'ACTIVE'
        CHECK (status IN ('ACTIVE', 'DELETED')),
    created_at bigint NOT NULL,
    updated_at bigint NOT NULL
);

-- One receipt per applied UPDATE_BALANCE. Never delete or rebuild these from
-- account balances: the post-state belongs to the command, not the current row.
CREATE TABLE IF NOT EXISTS balance_movements (
    command_id    uuid PRIMARY KEY,
    account_id    uuid NOT NULL REFERENCES accounts(account_id),
    user_id       uuid NOT NULL,
    source        text NOT NULL,
    command_at    bigint NOT NULL,
    delta         numeric(38, 10) NOT NULL,
    balance_after numeric(38, 10) NOT NULL,
    quota_after   numeric(38, 10) NOT NULL
);

-- Lookups by user are the common read (an operator listing one user's accounts),
-- and several accounts per user is expected.
CREATE INDEX IF NOT EXISTS accounts_user_id ON accounts (user_id);

CREATE TABLE IF NOT EXISTS orders (
    order_id    uuid PRIMARY KEY,
    account_id  uuid NOT NULL REFERENCES accounts (account_id),
    symbol      text NOT NULL,
    side        text NOT NULL CHECK (side IN ('BUY', 'SELL')),
    amount      bigint NOT NULL CHECK (amount > 0 AND amount <= 1000000000),
    order_quote numeric(38, 10) NOT NULL CHECK (order_quote > 0),
    -- The margin this order locked at open time, stored so a close can release
    -- exactly what was taken rather than recomputing it from a moved price.
    margin      numeric(38, 10) NOT NULL CHECK (margin > 0),
    -- The close-once guard. A CLOSED order can never be closed again.
    status      text NOT NULL DEFAULT 'OPEN'
        CHECK (status IN ('OPEN', 'CLOSED')),
    -- Envelope timestamp of the PLACE_ORDER that created this row, so replayed
    -- commands carry the original time rather than the time we happened to apply.
    created_at  bigint NOT NULL,
    updated_at  bigint NOT NULL,
    -- The two times this service measures a command by, on the row it wrote: when we
    -- read the message off the broker, and when the transaction that wrote this row
    -- committed. Both nullable, because a row written before these columns existed —
    -- or committed and then crashed before its stamp arrived — has no honest value.
    -- commit_at cannot be written by the transaction it records, so it lands in a
    -- second statement after the commit (docs/adr/fxts_trading/0018).
    recv_at     bigint,
    commit_at   bigint
);

-- The deletion guard ("does this account still have open orders?") and the
-- operator view of one account's open positions both hit this.
CREATE INDEX IF NOT EXISTS orders_account_status ON orders (account_id, status);

-- Brings a database created before recv_at and commit_at up to the table above. A
-- nullable column is added without rewriting rows, so rows written before these
-- columns existed stay empty rather than acquiring a timestamp nobody observed.
ALTER TABLE orders ADD COLUMN IF NOT EXISTS recv_at   bigint;
ALTER TABLE orders ADD COLUMN IF NOT EXISTS commit_at bigint;

CREATE TABLE IF NOT EXISTS closes (
    close_id       uuid PRIMARY KEY,
    -- One close per order, enforced here rather than only by the status guard, so
    -- a bug in the guard cannot double-credit an account.
    order_id       uuid NOT NULL UNIQUE REFERENCES orders (order_id),
    account_id     uuid NOT NULL REFERENCES accounts (account_id),
    symbol         text NOT NULL,
    -- Redundant with orders.amount on purpose: it is what was credited, and it is
    -- what a close-out audit compares against.
    amount         bigint NOT NULL CHECK (amount > 0),
    close_quote    numeric(38, 10) NOT NULL CHECK (close_quote > 0),
    -- Realized PnL, and the only thing this close moved in balance. The margin is
    -- not included: it went back to quota.
    balance_change numeric(38, 10) NOT NULL,
    source         text NOT NULL
        CHECK (source IN ('USER', 'GATEWAY_USER', 'GATEWAY_ADMIN', 'ACCOUNTCTL', 'RISK_ENGINE')),
    created_at     bigint NOT NULL,
    -- The same pair orders carries: when we read the close command, and when the
    -- transaction that credited this close committed.
    recv_at        bigint,
    commit_at      bigint
);

CREATE INDEX IF NOT EXISTS closes_account_id ON closes (account_id);

ALTER TABLE closes ADD COLUMN IF NOT EXISTS recv_at   bigint;
ALTER TABLE closes ADD COLUMN IF NOT EXISTS commit_at bigint;

-- Brings a database created before the GATEWAY_* vocabulary up to the CHECK
-- above. An inline CHECK gets the name <table>_<column>_check, which is what
-- lets this pair be idempotent: drop if present, then add. Keep the value list
-- in step with wire.KnownSources.
ALTER TABLE closes DROP CONSTRAINT IF EXISTS closes_source_check;
ALTER TABLE closes ADD CONSTRAINT closes_source_check
    CHECK (source IN ('USER', 'GATEWAY_USER', 'GATEWAY_ADMIN', 'ACCOUNTCTL', 'RISK_ENGINE'));

-- The gateway's read contract: three views, granted to one read-only role that
-- sees nothing else. Money state keyed by account_id, and no identity column —
-- the gateway owns the user↔account binding, so handing it user_id would be a
-- second copy of a fact it already decides. See
-- docs/adr/fxts_trading/0012-the-gateway-reads-through-views-as-a-readonly-role.md and
-- scripts/readonly-role.sql.
--
-- security_invoker = false is not optional on PostgreSQL 17, where views default
-- to invoker semantics: the gateway role has SELECT on these views and none on
-- accounts, orders or closes, so an invoker view would fail every query.
CREATE OR REPLACE VIEW gateway_accounts
WITH (security_invoker = false) AS
SELECT account_id, balance, quota, status, created_at, updated_at
FROM accounts;

CREATE OR REPLACE VIEW gateway_orders
WITH (security_invoker = false) AS
SELECT order_id, account_id, symbol, side, amount, order_quote, margin, status,
       created_at, updated_at
FROM orders;

CREATE OR REPLACE VIEW gateway_closes
WITH (security_invoker = false) AS
SELECT close_id, order_id, account_id, symbol, amount, close_quote, balance_change,
       source, created_at
FROM closes;
