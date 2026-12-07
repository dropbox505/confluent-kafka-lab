-- =============================================================================
-- Table: accounts
-- Purpose : Core account records. Soft-deleted rows are excluded from all
--           active queries via partial indexes on (deleted = false).
--
-- Table: processed_account_events
-- Purpose : Idempotency store for the Kafka account consumer.  One row per
--           event_id; insertIfAbsent returns 0 on a duplicate, causing the
--           consumer to skip re-processing the message.
-- =============================================================================

-- ── Drop (safe re-create) ────────────────────────────────────────────────────
DROP TABLE IF EXISTS processed_account_events;
DROP TABLE IF EXISTS accounts;

-- ── accounts ─────────────────────────────────────────────────────────────────
CREATE TABLE accounts (
    account_id              VARCHAR(36)     NOT NULL,
    account_number          VARCHAR(30)     NOT NULL,
    customer_id             VARCHAR(30)     NOT NULL,
    account_holder_name     VARCHAR(200)    NOT NULL,
    account_type            VARCHAR(20)     NOT NULL,
    status                  VARCHAR(20)     NOT NULL,
    currency                CHAR(3)         NOT NULL,
    balance                 NUMERIC(19, 2)  NOT NULL,
    available_balance       NUMERIC(19, 2)  NOT NULL,
    overdraft_limit         NUMERIC(19, 2)  NOT NULL    DEFAULT 0,
    interest_rate           NUMERIC(5, 2)   NOT NULL    DEFAULT 0,
    branch_code             VARCHAR(20),
    bank_code               VARCHAR(11),
    iban                    VARCHAR(34),
    email                   VARCHAR(254),
    phone_number            VARCHAR(20),
    opened_date             DATE            NOT NULL,
    closed_date             DATE,
    created_at              TIMESTAMPTZ     NOT NULL,
    updated_at              TIMESTAMPTZ     NOT NULL,
    last_transaction_at     TIMESTAMPTZ,
    created_by              VARCHAR(100),
    updated_by              VARCHAR(100),
    deleted                 BOOLEAN         NOT NULL    DEFAULT false,
    deleted_at              TIMESTAMPTZ,

    CONSTRAINT pk_accounts
        PRIMARY KEY (account_id),
    CONSTRAINT uq_accounts_account_number
        UNIQUE (account_number),
    CONSTRAINT chk_accounts_status
        CHECK (status IN ('PENDING', 'ACTIVE', 'DORMANT', 'FROZEN', 'SUSPENDED', 'CLOSED')),
    CONSTRAINT chk_accounts_account_type
        CHECK (account_type IN ('SAVINGS', 'CURRENT', 'FIXED_DEPOSIT',
                                'RECURRING_DEPOSIT', 'LOAN', 'CREDIT')),
    CONSTRAINT chk_accounts_balance
        CHECK (balance >= 0),
    CONSTRAINT chk_accounts_available_balance
        CHECK (available_balance >= 0),
    CONSTRAINT chk_accounts_overdraft_limit
        CHECK (overdraft_limit >= 0),
    CONSTRAINT chk_accounts_interest_rate
        CHECK (interest_rate >= 0),
    CONSTRAINT chk_accounts_deleted_at
        CHECK (deleted = false OR deleted_at IS NOT NULL)
);

-- Partial indexes (active rows only — deleted rows excluded)
CREATE INDEX idx_accounts_customer_active
    ON accounts (customer_id)
    WHERE deleted = false;

CREATE INDEX idx_accounts_status_active
    ON accounts (status)
    WHERE deleted = false;

CREATE INDEX idx_accounts_type_status_active
    ON accounts (account_type, status)
    WHERE deleted = false;

-- Full-table time-series index (dashboard sort)
CREATE INDEX idx_accounts_created_at
    ON accounts (created_at DESC);


-- ── processed_account_events ──────────────────────────────────────────────────
CREATE TABLE processed_account_events (
    event_id        UUID            NOT NULL,
    event_type      VARCHAR(40)     NOT NULL,
    account_number  VARCHAR(30)     NOT NULL,
    correlation_id  VARCHAR(128)    NOT NULL,
    occurred_at     TIMESTAMPTZ     NOT NULL,
    processed_at    TIMESTAMPTZ     NOT NULL,

    CONSTRAINT pk_processed_account_events
        PRIMARY KEY (event_id)
);

-- Monitoring / "today's messages" query
CREATE INDEX idx_processed_account_events_processed_at
    ON processed_account_events (processed_at DESC);

CREATE INDEX idx_processed_account_events_event_type_processed_at
    ON processed_account_events (event_type, processed_at DESC);
