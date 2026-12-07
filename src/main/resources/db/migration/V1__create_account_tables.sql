CREATE TABLE accounts (
    account_id varchar(36) PRIMARY KEY,
    account_number varchar(30) NOT NULL UNIQUE,
    customer_id varchar(30) NOT NULL,
    account_holder_name varchar(200) NOT NULL,
    account_type varchar(20) NOT NULL,
    status varchar(20) NOT NULL,
    currency char(3) NOT NULL,
    balance numeric(19, 2) NOT NULL,
    available_balance numeric(19, 2) NOT NULL,
    overdraft_limit numeric(19, 2) NOT NULL,
    interest_rate numeric(5, 2) NOT NULL,
    branch_code varchar(20),
    bank_code varchar(11),
    iban varchar(34),
    email varchar(254),
    phone_number varchar(20),
    opened_date date NOT NULL,
    closed_date date,
    created_at timestamptz NOT NULL,
    updated_at timestamptz NOT NULL,
    last_transaction_at timestamptz,
    created_by varchar(100),
    updated_by varchar(100),
    deleted boolean NOT NULL DEFAULT false,
    deleted_at timestamptz
);

CREATE INDEX idx_accounts_customer_active
    ON accounts (customer_id)
    WHERE deleted = false;
CREATE INDEX idx_accounts_status_active
    ON accounts (status)
    WHERE deleted = false;
CREATE INDEX idx_accounts_type_status_active
    ON accounts (account_type, status)
    WHERE deleted = false;
CREATE INDEX idx_accounts_created_at
    ON accounts (created_at DESC);

CREATE TABLE processed_account_events (
    event_id uuid PRIMARY KEY,
    event_type varchar(40) NOT NULL,
    account_number varchar(30) NOT NULL,
    correlation_id varchar(128) NOT NULL,
    occurred_at timestamptz NOT NULL,
    processed_at timestamptz NOT NULL
);
