-- migrate:up
CREATE EXTENSION IF NOT EXISTS pgcrypto;

CREATE TABLE payment_intents (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    booking_id uuid NOT NULL,
    customer_user_id uuid NOT NULL,
    amount_minor bigint NOT NULL CHECK (amount_minor > 0),
    currency char(3) NOT NULL CHECK (currency = upper(currency)),
    status text NOT NULL DEFAULT 'CREATED' CHECK (status IN ('CREATED', 'REQUIRES_ACTION', 'AUTHORIZED', 'CAPTURED', 'FAILED', 'CANCELLED', 'REFUNDED')),
    idempotency_key text NOT NULL UNIQUE,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX payment_intents_booking_idx ON payment_intents (booking_id, created_at DESC);

CREATE TABLE payment_transactions (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    payment_intent_id uuid NOT NULL REFERENCES payment_intents(id) ON DELETE RESTRICT,
    operation text NOT NULL CHECK (operation IN ('AUTHORIZE', 'CAPTURE', 'VOID', 'REFUND')),
    status text NOT NULL CHECK (status IN ('PENDING', 'SUCCEEDED', 'FAILED')),
    amount_minor bigint NOT NULL CHECK (amount_minor > 0),
    provider_name text NOT NULL,
    provider_reference text,
    created_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (provider_name, provider_reference)
);
CREATE INDEX payment_transactions_intent_idx ON payment_transactions (payment_intent_id, created_at);

CREATE TABLE refunds (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    payment_intent_id uuid NOT NULL REFERENCES payment_intents(id) ON DELETE RESTRICT,
    payment_transaction_id uuid NOT NULL REFERENCES payment_transactions(id) ON DELETE RESTRICT,
    amount_minor bigint NOT NULL CHECK (amount_minor > 0),
    reason text NOT NULL,
    status text NOT NULL CHECK (status IN ('PENDING', 'SUCCEEDED', 'FAILED')),
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX refunds_intent_idx ON refunds (payment_intent_id, created_at);

CREATE TABLE ledger_entries (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    payment_intent_id uuid NOT NULL REFERENCES payment_intents(id) ON DELETE RESTRICT,
    transaction_id uuid REFERENCES payment_transactions(id) ON DELETE RESTRICT,
    entry_type text NOT NULL CHECK (entry_type IN ('AUTHORIZATION', 'CAPTURE', 'REFUND', 'ADJUSTMENT')),
    amount_minor bigint NOT NULL CHECK (amount_minor <> 0),
    currency char(3) NOT NULL CHECK (currency = upper(currency)),
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX ledger_entries_intent_idx ON ledger_entries (payment_intent_id, created_at);

CREATE TABLE payment_outbox (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    aggregate_id uuid NOT NULL REFERENCES payment_intents(id) ON DELETE RESTRICT,
    event_type text NOT NULL,
    payload jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    published_at timestamptz
);
CREATE INDEX payment_outbox_unpublished_idx ON payment_outbox (created_at) WHERE published_at IS NULL;

CREATE TABLE provider_webhook_events (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    provider_name text NOT NULL,
    provider_event_id text NOT NULL,
    event_type text NOT NULL,
    payload jsonb NOT NULL,
    received_at timestamptz NOT NULL DEFAULT now(),
    processed_at timestamptz,
    UNIQUE (provider_name, provider_event_id)
);
CREATE INDEX provider_webhook_pending_idx ON provider_webhook_events (received_at) WHERE processed_at IS NULL;

-- migrate:down
DROP TABLE provider_webhook_events;
DROP TABLE payment_outbox;
DROP TABLE ledger_entries;
DROP TABLE refunds;
DROP TABLE payment_transactions;
DROP TABLE payment_intents;
