-- migrate:up
-- Persist a terminal decision even if it arrives before the corresponding creation.
CREATE TABLE payment_sagas (
    booking_id uuid PRIMARY KEY,
    payment_id uuid NOT NULL UNIQUE,
    customer_user_id uuid NOT NULL,
    closed boolean NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE payment_inbox (
    event_id uuid PRIMARY KEY,
    booking_id uuid NOT NULL REFERENCES payment_sagas(booking_id),
    event_type text NOT NULL CHECK (event_type IN ('booking.created','booking.expired','booking.cancelled')),
    processed_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX payment_inbox_booking_idx ON payment_inbox(booking_id);

-- Existing records can contain multiple historical attempts. Keep them intact.
ALTER TABLE payment_intents ADD COLUMN guarded boolean NOT NULL DEFAULT false;
ALTER TABLE payment_intents ALTER COLUMN guarded SET DEFAULT true;
CREATE UNIQUE INDEX payment_one_intent_per_booking ON payment_intents(booking_id) WHERE guarded;

CREATE FUNCTION enqueue_payment_void() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO payment_outbox (aggregate_id, event_type, payload)
    VALUES (NEW.id, 'payment.voided', jsonb_build_object(
        'customer_user_id', NEW.customer_user_id, 'payment_id', NEW.id, 'booking_id', NEW.booking_id,
        'amount_minor', NEW.amount_minor, 'currency', NEW.currency));
    RETURN NEW;
END;
$$;

CREATE TRIGGER record_payment_void AFTER UPDATE OF status ON payment_intents
    FOR EACH ROW WHEN (OLD.status = 'AUTHORIZED' AND NEW.status = 'CANCELLED')
    EXECUTE FUNCTION enqueue_payment_void();

-- migrate:down
DROP TRIGGER record_payment_void ON payment_intents;
DROP FUNCTION enqueue_payment_void();
DROP INDEX payment_one_intent_per_booking;
ALTER TABLE payment_intents DROP COLUMN guarded;
DROP TABLE payment_inbox;
DROP TABLE payment_sagas;
