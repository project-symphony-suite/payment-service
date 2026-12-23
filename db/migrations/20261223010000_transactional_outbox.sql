-- migrate:up
ALTER TABLE payment_outbox
    ADD COLUMN sequence_no bigint GENERATED ALWAYS AS IDENTITY,
    ADD COLUMN attempts integer NOT NULL DEFAULT 0,
    ADD COLUMN retry_at timestamptz NOT NULL DEFAULT now();
CREATE INDEX payment_pending_order ON payment_outbox (aggregate_id, sequence_no)
    WHERE published_at IS NULL;

-- The transition and its fact share one PostgreSQL transaction, even for non-HTTP writers.
CREATE FUNCTION enqueue_payment_event() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    kind text;
BEGIN
    IF NEW.status NOT IN ('AUTHORIZED','FAILED') OR OLD.status = NEW.status THEN
        RETURN NEW;
    END IF;
    kind := 'payment.' || lower(NEW.status);
    INSERT INTO payment_outbox (aggregate_id, event_type, payload)
    VALUES (NEW.id, kind, jsonb_build_object(
        'customer_user_id', NEW.customer_user_id, 'payment_id', NEW.id, 'booking_id', NEW.booking_id,
        'amount_minor', NEW.amount_minor, 'currency', NEW.currency));
    RETURN NEW;
END;
$$;
CREATE TRIGGER record_payment_event AFTER UPDATE OF status ON payment_intents
    FOR EACH ROW EXECUTE FUNCTION enqueue_payment_event();

-- migrate:down
DROP TRIGGER record_payment_event ON payment_intents;
DROP FUNCTION enqueue_payment_event();
DROP INDEX payment_pending_order;
ALTER TABLE payment_outbox DROP COLUMN sequence_no, DROP COLUMN attempts, DROP COLUMN retry_at;
