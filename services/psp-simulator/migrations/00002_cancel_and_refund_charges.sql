-- +goose Up
-- The simulated provider cancels a charge that is still pending. A canceled
-- charge never settles, except one paid with the pending_late test card,
-- which imitates a provider that reports a capture after acknowledging the
-- cancellation.
ALTER TABLE charges
    DROP CONSTRAINT charges_status_check,
    ADD CONSTRAINT charges_status_check CHECK (status IN ('pending', 'succeeded', 'failed', 'canceled'));

-- A refund returns part or all of a succeeded charge; the refunds of a charge
-- that are not failed never add up to more than its amount, which the service
-- checks while it holds the charge's row lock. As with a charge, the
-- merchant's idempotency key is stored with the refund, so a retry finds its
-- refund even if the response was never recorded. A pending refund succeeds
-- once resolve_at has passed.
CREATE TABLE refunds (
    id               text        PRIMARY KEY,
    charge_id        text        NOT NULL REFERENCES charges (id),
    idempotency_key  text        NOT NULL UNIQUE,
    amount           bigint      NOT NULL CHECK (amount > 0),
    status           text        NOT NULL CHECK (status IN ('pending', 'succeeded', 'failed')),
    failure_code     text,
    resolve_at       timestamptz NOT NULL,
    created_at       timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX refunds_charge ON refunds (charge_id);

-- +goose Down
DROP TABLE refunds;
-- Fails while a canceled charge exists: delete or settle those rows first.
ALTER TABLE charges
    DROP CONSTRAINT charges_status_check,
    ADD CONSTRAINT charges_status_check CHECK (status IN ('pending', 'succeeded', 'failed'));
