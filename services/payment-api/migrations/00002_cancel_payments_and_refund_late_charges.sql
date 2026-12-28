-- +goose Up
-- A payment can be cancelled. A cancelled payment with a provider charge is
-- read again while late_check_at is set, in case the provider still reports
-- the charge as succeeded: until a read at or after 24 hours from
-- cancelled_at gives a conclusive answer. late_check_at is the next read and
-- the lease of the read in progress; late_checks counts the reads and spaces
-- them. cancel_traceparent is the W3C trace context of the request that
-- cancelled it, the parent of a late charge's refund.
--
-- An order cancelled before any payment was recorded gets a cancelled row
-- without token, amount or currency, so a charge request arriving later finds
-- it; every other payment still needs all three. The constraints are added
-- unvalidated, which does not scan the table under its lock; the next
-- migration validates them.
ALTER TABLE payments
    DROP CONSTRAINT payments_status_check,
    ADD CONSTRAINT payments_status_check
        CHECK (status IN ('pending', 'succeeded', 'failed', 'cancelled')) NOT VALID,
    ALTER COLUMN token DROP NOT NULL,
    ALTER COLUMN amount DROP NOT NULL,
    ALTER COLUMN currency DROP NOT NULL,
    ADD CONSTRAINT payments_details_check
        CHECK (status = 'cancelled' OR (token IS NOT NULL AND amount IS NOT NULL AND currency IS NOT NULL)) NOT VALID,
    ADD COLUMN cancelled_at       timestamptz,
    ADD COLUMN cancel_traceparent text,
    ADD COLUMN late_check_at      timestamptz,
    ADD COLUMN late_checks        integer NOT NULL DEFAULT 0;

-- The refund of a charge that succeeded after its payment was cancelled: one
-- per order, so a late charge is never refunded twice. requested: the
-- provider has not answered yet, and attempts counts its unanswered calls;
-- pending: the provider accepted it as psp_refund_id and has not settled it;
-- confirmed: the provider refunded it, or a person confirmed that the
-- customer has the money back, at refunded_at, and confirmed_by says which
-- (provider, or operator for the confirm-refund command); needs_attention: a person
-- must look, with the provider's failure_code if it refused. next_attempt_at
-- is when the next call is due, empty once settled. claims counts the times
-- a worker took the refund: a worker's write must carry the count of its own
-- claim, so one that outlived its lease cannot overwrite a newer answer.
CREATE TABLE late_charge_refunds (
    order_id         uuid        PRIMARY KEY REFERENCES payments (order_id),
    amount           bigint      NOT NULL CHECK (amount > 0),
    status           text        NOT NULL CHECK (status IN ('requested', 'pending', 'confirmed', 'needs_attention')),
    psp_refund_id    text        UNIQUE,
    failure_code     text,
    attempts         integer     NOT NULL DEFAULT 0,
    claims           integer     NOT NULL DEFAULT 0,
    next_attempt_at  timestamptz,
    refunded_at      timestamptz,
    confirmed_by     text        CHECK (confirmed_by IN ('provider', 'operator')),
    created_at       timestamptz NOT NULL,
    CHECK ((status = 'confirmed') = (confirmed_by IS NOT NULL))
);

CREATE INDEX late_charge_refunds_due ON late_charge_refunds (next_attempt_at) WHERE next_attempt_at IS NOT NULL;

-- +goose Down
-- For a database that holds no cancelled payment yet. The earlier binary
-- runs on this schema, so a release is rolled back by running that binary,
-- not this: it deletes the record of every late charge's refund, and fails
-- while a cancelled payment exists.
ALTER TABLE payments
    DROP COLUMN late_checks,
    DROP COLUMN late_check_at,
    DROP COLUMN cancel_traceparent,
    DROP COLUMN cancelled_at,
    DROP CONSTRAINT payments_details_check,
    ALTER COLUMN currency SET NOT NULL,
    ALTER COLUMN amount SET NOT NULL,
    ALTER COLUMN token SET NOT NULL,
    DROP CONSTRAINT payments_status_check,
    ADD CONSTRAINT payments_status_check CHECK (status IN ('pending', 'succeeded', 'failed'));
