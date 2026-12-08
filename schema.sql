CREATE TABLE notifications (
    id UUID PRIMARY KEY,
    idempotency_key VARCHAR(128) NOT NULL UNIQUE,
    request_hash CHAR(64) NOT NULL,
    user_id VARCHAR(64) NOT NULL,

    channel TEXT NOT NULL
        CHECK (channel IN ('email', 'sms', 'push')),
    message TEXT NOT NULL
        CHECK (char_length(message) BETWEEN 1 AND 4000),
    status TEXT NOT NULL DEFAULT 'queued'
        CHECK (status IN ('queued', 'sent', 'failed')),
    attempts SMALLINT NOT NULL DEFAULT 0
        CHECK (attempts BETWEEN 0 AND 4),

    last_error TEXT,
    processing_until TIMESTAMPTZ,
    processing_token UUID,
    processing_worker TEXT,

    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at TIMESTAMPTZ,

    CHECK (
        (status = 'queued' AND completed_at IS NULL)
        OR
        (status IN ('sent', 'failed') AND completed_at IS NOT NULL)
    )
);

CREATE INDEX notifications_queued_idx
    ON notifications (id)
    WHERE status = 'queued';


CREATE TABLE outbox (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id UUID NOT NULL UNIQUE,

    notification_id UUID NOT NULL
        REFERENCES notifications(id),
    attempt_no SMALLINT NOT NULL DEFAULT 1
        CHECK (attempt_no BETWEEN 1 AND 4),
    channel TEXT NOT NULL
        CHECK (channel IN ('email', 'sms', 'push')),

    payload JSONB NOT NULL,
    available_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ,

    publish_attempts INTEGER NOT NULL DEFAULT 0
        CHECK (publish_attempts >= 0),

    last_error TEXT,
    UNIQUE (notification_id, attempt_no)
);

CREATE INDEX outbox_pending_idx
    ON outbox (available_at, id)
    WHERE published_at IS NULL;