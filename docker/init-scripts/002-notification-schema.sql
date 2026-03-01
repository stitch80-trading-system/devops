-- Notification service schema
-- Users who can receive trading signal notifications via Telegram.
-- Access is controlled by admins: users must be approved before receiving signals.

CREATE TABLE IF NOT EXISTS notification_users (
    id                BIGSERIAL PRIMARY KEY,
    telegram_id       BIGINT UNIQUE NOT NULL,
    username          TEXT,
    first_name        TEXT,
    status            TEXT NOT NULL DEFAULT 'PENDING',
    status_changed_at TIMESTAMPTZ DEFAULT now(),
    status_changed_by BIGINT,       -- telegram_id of admin who changed status
    created_at        TIMESTAMPTZ DEFAULT now()
);

-- Notification delivery log for idempotent signal delivery.
CREATE TABLE IF NOT EXISTS notification_log (
    id         BIGSERIAL PRIMARY KEY,
    event_id   TEXT NOT NULL,
    user_id    BIGINT REFERENCES notification_users(id),
    symbol     TEXT NOT NULL,
    signal     TEXT NOT NULL,
    status     TEXT NOT NULL,        -- SENT / FAILED
    sent_at    TIMESTAMPTZ DEFAULT now()
);

-- Prevent duplicate notifications for the same signal event per user
CREATE UNIQUE INDEX IF NOT EXISTS idx_notification_dedup
    ON notification_log(event_id, user_id);

-- Fast lookup of users by status (for fanout queries)
CREATE INDEX IF NOT EXISTS idx_notification_users_status
    ON notification_users(status);
