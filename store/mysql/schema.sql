-- Transactional outbox schema (MySQL 8.0+ / MariaDB 10.6+).
-- This is the reference schema created by Store.CreateTable. In production,
-- manage it with your migration tool instead of relying on auto-creation.

CREATE TABLE IF NOT EXISTS outbox (
    id            VARCHAR(255) PRIMARY KEY,
    aggregate_id  VARCHAR(255) NOT NULL,
    event_type    VARCHAR(255) NOT NULL,
    payload       LONGBLOB     NOT NULL,
    metadata      JSON,
    created_at    TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    -- Eligibility: a message becomes claimable once available_at is reached.
    -- Scheduled delivery sets it in the future; a failed publish pushes it
    -- out by the retry backoff.
    available_at  TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    -- Claim lease: set when a worker claims the message; a claim older than
    -- the configured lease is considered stale (worker crashed) and may be
    -- reclaimed.
    claimed_at    TIMESTAMP(6) NULL,
    -- Ownership token of the current claim. Complete/Fail only apply while
    -- this token matches, so a stale worker cannot clobber a reclaimed row.
    claim_token   VARCHAR(64)  NULL,
    processed_at  TIMESTAMP(6) NULL,
    status        VARCHAR(20)  NOT NULL DEFAULT 'pending',
    retry_count   INT          NOT NULL DEFAULT 0,
    last_error    TEXT,
    INDEX idx_claim (status, available_at, created_at),
    INDEX idx_cleanup (status, processed_at),
    INDEX idx_aggregate (aggregate_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
