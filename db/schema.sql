BEGIN;

-- Durable job records. Attempt history is separate so a retry can keep the
-- same job and image IDs while retaining the prior worker's outcome.
CREATE TYPE compression_job_status AS ENUM ('queued', 'running', 'complete', 'failed');
CREATE TYPE compression_attempt_status AS ENUM ('running', 'complete', 'failed', 'lease_expired');

CREATE TABLE images (
    image_id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    original_filename text NOT NULL,
    original_content_type text NOT NULL,
    original_data bytea NOT NULL CHECK (octet_length(original_data) > 0),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE compression_jobs (
    job_id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    image_id uuid NOT NULL REFERENCES images (image_id),
    status compression_job_status NOT NULL DEFAULT 'queued',
    attempt_count integer NOT NULL DEFAULT 0,
    max_attempts integer NOT NULL DEFAULT 3 CHECK (max_attempts > 0),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    finished_at timestamptz,
    output_content_type text,
    output_data bytea,
    CHECK (attempt_count BETWEEN 0 AND max_attempts),
    CHECK ((status IN ('complete', 'failed')) = (finished_at IS NOT NULL)),
    CHECK (
        (status = 'complete' AND output_content_type IS NOT NULL
            AND output_data IS NOT NULL AND octet_length(output_data) > 0)
        OR (status <> 'complete' AND output_content_type IS NULL AND output_data IS NULL)
    )
);

CREATE INDEX compression_jobs_image_idx ON compression_jobs (image_id);

CREATE TABLE compression_attempts (
    attempt_id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    job_id uuid NOT NULL REFERENCES compression_jobs (job_id),
    attempt_number integer NOT NULL CHECK (attempt_number > 0),
    worker_id text NOT NULL CHECK (btrim(worker_id) <> ''),
    status compression_attempt_status NOT NULL DEFAULT 'running',
    started_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    lease_until timestamptz NOT NULL,
    finished_at timestamptz,
    exit_code integer,
    error_message text,
    UNIQUE (job_id, attempt_number),
    CHECK ((status = 'running') = (finished_at IS NULL)),
    CONSTRAINT compression_attempt_result_check CHECK (
        CASE status
            WHEN 'running' THEN exit_code IS NULL AND error_message IS NULL
            WHEN 'complete' THEN exit_code IS NOT DISTINCT FROM 0 AND error_message IS NULL
            WHEN 'failed' THEN error_message IS NOT NULL
            WHEN 'lease_expired' THEN exit_code IS NULL AND error_message IS NOT NULL
        END
    )
);

CREATE UNIQUE INDEX compression_attempts_running_idx ON compression_attempts (job_id)
    WHERE status = 'running';
CREATE INDEX compression_attempts_lease_idx ON compression_attempts (lease_until)
    WHERE status = 'running';
CREATE UNIQUE INDEX compression_attempts_worker_slot_idx ON compression_attempts (worker_id)
    WHERE status = 'running';

-- The Kafka polling thread refreshes this record. A claim requires a recent
-- heartbeat, a Kafka assignment, and a free compression slot.
CREATE TABLE compression_workers (
    worker_id text PRIMARY KEY CHECK (btrim(worker_id) <> ''),
    heartbeat_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    has_assignment boolean NOT NULL,
    stopped_at timestamptz
);

CREATE VIEW compression_worker_statuses AS
SELECT workers.worker_id, workers.heartbeat_at, workers.has_assignment,
       attempts.job_id AS active_job_id,
       CASE
           WHEN workers.stopped_at IS NOT NULL
               OR workers.heartbeat_at <= clock_timestamp() - interval '10 seconds' THEN 'offline'
           WHEN attempts.job_id IS NOT NULL THEN 'busy'
           WHEN workers.has_assignment THEN 'available'
           ELSE 'waiting'
       END AS status
FROM compression_workers AS workers
LEFT JOIN compression_attempts AS attempts
    ON attempts.worker_id = workers.worker_id AND attempts.status = 'running';

-- Kafka publication. Each queued generation gets one outbox entry in the
-- same transaction as the surrounding job state change.
CREATE TABLE compression_job_outbox (
    job_id uuid NOT NULL REFERENCES compression_jobs (job_id),
    generation integer NOT NULL CHECK (generation >= 0),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    published_at timestamptz,
    PRIMARY KEY (job_id, generation)
);

CREATE INDEX compression_job_outbox_pending_idx ON compression_job_outbox (created_at, job_id)
    WHERE published_at IS NULL;

CREATE FUNCTION enqueue_compression_job() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO compression_job_outbox (job_id, generation)
    VALUES (NEW.job_id, NEW.attempt_count)
    ON CONFLICT (job_id, generation) DO NOTHING;
    RETURN NEW;
END;
$$;

-- A fresh submission and a crash retry both reach this trigger. The job
-- change and pending Kafka publication commit or roll back together.
CREATE TRIGGER compression_job_queued
    AFTER INSERT OR UPDATE OF status ON compression_jobs
    FOR EACH ROW WHEN (NEW.status = 'queued')
    EXECUTE FUNCTION enqueue_compression_job();

-- Status reads do not fetch the original or compressed bytea payloads.
CREATE VIEW compression_job_statuses AS
SELECT jobs.job_id, jobs.image_id, jobs.status, jobs.created_at, jobs.finished_at,
       jobs.attempt_count, attempts.attempt_id, attempts.worker_id,
       attempts.status AS attempt_status, attempts.exit_code, attempts.error_message
FROM compression_jobs AS jobs
LEFT JOIN compression_attempts AS attempts
    ON attempts.job_id = jobs.job_id AND attempts.attempt_number = jobs.attempt_count;

-- Submit and enqueue. The caller can return both IDs after this transaction
-- commits, even if the relay has yet to send the Kafka message.
CREATE FUNCTION submit_compression_job(
    p_filename text, p_content_type text, p_data bytea, p_max_attempts integer DEFAULT 3
) RETURNS TABLE (image_id uuid, job_id uuid)
LANGUAGE sql AS $$
    WITH uploaded AS (
        INSERT INTO images (original_filename, original_content_type, original_data)
        VALUES (p_filename, p_content_type, p_data)
        RETURNING images.image_id
    )
    INSERT INTO compression_jobs (image_id, max_attempts)
    SELECT uploaded.image_id, p_max_attempts FROM uploaded
    RETURNING compression_jobs.image_id, compression_jobs.job_id;
$$;

-- Claim a Kafka message. Both IDs, a queued state, and the current retry
-- generation must match. A successful claim creates exactly one attempt.
CREATE FUNCTION claim_compression_job(
    p_worker_id text, p_job_id uuid, p_image_id uuid, p_generation integer,
    p_lease_duration interval DEFAULT interval '30 seconds'
) RETURNS TABLE (job_id uuid, image_id uuid, attempt_id uuid, lease_until timestamptz)
LANGUAGE plpgsql AS $$
BEGIN
    IF p_lease_duration IS NULL OR p_lease_duration <= interval '0' THEN
        RAISE EXCEPTION 'Lease duration must be positive';
    END IF;

    -- Lock the worker record to serialize simultaneous claims for its slot.
    PERFORM 1 FROM compression_workers
    WHERE worker_id = p_worker_id AND has_assignment AND stopped_at IS NULL
        AND heartbeat_at > clock_timestamp() - interval '10 seconds'
    FOR UPDATE;
    IF NOT FOUND OR EXISTS (
        SELECT FROM compression_attempts WHERE worker_id = p_worker_id AND status = 'running'
    ) THEN
        RETURN;
    END IF;

    RETURN QUERY
    WITH claimed AS (
        UPDATE compression_jobs AS jobs
        SET status = 'running', attempt_count = jobs.attempt_count + 1
        WHERE jobs.job_id = p_job_id AND jobs.image_id = p_image_id
            AND jobs.status = 'queued' AND jobs.attempt_count = p_generation
        RETURNING jobs.job_id, jobs.image_id, jobs.attempt_count
    ), started AS (
        INSERT INTO compression_attempts (job_id, attempt_number, worker_id, lease_until)
        SELECT claimed.job_id, claimed.attempt_count, p_worker_id, clock_timestamp() + p_lease_duration
        FROM claimed
        RETURNING compression_attempts.job_id, compression_attempts.attempt_id,
                  compression_attempts.lease_until
    )
    SELECT claimed.job_id, claimed.image_id, started.attempt_id, started.lease_until
    FROM claimed JOIN started ON started.job_id = claimed.job_id;
END;
$$;

-- Take the job lock before updating its attempt. Finalization and recovery
-- follow the same lock order.
CREATE FUNCTION renew_compression_lease(
    p_job_id uuid, p_attempt_id uuid, p_lease_duration interval DEFAULT interval '30 seconds'
) RETURNS boolean
LANGUAGE plpgsql AS $$
BEGIN
    IF p_lease_duration IS NULL OR p_lease_duration <= interval '0' THEN
        RAISE EXCEPTION 'Lease duration must be positive';
    END IF;

    PERFORM 1 FROM compression_jobs WHERE job_id = p_job_id AND status = 'running' FOR UPDATE;
    IF NOT FOUND THEN
        RETURN false;
    END IF;

    UPDATE compression_attempts
    SET lease_until = GREATEST(lease_until, clock_timestamp() + p_lease_duration)
    WHERE job_id = p_job_id AND attempt_id = p_attempt_id
        AND status = 'running' AND lease_until > clock_timestamp();
    RETURN FOUND;
END;
$$;

-- An exit code of zero still requires validated output. Store both the attempt
-- outcome and any completed file in the transaction that owns the live lease.
CREATE FUNCTION finish_compression_attempt(
    p_job_id uuid, p_attempt_id uuid, p_exit_code integer,
    p_error_message text DEFAULT NULL, p_output_content_type text DEFAULT NULL,
    p_output_data bytea DEFAULT NULL
) RETURNS boolean
LANGUAGE plpgsql AS $$
DECLARE
    completed boolean := p_exit_code IS NOT DISTINCT FROM 0 AND p_error_message IS NULL;
    finished_time timestamptz;
BEGIN
    PERFORM 1 FROM compression_jobs WHERE job_id = p_job_id AND status = 'running' FOR UPDATE;
    IF NOT FOUND THEN
        RETURN false;
    END IF;

    -- The attempt ID and its still-live lease protect against a late worker
    -- writing over a retry or a result that has already been committed.
    finished_time := clock_timestamp();
    UPDATE compression_attempts
    SET status = CASE WHEN completed THEN 'complete' ELSE 'failed' END::compression_attempt_status,
        finished_at = finished_time, exit_code = p_exit_code, error_message = p_error_message
    WHERE job_id = p_job_id AND attempt_id = p_attempt_id
        AND status = 'running' AND lease_until > finished_time;
    IF NOT FOUND THEN
        RETURN false;
    END IF;

    UPDATE compression_jobs
    SET status = CASE WHEN completed THEN 'complete' ELSE 'failed' END::compression_job_status,
        finished_at = finished_time, output_content_type = p_output_content_type,
        output_data = p_output_data
    WHERE job_id = p_job_id;
    RETURN true;
END;
$$;

-- Recovery records the abandoned attempt before moving its job. The queued-job
-- trigger adds a new outbox entry for the relay when retry budget remains.
CREATE FUNCTION recover_expired_compression_jobs()
RETURNS TABLE (job_id uuid, status compression_job_status)
LANGUAGE sql AS $$
    WITH expired_jobs AS (
        SELECT attempts.attempt_id
        FROM compression_attempts AS attempts
        JOIN compression_jobs AS jobs ON jobs.job_id = attempts.job_id
        WHERE attempts.status = 'running' AND attempts.lease_until <= clock_timestamp()
            AND jobs.status = 'running'
        FOR UPDATE OF jobs SKIP LOCKED
    ), expired_attempts AS (
        UPDATE compression_attempts AS attempts
        SET status = 'lease_expired', finished_at = clock_timestamp(),
            error_message = 'Worker lease expired before reporting a result'
        FROM expired_jobs
        WHERE attempts.attempt_id = expired_jobs.attempt_id
            AND attempts.status = 'running' AND attempts.lease_until <= clock_timestamp()
        RETURNING attempts.job_id
    )
    UPDATE compression_jobs AS jobs
    SET status = CASE WHEN jobs.attempt_count < jobs.max_attempts
            THEN 'queued' ELSE 'failed' END::compression_job_status,
        finished_at = CASE WHEN jobs.attempt_count >= jobs.max_attempts THEN clock_timestamp() END
    FROM expired_attempts
    WHERE jobs.job_id = expired_attempts.job_id
    RETURNING jobs.job_id, jobs.status;
$$;

COMMIT;
