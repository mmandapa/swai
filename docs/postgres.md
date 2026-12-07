# Local PostgreSQL

The [database schema](../db/schema.sql) is the source of truth for accepted images, job state, compression attempts, output, and Kafka publication. Docker Compose runs PostgreSQL 16 in a local container with a named data volume. The schema was also applied to the separate `swai_image_compression` database on host PostgreSQL 15 for SQL verification. Those two databases have independent data.

## Tables and relationships

| Table | Key | Stored fields and rules |
| --- | --- | --- |
| `images` | `image_id` UUID | Original filename, content type, nonempty `bytea` payload, and creation time. The original remains available across retries. |
| `compression_jobs` | `job_id` UUID | References `images.image_id`. Stores `queued`, `running`, `complete`, or `failed`, creation and completion times, the number of attempts started, and an attempt limit of three by default. A completed job must have an output content type and nonempty `bytea` payload. Only completed jobs can store an output. |
| `compression_attempts` | `attempt_id` UUID | References `compression_jobs.job_id`. Stores attempt number, worker ID, lease deadline, start and finish times, status, nullable integer exit code, and error message. Attempt numbers are unique within a job. A partial unique index allows at most one running attempt per job. |
| `compression_workers` | `worker_id` text | Stores a worker session's last heartbeat, Kafka assignment flag, and graceful stop time. A partial unique index on attempts allows one running attempt per worker. |
| `compression_job_outbox` | `(job_id, generation)` | References `compression_jobs.job_id`. Stores the pending Kafka publication for a queued attempt generation, including creation time and nullable publication time. Initial generation is `0`. After a lost attempt, the generation equals the number of attempts already started. |

The `compression_job_statuses` view joins each job to its latest attempt. It exposes both public identifiers, job and attempt states, attempt count, worker ID, exit code, error message, and timestamps from the job. Image bytes stay out of the status query. To retrieve a successful result, select `output_content_type` and `output_data` from `compression_jobs` by `job_id` and `status = 'complete'`.

The `compression_worker_statuses` view reports `waiting`, `available`, `busy`, or `offline`, plus the active job ID if there is one. A heartbeat expires after ten seconds. The claim function locks the worker row and checks readiness before touching the job.

Foreign keys protect the image-to-job and job-to-attempt relationships. Additional indexes support looking up jobs by image, finding expired running leases, and selecting unpublished outbox entries. IDs default to generated UUIDs and timestamps use `timestamptz`.

## Job transactions

| Operation | Committed effect |
| --- | --- |
| `submit_compression_job` | Inserts the image and queued job. A trigger writes generation `0` to the outbox in the same transaction. The caller can return both IDs after commit. |
| `claim_compression_job` | Requires a live, assigned worker with a free slot and matches the job ID, image ID, and Kafka generation. Moves one queued job to `running` and creates the leased attempt atomically. A duplicate, mismatched ID, or stale generation cannot claim it. |
| `renew_compression_lease` | Extends the lease for the current attempt if it still owns the job. The demo uses a fixed compression timeout shorter than the default lease and does not renew leases. |
| `finish_compression_attempt` | Checks the attempt ID and live lease. Updates attempt history and writes the terminal job status and any output together. If the transaction fails, those changes roll back together. |
| `recover_expired_compression_jobs` | Records the abandoned attempt as `lease_expired`. It moves the job back to `queued` and creates a new outbox generation in the same transaction, or marks the job `failed` if its retry budget is exhausted. |

`exit_code = 0` accompanies a successful compression with valid output. A reported nonzero compressor exit is recorded with a failure message. A worker can also report `failed` with exit code `0` if output validation fails. A lost worker leaves the exit code null and an explicit `lease_expired` attempt record. The original bytes are available in each case. A stale attempt cannot publish an output after recovery.

## Pain points and improvements

- **Storage growth.** Postgres contains both originals and compressed outputs. Set upload byte and decoded pixel limits in the API, define retention for image and attempt data, and measure database and backup growth with the supplied images. Use the status view for polling so status requests avoid transferring image bytes.
- **Outbox housekeeping.** The schema keeps published rows. Set a retention window for publication records and alert on the age of the oldest unpublished entry.
- **Database lifecycle.** Compose loads `schema.sql` when its Postgres volume is initialized. Use a versioned migration runner before shipping changes to existing volumes. Exercise backups and restore for deployments that must survive a machine or disk failure.
- **Retry policy.** The prototype retries expired leases and makes reported compression failures terminal. If measurements identify transient compressor failures, classify them separately and add backoff before retrying them.

## Verification

The initial database-only exercise accepted 200 separate synthetic submissions. Four simulated claimers reached a peak of four active attempts. There were 199 completions, one failure with injected exit code `7`, and 199 stored outputs. The exercise did not measure end-to-end compression time.

After Kafka integration, a rolled-back check against local Postgres passed for transactional outbox creation, generation matching, crash recovery, rejection of old attempts, protection of committed output on redelivery, and a failed job with exit code `0` after output validation.
