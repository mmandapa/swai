# Image compression database

The prototype uses local PostgreSQL for job state and image bytes, and Kafka to deliver work. Each accepted upload gets an image ID and a job ID. Each worker claim gets a separate attempt ID so a retry can be traced back to the same job and original image.

## Local setup

Docker Compose runs one local Postgres instance, one Kafka broker, a relay, and four workers. Each worker uses a thread pool with one job in flight at a time and a one-CPU quota. The worker main thread keeps polling Kafka and records availability in Postgres while compression runs. Job and Kafka data live in local Docker volumes.

```sh
docker compose up --build -d --wait
docker compose ps
```

For schema-only development on a fresh local PostgreSQL 15+ database, run:

```sh
createdb swai_image_compression
psql -X -v ON_ERROR_STOP=1 -d swai_image_compression -f db/schema.sql
```

## API and worker contract

1. The upload handler calls `submit_compression_job(filename, content_type, bytes)` and returns the IDs after commit. The image and its queued job are saved in the same transaction.
2. The same commit creates a pending publication in the outbox. The relay publishes the job ID, image ID, and retry generation to Kafka, then records the broker acknowledgment. Consumers share a group on a four-partition topic.
3. Each worker claims the job in its Kafka message using `claim_compression_job(worker_id, job_id, image_id, generation)`. It commits the claim before fetching the image or running the compressor. The worker validates the compressed file, then saves the output bytes, terminal state, and exit code in a single Postgres transaction. A failure stores the observed exit code when available and a message, including when a compressor exits with code `0` but produces an incomplete file.
4. The worker commits the Kafka offset after processing. A redelivered message for a committed job can be acknowledged by looking up the job and image IDs in Postgres. Each retry has a new generation, so an older message cannot start it. An active attempt is covered by lease recovery.
5. The future status handler can read `compression_job_statuses` by `job_id` for `queued`, `running`, `complete`, or `failed`. For downloads, it can read `output_content_type` and `output_data` from `compression_jobs` only when the job is `complete`. The full history is in `compression_attempts`, ordered by `attempt_number` within each job.

The relay checks for expired leases every second. The default lease is 30 seconds and the demo compressor has a 20-second timeout. If a worker disappears, recovery records an expired attempt with a null exit code and gives the job a fresh outbox entry in the same transaction. A job defaults to three attempts and becomes `failed` when it exhausts them. A reported compression failure is terminal. A late result from an expired attempt cannot change the job or its output.

The included Pillow JPEG adapter is for local calibration until the supplied compressor is available. The HTTP layer will need to set an upload size limit and decide how long to retain image bytes.

Start with the [design and code walkthrough](docs/design-walkthrough.md) to review the queue and failure paths. See the [Postgres schema report](docs/postgres.md) and [Kafka and worker implementation report](docs/queue-and-workers.md) for more detail.
