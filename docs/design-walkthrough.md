# Image compression design and code walkthrough

The local design uses one machine, four worker slots, Kafka for work delivery, and Postgres for the original image, job history, and compressed output. The queue can hold pending jobs while the four slots are busy. Clients will track work by job ID once the HTTP layer is added.

## Follow one job through the code

| Design decision | What the code does | Where to look |
| --- | --- | --- |
| Give each image and job its own ID | A single Postgres transaction inserts the original image bytes and a `queued` job. The queued-job trigger also writes a pending Kafka outbox entry. The eventual upload endpoint can return both IDs as soon as that transaction commits. | [Image and job tables](../db/schema.sql#L8), [outbox trigger](../db/schema.sql#L115), [submission function](../db/schema.sql#L131) |
| Delegate pending jobs through Kafka | The relay locks one unpublished outbox entry and sends the job ID, image ID, and retry generation to `image-compression-jobs`. It writes `published_at` only after Kafka confirms the send. The job ID is the Kafka key. | [Outbox table](../db/schema.sql#L92), [`publish_pending`](../compression_service/queue.py#L48) |
| Start with four workers and bound CPU use | Compose starts four replicas with a one-CPU quota each. The Kafka topic has four partitions. Each worker keeps one job in flight. Its main thread pauses message consumption while that slot is busy and keeps polling Kafka for group callbacks. | [Topic setup](../compression_service/queue.py#L38), [Compose worker limits](../compose.yaml#L60), [`work`](../compression_service/queue.py#L183) |
| Check whether a worker can accept work | The polling thread refreshes a heartbeat every two seconds and records its Kafka assignment. Postgres claims work only for an assigned worker with a heartbeat less than ten seconds old and no running attempt. Kafka can hold the backlog when all workers are busy or offline. | [Worker status view](../db/schema.sql#L76), [claim function](../db/schema.sql#L147), [heartbeat and assignment](../compression_service/queue.py#L198) |
| Trace each run back to its image | `process_job` claims only a queued job whose job ID, image ID, and generation match the message. The claim creates an attempt ID, records the worker and lease, and puts the job in `running`. The worker then reads the original bytes. | [`process_job`](../compression_service/queue.py#L140), [claim function](../db/schema.sql#L147), [attempt history](../db/schema.sql#L37) |
| Record the exit code and expose only complete output | The subprocess writes to a temporary file. The worker checks the exit code, decodes the JPEG, and checks its end marker. Postgres records the attempt outcome, terminal job state, and validated output in one transaction. | [Subprocess and validation](../compression_service/queue.py#L106), [Pillow demo adapter](../compression_service/compress.py#L7), [finalization function](../db/schema.sql#L213) |
| Tell Kafka after Postgres records the outcome | The Kafka consumer commits the offset after the job handler returns an acknowledgment decision. On redelivery, a committed job can no longer be claimed. The worker looks up its status using both IDs. | [Claim and status lookup](../compression_service/queue.py#L140), [offset commit](../compression_service/queue.py#L237) |
| Let clients see progress and retrieve the file | The status view joins the job with its latest attempt. It exposes `queued`, `running`, `complete`, and `failed`. A completed result is saved in `compression_jobs.output_data` with its content type. An HTTP download handler will read those fields. | [Status view](../db/schema.sql#L121), [output constraints](../db/schema.sql#L16) |

## Failure paths to inspect

| What happens | How the queue and database handle it | Where to look |
| --- | --- | --- |
| Kafka is unavailable during publication | The relay leaves the outbox entry pending. The original image and queued job are already durable in Postgres. If Kafka accepted the earlier send, the same generation can be published again but can only be claimed once. | [Publish and confirm](../compression_service/queue.py#L48), [generation check](../db/schema.sql#L147) |
| A worker loses readiness before claiming | Postgres rejects the claim if the worker has no assignment, its heartbeat is stale, or its slot is busy. If the message still represents a queued job, the worker leaves its offset uncommitted for redelivery. | [Worker guard in claim](../db/schema.sql#L147), [queued-job acknowledgment decision](../compression_service/queue.py#L150) |
| A worker crashes before saving a result | The relay finds the expired lease. Postgres records `lease_expired` with a null exit code, keeps the original, and queues a new generation. The job becomes `failed` when the attempt limit is reached. A late write from the expired attempt is rejected. | [Relay](../compression_service/queue.py#L89), [recovery SQL](../db/schema.sql#L251), [live-lease check during finalization](../db/schema.sql#L213) |
| A worker crashes after saving but before acknowledging Kafka | The redelivered job is terminal and cannot be claimed again. Its saved state remains available, and the consumer can commit the redelivered offset. | [Claim and redelivery lookup](../compression_service/queue.py#L140), [offset commit](../compression_service/queue.py#L237) |
| The compressor exits with an error or times out | A nonzero exit code is saved with a failure message. A 20-second timeout records a failure message with a null exit code. The job becomes `failed` and the slot is free for another job. | [Exit and timeout handling](../compression_service/queue.py#L114), [finalization SQL](../db/schema.sql#L213) |
| The compressor exits `0` but leaves a partial or missing JPEG | Validation rejects the bytes. The job becomes `failed` with the actual exit code `0` and a validation error. | [JPEG validation](../compression_service/queue.py#L129), [finalization SQL](../db/schema.sql#L213) |
| Kafka reassigns the partition mid-job | The worker can still finish its live Postgres attempt. It skips offset commit for the old assignment, so the next owner handles redelivery using the persisted state. | [Assignment callbacks](../compression_service/queue.py#L210), [guarded offset commit](../compression_service/queue.py#L237) |

## Thread pool, coroutines, and the CPU limit

The current code configures `ThreadPoolExecutor(max_workers=4)` **in each container**. The loop tracks a single `pending` future, pauses its Kafka partitions during that job, and resumes consumption after the future finishes. Postgres independently allows only one active claim per worker. With four containers, the effective maximum is **four concurrent jobs across the machine**. The Docker quota is one CPU per container, including its compressor subprocess. [Executor configuration](../compression_service/queue.py#L224), [pause and submit](../compression_service/queue.py#L256), [worker-slot index](../db/schema.sql#L64), [Docker worker settings](../compose.yaml#L60).

The pool lets the Kafka loop service callbacks and send heartbeats while a background thread waits for blocking Postgres calls and the compressor subprocess. The subprocess does the CPU-intensive work. Pool threads have some scheduling and memory overhead and require care when sharing objects across threads. The Kafka consumer stays on the polling thread, and heartbeat writes use a separate Postgres connection. [Polling and heartbeat](../compression_service/queue.py#L183), [subprocess execution](../compression_service/queue.py#L114).

Coroutines are useful when many tasks spend most of their time waiting on network or file I/O. An async version could await the compressor subprocess and use async-compatible database and Kafka calls. Blocking libraries would still need thread offloading, and CPU-heavy compression still needs a subprocess or another source of CPU parallelism. For the current four-slot prototype, the pool bridges the synchronous libraries with a small amount of scheduling code.

## Where the HTTP layer and supplied compressor go

The implementation started with the database and queue stages. Add a new `compression_service/api.py` with three handlers and wire it as an `api` service in [Compose](../compose.yaml#L15).

| Proposed endpoint | Existing code to call |
| --- | --- |
| `POST /jobs` | Read the uploaded image and call [`submit_compression_job`](../db/schema.sql#L131). Commit before returning HTTP `202` with the job and image IDs. |
| `GET /jobs/{job_id}` | Query [`compression_job_statuses`](../db/schema.sql#L121) by job ID. Return the job state and any reported error. |
| `GET /jobs/{job_id}/output` | Read `output_content_type` and `output_data` from [`compression_jobs`](../db/schema.sql#L16) for a completed job. |

Replace the demo [`compress(source, destination)`](../compression_service/compress.py#L7) with the supplied function once it is available. The [worker subprocess wrapper](../compression_service/queue.py#L106) already captures the result and checks JPEG output. If the supplied function uses another format, update output validation and the stored content type together.

## Inspect a job in local Postgres

Open `psql -X -d swai_image_compression` for the host development database. If the Compose stack is running, use `docker compose exec postgres psql -X -U compression -d compression` for its separate database. Replace the placeholder with the job ID returned by `submit_compression_job`.

```sql
\set job_id '00000000-0000-0000-0000-000000000000'

SELECT job_id, image_id, status, attempt_status, exit_code, error_message
FROM compression_job_statuses WHERE job_id = :'job_id';

SELECT attempt_number, attempt_id, worker_id, status, lease_until, exit_code, error_message
FROM compression_attempts WHERE job_id = :'job_id' ORDER BY attempt_number;

SELECT generation, created_at, published_at
FROM compression_job_outbox WHERE job_id = :'job_id' ORDER BY generation;

SELECT output_content_type, octet_length(output_data) AS output_bytes
FROM compression_jobs WHERE job_id = :'job_id' AND status = 'complete';

SELECT worker_id, status, heartbeat_at, has_assignment, active_job_id
FROM compression_worker_statuses ORDER BY heartbeat_at DESC;
```

For a recovered crash, look for the original `lease_expired` attempt with a null exit code, a second outbox generation, and the replacement attempt with the same job and image IDs. For partial output, look for `failed`, a validation error, and no row in the final query.

## Verification and remaining work

- The database-only check processed 200 synthetic submissions across four simulated claimers. All reached a terminal state, with 199 completions and one recorded failure. SQL checks also covered lease recovery, stale attempts, and replay after a committed result.
- Local checks with a simulated Kafka consumer covered the single-thread worker schedule and reassignment. The demo compressor produced a valid JPEG and rejected a deliberately truncated output.
- Postgres checks covered missing registration, missing Kafka assignment, stale heartbeats, rejection of a second job while busy, and accepting another job after the slot was released. The simulated consumer also checked that a still-queued job keeps its offset uncommitted if readiness is lost.
- The Kafka image pull failed with a Docker Desktop storage I/O error. Live Kafka delivery, the supplied compressor, and a timed burst of 200 separate HTTP uploads remain to be verified. The HTTP upload, status, and download endpoints are still pending.
- The next improvements are an upload size and retention policy, visibility into unpublished outbox age and Kafka partition lag, and a measured worker and lease configuration using the supplied images. Longer term, deployment across 10 machines requires shared Kafka and Postgres, enough topic partitions to use the configured worker slots, and capacity for the API and storage services.
