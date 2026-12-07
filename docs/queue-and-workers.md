# Kafka queue and Docker workers

The [Compose configuration](../compose.yaml) defines one local Kafka broker, one Postgres instance, one relay, and four worker containers. Kafka delivers the job ID, image ID, and retry generation. Postgres stores the image payloads and processing outcomes. Each worker handles one message at a time and has a one-CPU Docker quota.

## How work moves through the system

1. **Accept and enqueue.** A submitter calls `submit_compression_job`. Postgres commits the original image, the queued job, and a pending outbox row together. The upcoming HTTP handler can return a job ID at this point without waiting for Kafka or compression.
2. **Publish to Kafka.** The relay locks a pending outbox row using `FOR UPDATE SKIP LOCKED` and sends it to `image-compression-jobs` using the job ID as the Kafka key. The producer enables idempotence. The relay marks the outbox row published only after broker confirmation. If it dies after Kafka accepts a message but before Postgres records the confirmation, the same generation can be published again safely.
3. **Claim and compress.** Workers share the `image-compression-workers` group on a four-partition topic. A worker claims the exact job, image, and generation in Postgres, then fetches the input. The compression thread runs the compressor in an isolated subprocess with a temporary directory and a 20-second time limit. The included [demo adapter](../compression_service/compress.py) writes JPEG files using Pillow.
4. **Validate and commit.** The worker decodes the JPEG and checks its end marker before handing bytes to Postgres. The worker commits the validated bytes, job state, and attempt result together, then manually acknowledges the Kafka offset. A consumer that receives a redelivery checks Postgres by job and image ID. An already committed job can be acknowledged without rerunning the compressor.
5. **Recover interrupted work.** The relay periodically looks for expired leases. With the default 30-second lease, a worker that dies before recording an outcome leaves its original image and attempt record in Postgres. Recovery records a null exit code and publishes a new generation, up to three attempts by default. If a worker dies after committing the result, a redelivery sees the existing terminal state. An incomplete file stays in the worker's temporary directory and never becomes downloadable.

The database operations are described in the [Postgres report](postgres.md). Implementation lives in [the relay and worker module](../compression_service/queue.py).

## Threading and CPU limits

Each container configures an executor with `max_workers=4`, but submits only one job at a time. Its main thread owns the Kafka consumer and keeps polling for consumer-group events while the assigned partitions are paused. That thread also sends readiness heartbeats to Postgres. The worker resumes consumption after the current job finishes. If it loses assignment during compression, it skips committing that message offset. The next owner can handle the redelivery using the state already committed in Postgres.

The one-job slot bounds work in flight. Postgres checks the worker's heartbeat, Kafka assignment, and active attempt when claiming a job. Docker's one-CPU quota bounds CPU use for each worker and its subprocess. Four containers therefore give the local prototype a ceiling of four simultaneous compressions. Kafka, Postgres, and the relay also need CPU time, so benchmark wall-clock time includes contention and application overhead. At one CPU-second per image, 200 images need about 50 seconds of compression time on four fully utilized CPUs.

A simulated Kafka consumer verified polling during compression, a single job in flight, acknowledgment after completion, and offset handling after reassignment. Local compressor checks produced a valid JPEG, surfaced an invalid input as exit code `1`, and rejected a truncated JPEG even when the subprocess reported exit code `0`.

## Scaling to ten machines

Run worker containers on each machine and point them to the same Kafka cluster and Postgres database. Provision at least as many topic partitions as concurrently active worker consumers. Start with the measured per-machine worker count, accounting for CPU used by Postgres, Kafka, and the API on machines that host those services. Share compressed results through Postgres so any API instance can serve a result. With 40 fully available compression slots the ideal CPU time for the burst is about five seconds. The end-to-end time includes uploads, storage, queueing, and result commits.

## Pain points and improvements

- **Live verification.** Docker Desktop returned an image-layer I/O error on two Kafka image pulls while macOS reported roughly 300 MiB free. Compose configuration validated, but the live broker and four-container run could not be verified. Rerun the 200-upload benchmark once Docker can write the image and the upload API and supplied compressor are available.
- **Relay throughput.** The relay confirms one message per database transaction. Measure publication latency and queued job age under load. If publication limits throughput, confirm bounded batches and track per-message outcomes before setting their publication timestamps.
- **Partition balance.** A four-partition topic enables four consumers. Jobs may hash unevenly, and longer jobs can delay subsequent messages in their partition. Measure lag per partition before setting the production partition and worker counts.
- **Worker timeouts.** The 20-second subprocess deadline and 30-second lease fit the expected one-second task. Use actual image sizes and compressor timings to calibrate both. Longer accepted jobs may need lease renewal while the compressor runs.
- **Failure diagnostics.** Postgres retains worker and attempt IDs, the exit code, and a short error message. Add bounded, sanitized compressor diagnostics to structured worker logs so developers can trace a failure without exposing uploaded data.
- **Host failures.** The demo stores both services on one machine. For a deployment that must survive loss of that machine, replicate Kafka and provide Postgres failover or a tested backup and restore procedure.

Kafka topic and consumer behavior can be checked against the [Apache Kafka quickstart](https://kafka.apache.org/quickstart/) and the [Confluent Python consumer reference](https://docs.confluent.io/platform/current/clients/confluent-kafka-python/html/index.html).
