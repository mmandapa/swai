import io
import json
import logging
import os
import socket
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import NamedTuple
from uuid import UUID, uuid4

import psycopg
from confluent_kafka import Consumer, KafkaError, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic
from PIL import Image
from psycopg.rows import dict_row


TOPIC = "image-compression-jobs"
GROUP_ID = "image-compression-workers"
logger = logging.getLogger(__name__)


class CompressionResult(NamedTuple):
    exit_code: int | None
    error: str | None = None
    output: bytes | None = None


# Queue walkthrough in docs/design-walkthrough.md. Follow publish_pending(),
# work(), process_job(), and relay() to trace delivery, commit, and recovery.


# Publish queued jobs to Kafka
def ensure_topic(broker_config):
    admin = AdminClient(broker_config)
    future = admin.create_topics([NewTopic(TOPIC, num_partitions=4, replication_factor=1)])[TOPIC]
    try:
        future.result(timeout=15)
    except KafkaException as error:
        if error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
            raise


def publish_pending(connection, producer):
    # Lock one unpublished row through Kafka confirmation. If the relay dies
    # after the send, Postgres still has a pending row and can publish it again.
    with connection.transaction():
        pending = connection.execute(
            """
            SELECT o.job_id, j.image_id, o.generation
            FROM compression_job_outbox AS o JOIN compression_jobs AS j USING (job_id)
            WHERE o.published_at IS NULL
            ORDER BY o.created_at, o.job_id
            LIMIT 1
            FOR UPDATE OF o SKIP LOCKED
            """
        ).fetchone()
        if pending is None:
            return False

        # Kafka carries the job ID, image ID, and retry generation. The job ID
        # is the partition key. Workers fetch image bytes from Postgres.
        delivery = []
        producer.produce(
            TOPIC,
            key=str(pending["job_id"]),
            value=json.dumps(pending, default=str),
            on_delivery=lambda error, _: delivery.append(error),
        )
        if producer.flush(10) or len(delivery) != 1 or delivery[0] is not None:
            raise RuntimeError(f"Kafka did not confirm delivery for job {pending['job_id']}")

        # Leave published_at empty unless the broker confirms this send.
        connection.execute(
            """
            UPDATE compression_job_outbox SET published_at = clock_timestamp()
            WHERE job_id = %s AND generation = %s
            """,
            (pending["job_id"], pending["generation"]),
        )
    return True


# Recover abandoned attempts and publish their replacement messages
def relay(connection, broker_config):
    ensure_topic(broker_config)
    producer = Producer({**broker_config, "enable.idempotence": True, "message.timeout.ms": 8000})
    next_recovery = 0
    while True:
        now = time.monotonic()
        if now >= next_recovery:
            # Recovery records the lost attempt, then either queues a new
            # generation in the outbox or marks the job failed if out of tries.
            for job in connection.execute("SELECT * FROM recover_expired_compression_jobs()"):
                logger.warning("Recovered expired job %s as %s", job["job_id"], job["status"])
            next_recovery = now + 1
        if not publish_pending(connection, producer):
            time.sleep(0.1)


# Compressor subprocess and output validation
def compress(input_data):
    # Stage the files locally and return bytes only after a full decode. A
    # worker that dies while writing a file cannot expose partial output in DB.
    with TemporaryDirectory() as directory:
        source = Path(directory) / "input"
        destination = Path(directory) / "output.jpg"
        source.write_bytes(input_data)
        try:
            process = subprocess.run(
                [sys.executable, "-m", "compression_service.compress", str(source), str(destination)],
                capture_output=True,
                text=True,
                timeout=20,
            )
        except subprocess.TimeoutExpired:
            return CompressionResult(None, "Compressor exceeded the 20-second time limit")

        if process.returncode != 0:
            return CompressionResult(process.returncode, f"Compressor exited with code {process.returncode}")

        # A zero exit code reports process success. Verify the JPEG before
        # trusting it, and keep the actual exit code if validation fails.
        try:
            output = destination.read_bytes()
            with Image.open(io.BytesIO(output), formats=["JPEG"]) as image:
                image.load()
            if not output.endswith(b"\xff\xd9"):
                raise ValueError("Missing JPEG end marker")
        except (OSError, ValueError, Image.DecompressionBombError):
            return CompressionResult(process.returncode, "Compressor returned a missing or incomplete JPEG")
        return CompressionResult(process.returncode, output=output)


# Claim a Kafka message, compress its image, and record the attempt
def process_job(connection, worker_id, event):
    job_id = UUID(event["job_id"])
    image_id = UUID(event["image_id"])
    generation = event["generation"]
    # The claim is conditional on both IDs and the retry generation. That
    # guard prevents duplicate delivery from starting an extra attempt.
    attempt = connection.execute(
        "SELECT * FROM claim_compression_job(%s, %s, %s, %s)",
        (worker_id, job_id, image_id, generation),
    ).fetchone()
    if attempt is None:
        # Look up both IDs for tracing. A terminal job already has its result,
        # an active claim has lease recovery, and a stale generation has no work.
        current = connection.execute(
            "SELECT status, attempt_count FROM compression_job_statuses WHERE job_id = %s AND image_id = %s",
            (job_id, image_id),
        ).fetchone()
        if current and current["status"] == "queued" and current["attempt_count"] == generation:
            # Another worker still needs to claim this generation. Leave the
            # Kafka offset uncommitted when this worker has lost readiness.
            return False
        logger.info("Skipped job %s generation %s (DB state %s)", job_id, generation, current)
        return True

    original = connection.execute(
        "SELECT original_data FROM images WHERE image_id = %s", (image_id,)
    ).fetchone()
    # The live claim is already committed on this autocommit connection. The
    # compressor runs without holding a Postgres transaction open.
    result = compress(original["original_data"])
    # Save outcome, exit code, and any output together before the consumer
    # commits its offset. A false return means this attempt lost ownership.
    finished = connection.execute(
        "SELECT finish_compression_attempt(%s, %s, %s, %s, %s, %s) AS saved",
        (job_id, attempt["attempt_id"], result.exit_code, result.error,
         "image/jpeg" if result.output is not None else None, result.output),
    ).fetchone()["saved"]
    logger.info("Job %s attempt %s saved=%s exit_code=%s error=%s",
                job_id, attempt["attempt_id"], finished, result.exit_code, result.error)
    return True


# Poll Kafka and commit offsets on the main thread
def work(connection, heartbeat_connection, broker_config):
    worker_id = f"{socket.gethostname()}:{uuid4()}"
    ensure_topic(broker_config)
    consumer = Consumer({
        **broker_config,
        "group.id": GROUP_ID,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "partition.assignment.strategy": "range",
    })

    pending = None
    assignment_revision = 0
    next_heartbeat = 0

    def heartbeat(has_assignment):
        nonlocal next_heartbeat
        heartbeat_connection.execute(
            """
            INSERT INTO compression_workers (worker_id, has_assignment) VALUES (%s, %s)
            ON CONFLICT (worker_id) DO UPDATE
            SET heartbeat_at = clock_timestamp(), has_assignment = EXCLUDED.has_assignment
            """,
            (worker_id, has_assignment),
        )
        next_heartbeat = time.monotonic() + 2

    def on_assign(client, partitions):
        client.assign(partitions)
        heartbeat(bool(partitions))
        if pending is not None and partitions:
            # A partition assigned mid-job remains paused until the slot is free.
            client.pause(partitions)

    def on_revoke(_client, _partitions):
        nonlocal assignment_revision
        assignment_revision += 1
        heartbeat(False)

    consumer.subscribe([TOPIC], on_assign=on_assign, on_revoke=on_revoke, on_lost=on_revoke)
    try:
        with ThreadPoolExecutor(max_workers=4, thread_name_prefix="compression") as executor:
            while True:
                if time.monotonic() >= next_heartbeat:
                    heartbeat(bool(consumer.assignment()))
                if pending is not None and pending.done():
                    # A worker exception propagates before the offset commit,
                    # so Kafka can redeliver while Postgres tracks the attempt.
                    can_acknowledge = pending.result()
                    # A rebalance may have transferred this partition to a new
                    # owner. That consumer can safely process the redelivery.
                    if message_revision == assignment_revision:
                        if not can_acknowledge:
                            raise RuntimeError("Worker could not claim a still-queued Kafka job")
                        offsets = consumer.commit(message=in_flight, asynchronous=False)
                        for offset in offsets:
                            if offset.error is not None:
                                raise KafkaException(offset.error)
                    pending = None
                    if partitions := consumer.assignment():
                        consumer.resume(partitions)

                # Poll for group callbacks while every assigned partition is paused.
                message = consumer.poll(0.05 if pending is not None else 1)
                if message is None:
                    continue
                if message.error():
                    raise KafkaException(message.error())
                if pending is not None:
                    raise RuntimeError("Kafka delivered a record while consumption was paused")

                # Keep a single record in flight in this container. Kafka
                # retains the backlog while the one compression slot is busy.
                consumer.pause(consumer.assignment())
                in_flight = message
                message_revision = assignment_revision
                event = json.loads(message.value())
                pending = executor.submit(process_job, connection, worker_id, event)
    finally:
        try:
            consumer.close()
        finally:
            try:
                heartbeat_connection.execute(
                    "UPDATE compression_workers SET stopped_at = clock_timestamp() WHERE worker_id = %s",
                    (worker_id,),
                )
            except psycopg.Error:
                # A stale heartbeat will mark the worker offline if Postgres is unreachable.
                logger.warning("Could not mark worker %s offline", worker_id)


# Compose selects either the publisher/recovery role or the worker role.
if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    role = sys.argv[1]
    database_url = os.environ["DATABASE_URL"]
    broker_config = {"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"]}
    with psycopg.connect(database_url, autocommit=True, row_factory=dict_row) as database:
        if role == "relay":
            relay(database, broker_config)
        elif role == "worker":
            # Use a separate connection for the polling thread's heartbeats.
            with psycopg.connect(database_url, autocommit=True) as heartbeat_database:
                work(database, heartbeat_database, broker_config)
        else:
            raise SystemExit(f"Unknown role: {role}")
