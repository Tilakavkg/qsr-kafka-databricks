import argparse
import io
import os
import time
from datetime import datetime, timezone
from uuid import uuid4

from confluent_kafka import Consumer, TopicPartition
from databricks.sdk import WorkspaceClient
from dotenv import load_dotenv


# confluent-kafka Consumer.subscribe requires a list of Unicode topic names.
TOPICS = ["qsr.orders", "qsr.payments"]
# Keep this root aligned with the Auto Loader sources.  The catalog may be
# changed through DATABRICKS_VOLUME_ROOT without changing the code.
DEFAULT_VOLUME_ROOT = "/Volumes/main/qsr_stream/landing"


def make_filename(topic):
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    # Include the complete Kafka topic.  The UUID means a retry always creates
    # a new object rather than overwriting a file Auto Loader may have read.
    return f"{topic}-{timestamp}-{uuid4().hex[:8]}.json"


def upload_batch(workspace, volume_root, topic, records):
    filename = make_filename(topic)
    ndjson = "".join(f"{record.value().decode('utf-8')}\n" for record in records)
    workspace.files.upload(
        f"{volume_root}/{topic.rsplit('.', 1)[-1]}/{filename}",
        io.BytesIO(ndjson.encode("utf-8")),
        overwrite=False,
    )
    return filename


def offsets_for(records):
    latest = {}
    for record in records:
        key = (record.topic(), record.partition())
        latest[key] = max(latest.get(key, 0), record.offset() + 1)
    return [TopicPartition(topic, partition, offset) for (topic, partition), offset in latest.items()]


def flush(consumer, workspace, volume_root, topic, records, crash_after_upload):
    filename = upload_batch(workspace, volume_root, topic, records)
    print(f"Uploaded {len(records)} {topic} records to {filename}")

    if crash_after_upload:
        raise SystemExit("Simulated crash after upload; offsets were not committed.")

    offsets = offsets_for(records)
    consumer.commit(offsets=offsets, asynchronous=False)
    records.clear()
    committed = ", ".join(f"{offset.topic}[{offset.partition}]={offset.offset}" for offset in offsets)
    print(f"Committed offsets: {committed}")


def main():
    load_dotenv()

    parser = argparse.ArgumentParser()
    parser.add_argument("--group-id", default="qsr-bridge")
    parser.add_argument("--batch-size", type=int, default=50)
    parser.add_argument("--flush-seconds", type=float, default=10)
    parser.add_argument("--from-beginning", action="store_true")
    parser.add_argument("--crash-after-upload", action="store_true")
    parser.add_argument("--volume-root", default=os.getenv("DATABRICKS_VOLUME_ROOT", DEFAULT_VOLUME_ROOT))
    args = parser.parse_args()

    if args.batch_size < 1 or args.flush_seconds <= 0:
        parser.error("--batch-size must be positive and --flush-seconds must be greater than zero")

    workspace = WorkspaceClient(
        host=os.environ["DATABRICKS_HOST"],
        token=os.environ["DATABRICKS_TOKEN"],
    )
    consumer = Consumer({
        "bootstrap.servers": "localhost:9092",
        "group.id": args.group_id,
        "auto.offset.reset": "earliest" if args.from_beginning else "latest",
        "enable.auto.commit": False,
    })
    consumer.subscribe(TOPICS)
    buffers = {topic: [] for topic in TOPICS}
    buffered_at = {topic: None for topic in TOPICS}

    print("Bridge consumer started. Press Ctrl+C to stop.")
    try:
        while True:
            deadlines = [
                args.flush_seconds - (time.monotonic() - started)
                for started in buffered_at.values() if started is not None
            ]
            message = consumer.poll(min(1.0, max(0.0, min(deadlines, default=1.0))))

            if message is not None:
                if message.error():
                    print(f"Kafka error: {message.error()}")
                else:
                    topic = message.topic()
                    if not buffers[topic]:
                        buffered_at[topic] = time.monotonic()
                    buffers[topic].append(message)

                    if len(buffers[topic]) >= args.batch_size:
                        flush(consumer, workspace, args.volume_root, topic, buffers[topic], args.crash_after_upload)
                        buffered_at[topic] = None

            now = time.monotonic()
            for topic, records in buffers.items():
                if records and now - buffered_at[topic] >= args.flush_seconds:
                    flush(consumer, workspace, args.volume_root, topic, records, args.crash_after_upload)
                    buffered_at[topic] = None

    except KeyboardInterrupt:
        print("Stopping bridge...")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
