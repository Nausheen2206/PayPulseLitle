from kafka import KafkaAdminClient
from kafka.admin import NewTopic

from settings import KAFKA_BOOTSTRAP_SERVERS


TOPICS = (
    "payments",
    "bank_responses",
    "settlements",
    "device_telemetry",
    "clickstream",
    "quarantine",
    "alerts",
)
PARTITIONS = 3


def main():
    admin = KafkaAdminClient(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        client_id="paypulse-topic-initializer",
        request_timeout_ms=10000,
    )
    try:
        existing = set(admin.list_topics())
        missing = [
            NewTopic(
                name=topic,
                num_partitions=PARTITIONS,
                replication_factor=1,
            )
            for topic in TOPICS
            if topic not in existing
        ]
        if missing:
            results = admin.create_topics(
                new_topics=missing,
                validate_only=False,
                timeout_ms=15000,
            )
            for topic, futures in results.items():
                if not isinstance(futures, list):
                    futures = [futures]
                for future in futures:
                    if hasattr(future, "result"):
                        future.result()
                print(f"Created topic {topic} ({PARTITIONS} partitions)")

        for topic in TOPICS:
            partitions = admin.describe_topics([topic])[0]["partitions"]
            count = len(partitions)
            if count != PARTITIONS:
                raise RuntimeError(
                    f"Kafka topic {topic} has {count} partitions; "
                    f"expected {PARTITIONS}."
                )
            print(f"Verified topic {topic}: {count} partitions")
    finally:
        admin.close()


if __name__ == "__main__":
    main()
