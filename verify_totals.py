import argparse
import json
from pathlib import Path

import duckdb


AUDIT_PATH = Path("data/etl_audit.json")
SILVER_ROOT = Path("data/silver")
PROCESSED_ROOT = Path("data/processed")
REPORT_PATH = Path("data/verification_report.json")
TOPICS = (
    "payments",
    "bank_responses",
    "settlements",
    "device_telemetry",
    "clickstream",
)


def read_event_ids(paths):
    event_ids = []
    for path in paths:
        with path.open(encoding="utf-8") as records:
            for line_number, line in enumerate(records, start=1):
                if not line.strip():
                    continue
                try:
                    record = json.loads(line)
                except json.JSONDecodeError as error:
                    raise ValueError(
                        f"Invalid JSON in {path} at line {line_number}"
                    ) from error
                event_id = record.get("event_id")
                if event_id:
                    event_ids.append(event_id)
    return event_ids


def parquet_event_ids(topic):
    files = sorted((SILVER_ROOT / topic).glob("*.parquet"))
    if not files:
        raise FileNotFoundError(
            f"Silver Parquet files for {topic} are missing; run etl.py first."
        )
    connection = duckdb.connect()
    try:
        quoted = ", ".join(
            "'" + path.resolve().as_posix().replace("'", "''") + "'"
            for path in files
        )
        rows = connection.execute(
            f"SELECT event_id FROM read_parquet([{quoted}]) "
            "WHERE event_id IS NOT NULL"
        ).fetchall()
    finally:
        connection.close()
    return {row[0] for row in rows}


def main():
    parser = argparse.ArgumentParser(
        description="Check batch accounting and compare batch with streaming records."
    )
    parser.add_argument(
        "--require-stream-match",
        action="store_true",
        help="Fail unless batch valid and Query A streaming event IDs match exactly.",
    )
    args = parser.parse_args()
    if not AUDIT_PATH.is_file():
        raise FileNotFoundError(f"ETL audit is missing: {AUDIT_PATH}; run etl.py first.")

    audit = json.loads(AUDIT_PATH.read_text(encoding="utf-8"))
    report = {"topics": {}, "batch_identity_holds": True}
    for topic in TOPICS:
        if topic not in audit:
            raise ValueError(f"ETL audit is missing topic totals for {topic}")
        counts = audit[topic]
        accounted = counts["valid"] + counts["quarantined"] + counts["duplicates"]
        identity_holds = counts["input"] == accounted
        if not identity_holds:
            report["batch_identity_holds"] = False
            raise AssertionError(
                f"{topic}: input {counts['input']} != valid {counts['valid']} "
                f"+ quarantined {counts['quarantined']} "
                f"+ duplicates {counts['duplicates']}"
            )

        batch_ids = parquet_event_ids(topic)
        stream_paths = sorted(
            (PROCESSED_ROOT / topic).glob("part-*.json")
        )
        streaming_ids_list = read_event_ids(stream_paths)
        streaming_ids = set(streaming_ids_list)
        shared_ids = batch_ids & streaming_ids
        comparison = {
            **counts,
            "accounted": accounted,
            "identity_holds": identity_holds,
            "batch_valid_event_ids": len(batch_ids),
            "streaming_clean_event_ids": len(streaming_ids),
            "streaming_duplicate_ids": len(streaming_ids_list) - len(streaming_ids),
            "event_ids_in_both": len(shared_ids),
            "batch_only_event_ids": len(batch_ids - streaming_ids),
            "streaming_only_event_ids": len(streaming_ids - batch_ids),
            "batch_and_stream_match": batch_ids == streaming_ids,
        }
        report["topics"][topic] = comparison
        print(
            f"[{topic}] input={counts['input']} = valid {counts['valid']} "
            f"+ quarantined {counts['quarantined']} "
            f"+ duplicates {counts['duplicates']}; "
            f"batch IDs={len(batch_ids)}, stream IDs={len(streaming_ids)}, "
            f"shared={len(shared_ids)}"
        )
        if args.require_stream_match and batch_ids != streaming_ids:
            report["batch_and_stream_match"] = False
            raise AssertionError(
                f"{topic}: batch and streaming event IDs differ; "
                "check that Query A and batch ETL processed the same Kafka range."
            )

    REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    REPORT_PATH.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(f"Verification report written to {REPORT_PATH}")


if __name__ == "__main__":
    main()
