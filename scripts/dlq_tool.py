#!/usr/bin/env python3
"""
DLQ Inspection and Recovery Tool for financial.transactions.dlq.

Usage (inside a pod or with port-forwarded Kafka):
  python3 scripts/dlq_tool.py inspect --bootstrap kafka:9092 --limit 20
  python3 scripts/dlq_tool.py replay-fixed --bootstrap kafka:9092 --account ACC-RECOVER-001 --amount 150.00
"""

from __future__ import annotations

import argparse
import json
import sys
import uuid
from datetime import datetime, timezone

from confluent_kafka import Consumer, KafkaError, Producer


def inspect_dlq(bootstrap: str, topic: str, limit: int, timeout_sec: float) -> None:
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": f"dlq-inspector-{uuid.uuid4().hex[:8]}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([topic])
    found = 0
    empty_polls = 0
    print(f"Inspecting DLQ topic '{topic}' on {bootstrap} (max {limit} messages)...")
    try:
        while found < limit and empty_polls < 5:
            msg = consumer.poll(timeout=timeout_sec)
            if msg is None:
                empty_polls += 1
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    empty_polls += 1
                    continue
                print(f"Kafka error: {msg.error()}", file=sys.stderr)
                break
            empty_polls = 0
            found += 1
            headers = {
                k: (v.decode("utf-8", errors="replace") if isinstance(v, (bytes, bytearray)) else str(v))
                for k, v in (msg.headers() or [])
            }
            val = msg.value().decode("utf-8", errors="replace") if msg.value() else ""
            print(f"\n--- DLQ Message #{found} (partition={msg.partition()}, offset={msg.offset()}) ---")
            print(f"Headers: {json.dumps(headers, indent=2)}")
            print(f"Body:    {val}")
    finally:
        consumer.close()
    print(f"\nTotal DLQ messages inspected: {found}")


def replay_fixed(bootstrap: str, target_topic: str, account_id: str, amount: str, event_id: str | None) -> None:
    producer = Producer({"bootstrap.servers": bootstrap, "acks": "all", "enable.idempotence": True})
    ev_id = event_id or f"dlq-recovered-{uuid.uuid4().hex[:8]}"
    payload = {
        "event_id": ev_id,
        "transaction_id": f"txn-recovered-{uuid.uuid4().hex[:8]}",
        "account_id": account_id,
        "event_type": "DEPOSIT",
        "amount": amount,
        "currency": "USD",
        "status": "COMPLETED",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "metadata": {"recovered_from_dlq": True},
    }
    producer.produce(
        topic=target_topic,
        key=account_id.encode("utf-8"),
        value=json.dumps(payload).encode("utf-8"),
    )
    producer.flush(timeout=10.0)
    print(f"Replayed repaired event_id={ev_id} for account={account_id} amount={amount} to '{target_topic}'.")


def main() -> None:
    parser = argparse.ArgumentParser(description="DLQ Inspection & Recovery CLI")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_ins = sub.add_parser("inspect", help="Read and display messages in the DLQ topic")
    p_ins.add_argument("--bootstrap", default="kafka:9092")
    p_ins.add_argument("--topic", default="financial.transactions.dlq")
    p_ins.add_argument("--limit", type=int, default=20)
    p_ins.add_argument("--timeout", type=float, default=1.0)

    p_rep = sub.add_parser("replay-fixed", help="Publish a repaired event back to financial.transactions")
    p_rep.add_argument("--bootstrap", default="kafka:9092")
    p_rep.add_argument("--topic", default="financial.transactions")
    p_rep.add_argument("--account", required=True)
    p_rep.add_argument("--amount", required=True)
    p_rep.add_argument("--event-id", default=None)

    args = parser.parse_args()
    if args.cmd == "inspect":
        inspect_dlq(args.bootstrap, args.topic, args.limit, args.timeout)
    elif args.cmd == "replay-fixed":
        replay_fixed(args.bootstrap, args.topic, args.account, args.amount, args.event_id)


if __name__ == "__main__":
    main()
