"""Optional integration test. Writes one unique test topic to a local broker."""

import json
import os
import sqlite3
import subprocess
import sys
import uuid
from contextlib import closing
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "spark"))
CONNECTOR = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.2.4"


def main():
    if os.name == "nt":
        sys.path.insert(0, str(ROOT / "windows"))
        from services import RT

        command = [
            sys.executable,
            str(ROOT / "spark/earthquake.py"),
            "--windows-runtime",
            str(RT),
        ]
    else:
        command = [
            "spark-submit",
            "--master",
            "local[2]",
            "--packages",
            CONNECTOR,
            str(ROOT / "spark/earthquake.py"),
        ]
    from earthquake import ensure_topics
    from kafka import KafkaProducer

    broker = "127.0.0.1:9092"
    name = "quake-test-" + uuid.uuid4().hex[:10]
    ensure_topics(broker, [name])
    events = json.loads(
        (ROOT / "data/usgs-all-day.geojson").read_text(encoding="utf8")
    )["features"]
    with closing(KafkaProducer(bootstrap_servers=broker, acks="all")) as producer:
        messages = [producer.send(name, value=json.dumps(e).encode()) for e in events]
        messages.append(producer.send(name, value=b"bad json"))
        for message in messages:
            message.get(timeout=30)
    home = ROOT / "results" / name
    home.mkdir(parents=True)
    for i in (1, 2):
        log = home / f"run-{i}.log"
        print(f"Run {i} | {log}", flush=True)
        with log.open("w") as f:
            subprocess.run(
                command + ["--once", "--topic", name, "--home", str(home)],
                stdout=f,
                stderr=f,
                check=True,
            )
        with closing(sqlite3.connect(home / "quakes.sqlite")) as db:
            counts = dict(
                db.execute("select level,count(*) from events group by level")
            )
            aggregate = dict(
                db.execute(
                    "select level,sum(earthquake_count) from windows group by level"
                )
            )
            rejected = dict(
                db.execute("select reason,count(*) from rejects group by reason")
            )
            print(counts, aggregate, rejected, flush=True)
            if counts != aggregate or counts != {"LOW": 197, "MEDIUM": 55, "HIGH": 24}:
                raise AssertionError("Unexpected event or window counts")
            if rejected != {"Not an earthquake": 1, "Missing ID or malformed JSON": 1}:
                raise AssertionError("Unexpected rejected records")
    print("PASS | Both runs produced 276 earthquakes and 2 rejected records.")


if __name__ == "__main__":
    main()
