"""Earthquake Alert Router. Start Kafka first, then run this file with spark-submit."""

import argparse
import csv
import math
import os
import sqlite3
import time
import uuid
from contextlib import closing
from pathlib import Path

from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from quake_stream import SCHEMA

MANUAL = "quake-manual"
COLUMNS = (
    "start_utc",
    "end_utc",
    "level",
    "magnitude_band",
    "earthquake_count",
    "avg_depth_km",
)


def ensure_topics(broker, names):
    """Create missing topics without modifying any existing partitions or messages."""
    admin = KafkaAdminClient(bootstrap_servers=broker, request_timeout_ms=15000)
    try:
        existing = set(admin.list_topics())
        for name in sorted(set(names) - existing):
            try:
                admin.create_topics(
                    [NewTopic(name, num_partitions=1, replication_factor=1)]
                )
            except TopicAlreadyExistsError:
                pass
        missing = set(names) - set(admin.list_topics())
        if missing:
            raise RuntimeError(f"Missing Kafka topics: {missing}")
    finally:
        admin.close()


def manual_feature(data):
    if not isinstance(data, dict):
        raise TypeError("Expected a JSON object.")
    place = data.get("place")
    if not isinstance(place, str) or not 1 <= len(place.strip()) <= 100:
        raise ValueError("Enter a location of 1 to 100 characters.")

    def number(key, lower, upper):
        x = data.get(key)
        if (
            type(x) not in (int, float)
            or not lower <= x <= upper
            or not math.isfinite(x)
        ):
            raise ValueError(f"{key.capitalize()} must be between {lower} and {upper}.")
        return float(x)

    return {
        "type": "Feature",
        "id": "manual-" + uuid.uuid4().hex,
        "properties": {
            "type": "earthquake",
            "time": int(time.time() * 1000),
            "place": place.strip(),
            "mag": number("magnitude", -5, 12),
        },
        "geometry": {
            "type": "Point",
            "coordinates": [
                number("longitude", -180, 180),
                number("latitude", -90, 90),
                number("depth", -20, 1000),
            ],
        },
    }


def parse(source):
    """Keep source offsets so that a failed batch can be replayed safely."""
    e = source.select(
        "topic",
        "partition",
        "offset",
        F.from_json(F.col("value").cast("string"), SCHEMA).alias("f"),
    )
    cols = e.selectExpr(
        "topic",
        "partition",
        "offset",
        "trim(f.id) as id",
        "f.properties.type as kind",
        "f.properties.time as ms",
        "f.properties.place as place",
        "f.properties.mag as mag",
        "f.geometry.coordinates[0] as lon",
        "f.geometry.coordinates[1] as lat",
        "f.geometry.coordinates[2] as depth",
    )
    reason = (
        F.when(F.expr("id IS NULL OR id = ''"), "Missing ID or malformed JSON")
        .when(F.expr("kind IS NULL OR kind <> 'earthquake'"), "Not an earthquake")
        .when(
            F.expr("ms IS NULL OR ms < 0 OR ms > unix_timestamp() * 1000 + 300000"),
            "Bad timestamp",
        )
        .when(F.expr("mag IS NULL OR mag NOT BETWEEN -5 AND 12"), "Invalid magnitude")
        .when(
            F.expr(
                "lat IS NULL OR lon IS NULL OR lat NOT BETWEEN -90 AND 90 OR lon NOT BETWEEN -180 AND 180"
            ),
            "Invalid coordinates",
        )
        .when(
            F.expr("depth IS NULL OR depth NOT BETWEEN -20 AND 1000"), "Invalid depth"
        )
    )
    return (
        cols.withColumn("reason", reason)
        .withColumn(
            "level",
            F.when(F.col("mag") >= 4.5, "HIGH")
            .when(F.col("mag") >= 2.5, "MEDIUM")
            .otherwise("LOW"),
        )
        .withColumn(
            "event_time",
            F.expr("CASE WHEN reason IS NULL THEN timestamp_millis(ms) END"),
        )
    )


def windows(events):
    return (
        events.where("reason IS NULL")
        .withWatermark("event_time", "10 minutes")
        .groupBy("topic", F.window("event_time", "5 minutes"), "level")
        .agg(
            F.count("*").alias("earthquake_count"),
            F.round(F.avg("depth"), 3).alias("avg_depth_km"),
        )
        .selectExpr(
            "topic",
            "cast(window.start as string) as start_utc",
            "cast(window.end as string) as end_utc",
            "level",
            """CASE level WHEN 'LOW' THEN 'Below 2.5' WHEN 'MEDIUM' THEN
                        '2.5 to below 4.5' ELSE '4.5 or higher' END as magnitude_band""",
            "earthquake_count",
            "avg_depth_km",
        )
    )


class Store:
    """Two small, restart-safe materialized views for the local dashboard."""

    def __init__(self, home, topic):
        self.home, self.topic = Path(home), topic
        self.home.mkdir(parents=True, exist_ok=True)
        self.db = self.home / "quakes.sqlite"
        with closing(self.connect()) as db:
            db.executescript("""
            PRAGMA journal_mode=WAL;
            CREATE TABLE IF NOT EXISTS events(
              topic TEXT, id TEXT, ms INTEGER, place TEXT, mag REAL, lon REAL, lat REAL,
              depth REAL, level TEXT, PRIMARY KEY(topic,id));
            CREATE TABLE IF NOT EXISTS rejects(
              topic TEXT, part INTEGER, pos INTEGER, reason TEXT, PRIMARY KEY(topic,part,pos));
            CREATE TABLE IF NOT EXISTS windows(
              topic TEXT, start_utc TEXT, end_utc TEXT, level TEXT, magnitude_band TEXT,
              earthquake_count INTEGER, avg_depth_km REAL, PRIMARY KEY(topic,start_utc,level));
            CREATE INDEX IF NOT EXISTS latest ON events(topic,ms);
            """)

    def connect(self):
        return sqlite3.connect(self.db, timeout=15)

    def save_events(self, df, batch):
        rows = df.drop("event_time").collect()
        with closing(self.connect()) as db, db:
            for r in rows:
                if r.reason:
                    db.execute(
                        "INSERT OR IGNORE INTO rejects VALUES(?,?,?,?)",
                        (r.topic, r.partition, r.offset, r.reason),
                    )
                else:
                    cur = db.execute(
                        "INSERT OR IGNORE INTO events VALUES(?,?,?,?,?,?,?,?,?)",
                        (
                            r.topic,
                            r.id,
                            r.ms,
                            r.place,
                            r.mag,
                            r.lon,
                            r.lat,
                            r.depth,
                            r.level,
                        ),
                    )
                    if cur.rowcount and r.level == "HIGH":
                        print(
                            f"ALERT | {r.topic} | M{r.mag} | {r.place} | {r.id}",
                            flush=True,
                        )
        print(f"Events batch {batch} | {len(rows)} records", flush=True)

    def save_windows(self, df, batch):
        rows = df.collect()
        if not rows:
            return
        with closing(self.connect()) as db, db:
            db.executemany("INSERT OR REPLACE INTO windows VALUES(?,?,?,?,?,?,?)", rows)
            for name in sorted({r.topic for r in rows}):
                path = self.home / ("Manual.csv" if name == MANUAL else "Live.csv")
                with path.with_suffix(".tmp").open(
                    "w", newline="", encoding="utf-8-sig"
                ) as out:
                    writer = csv.writer(out)
                    writer.writerow(COLUMNS)
                    writer.writerows(
                        db.execute(
                            "SELECT "
                            + ",".join(COLUMNS)
                            + " FROM windows WHERE topic=? ORDER BY start_utc,level",
                            (name,),
                        )
                    )
                try:
                    path.with_suffix(".tmp").replace(path)
                except PermissionError:
                    path.with_suffix(".tmp").replace(
                        path.with_name(path.stem + "-latest.csv")
                    )
                    print(f"Close {path.name} in Excel to resume normal exports.")
        print(f"Windows batch {batch} | {len(rows)} updates", flush=True)
        for row in sorted(rows)[:100]:
            print(*row, sep=" | ", flush=True)


def spark_session(runtime=None):
    builder = (
        SparkSession.builder.appName("Earthquake Alert Router")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.ui.showConsoleProgress", "false")
    )
    if runtime:
        cp = os.pathsep.join([str(runtime / "jars/*"), str(runtime / "bin")])
        builder = (
            builder.master("local[2]")
            .config("spark.driver.extraClassPath", cp)
            .config("spark.hadoop.fs.file.impl", "quake.WindowsFS")
            .config(
                "spark.hadoop.fs.AbstractFileSystem.file.impl",
                "quake.WindowsFS$Context",
            )
            .config(
                "spark.driver.extraJavaOptions",
                "-Duser.language=en -Duser.country=US -Duser.timezone=UTC",
            )
        )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def run(args):
    if args.topic == MANUAL or args.limit < 1:
        raise ValueError("Choose a separate source topic and a positive offset limit.")
    names = [args.topic] if args.once else [args.topic, MANUAL]
    ensure_topics(args.bootstrap, names)
    store = Store(args.home, args.topic)
    spark = spark_session(args.windows_runtime)
    reader = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap)
        .option("subscribe", ",".join(names))
        .option("startingOffsets", "earliest")
    )
    if not args.once:
        reader = reader.option("maxOffsetsPerTrigger", args.limit)
    events = parse(reader.load())
    queries = []
    producer = server = None
    checkpoint = args.checkpoint or args.home / "checkpoints"
    try:
        # Each source maintains its own event-time watermark.
        jobs = [("events", events, store.save_events)]
        for topic, key in zip(names, ("source_windows", "manual_windows")):
            subset = events.where(F.col("topic") == topic)
            jobs.append((key, windows(subset), store.save_windows))
        for key, frame, sink in jobs:
            writer = (
                frame.writeStream.queryName(key)
                .outputMode("update")
                .option("checkpointLocation", (checkpoint / key).resolve().as_uri())
                .foreachBatch(sink)
            )
            if args.once:
                writer.trigger(once=True).start().awaitTermination()
            else:
                queries.append(writer.trigger(processingTime="5 seconds").start())
        if args.once:
            return
        from monitor import serve

        producer = KafkaProducer(
            bootstrap_servers=args.bootstrap, acks="all", max_block_ms=10000
        )
        server = serve(store, producer, manual_feature, MANUAL, queries, args.port)
        print(
            f"Dashboard http://127.0.0.1:{args.port}/ | Spark {spark.sparkContext.uiWebUrl}",
            flush=True,
        )
        if args.windows_runtime:
            (args.windows_runtime / "running").write_text(str(os.getpid()))
        while not spark.streams.awaitAnyTermination(1):
            if args.windows_runtime and (args.windows_runtime / "stop.spark").exists():
                break
    finally:
        if server:
            server.shutdown()
            server.server_close()
        if producer:
            producer.close(timeout=5)
        for q in queries:
            if q.isActive:
                q.stop()
        if args.windows_runtime and not args.once:
            (args.windows_runtime / "running").unlink(missing_ok=True)
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap", default="127.0.0.1:9092")
    parser.add_argument("--topic", default="quake-events")
    parser.add_argument("--home", type=Path, default=Path("results/monitor"))
    parser.add_argument("--checkpoint", type=Path)
    parser.add_argument("--windows-runtime", type=Path)
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--limit", type=int, default=500)
    parser.add_argument(
        "--once", action="store_true", help="Read one available snapshot and exit."
    )
    run(parser.parse_args())
