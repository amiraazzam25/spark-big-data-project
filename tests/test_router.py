"""Regression tests using the repository's two USGS snapshots and local Spark."""

import json
import os
import sys
import tempfile
import unittest
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "spark"))
runtime = None
if os.name == "nt":
    sys.path.insert(0, str(ROOT / "windows"))
    from services import RT as runtime

from earthquake import Store, manual_feature, parse, spark_session, windows
from monitor import snapshot

CAIRO = {
    "place": "Cairo test site",
    "longitude": 31.24,
    "latitude": 30.04,
    "depth": 12,
    "magnitude": 4.5,
}


class SimulationTests(unittest.TestCase):
    def test_geometry_and_unique_ids(self):
        event = manual_feature(CAIRO)
        self.assertEqual(event["geometry"]["coordinates"], [31.24, 30.04, 12])
        self.assertNotEqual(event["id"], manual_feature(CAIRO)["id"])

    def test_reject_bad_input(self):
        for key, val in [
            ("magnitude", 99),
            ("depth", float("nan")),
            ("latitude", False),
            ("longitude", 181),
            ("place", "  "),
            ("depth", None),
        ]:
            with self.subTest(key=key), self.assertRaises(ValueError):
                manual_feature({**CAIRO, key: val})


class RouterTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = spark_session(runtime)

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def parse_rows(self, records):
        # Use SQL literals so the test exercises Spark's JSON parser without a Python worker.
        values = ",".join(f"unbase64('{encoded(row)}')" for row in records)
        sql = f"SELECT 'test' AS topic, 0 AS partition, posexplode(array({values})) AS (offset, value)"
        return parse(self.spark.sql(sql))

    def feed(self, span):
        records = json.loads(
            (ROOT / f"data/usgs-all-{span}.geojson").read_text(encoding="utf-8")
        )["features"]
        return self.parse_rows([json.dumps(f) for f in records])

    def test_day(self):
        rows = self.feed("day").select("reason", "level").collect()
        self.assertEqual(len(rows), 277)
        self.assertEqual([r.reason for r in rows if r.reason], ["Not an earthquake"])
        self.assertEqual(
            Counter(r.level for r in rows if not r.reason),
            Counter(LOW=197, MEDIUM=55, HIGH=24),
        )

    def test_hour_and_replay(self):
        events = self.feed("hour")
        frame = windows(events)
        with tempfile.TemporaryDirectory() as folder:
            store = Store(folder, "test")
            for n in range(2):
                store.save_events(events, n)
                store.save_windows(frame, n)
            result = snapshot(store, "test")
            self.assertEqual(result["counts"], {"LOW": 6, "MEDIUM": 1})
            self.assertEqual(sum(r["earthquake_count"] for r in result["windows"]), 7)
            depths = {
                (r["start_utc"], r["level"]): r["avg_depth_km"]
                for r in result["windows"]
            }
            self.assertEqual(depths["2026-12-07 16:45:00", "LOW"], 3)
            self.assertEqual(depths["2026-12-07 16:45:00", "MEDIUM"], 10)
            self.assertEqual(depths["2026-12-07 17:15:00", "LOW"], 13.08)

    def test_boundaries_and_rejects(self):
        records = [
            manual_feature(dict(CAIRO, magnitude=x)) for x in (2.49, 2.5, 4.49, 4.5)
        ]
        bad = [manual_feature(CAIRO) for _ in range(4)]
        bad[0]["properties"]["time"] = 9223372036854775807
        bad[1]["geometry"]["coordinates"][1] = 91
        bad[2]["geometry"]["coordinates"][2] = 1001
        bad[3]["properties"]["mag"] = 99
        rows = (
            self.parse_rows([json.dumps(r) for r in records + bad] + ["oops"])
            .orderBy("offset")
            .collect()
        )
        self.assertEqual(
            [r.level for r in rows if r.reason is None],
            ["LOW", "MEDIUM", "MEDIUM", "HIGH"],
        )
        self.assertEqual(
            [r.reason for r in rows[4:]],
            [
                "Bad timestamp",
                "Invalid coordinates",
                "Invalid depth",
                "Invalid magnitude",
                "Missing ID or malformed JSON",
            ],
        )
        self.assertTrue(all(r.event_time is None for r in rows[4:]))


def encoded(text):
    import base64

    return base64.b64encode(text.encode()).decode("ascii")
