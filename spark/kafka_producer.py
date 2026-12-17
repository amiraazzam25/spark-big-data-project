"""Standalone Python Kafka Producer for Earthquake Alert Router.

Supports:
- Live USGS API polling (--mode live) with automatic offline fallback
- Offline GeoJSON replay (--mode offline)
- Interactive manual earthquake input (--mode interactive)
- Local duplicate detection with TTL (--state-file)
- Retry handling with exponential backoff
- Reset mechanism (--reset)
"""
import argparse
import json
import math
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

USGS_LIVE_URL = "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/all_hour.geojson"
DEFAULT_KAFKA_PRODUCER_BAT = r"C:\kafka\bin\windows\kafka-console-producer.bat"


def load_seen_ids(state_file: Path, ttl_seconds: int) -> dict[str, float]:
    """Load non-expired seen event IDs from state file."""
    if not state_file.exists():
        return {}
    try:
        data = json.loads(state_file.read_text(encoding="utf-8"))
        now = time.time()
        return {k: v for k, v in data.items() if now - v < ttl_seconds}
    except (json.JSONDecodeError, OSError):
        return {}


def save_seen_ids(state_file: Path, seen: dict[str, float]) -> None:
    """Persist seen event IDs to state file."""
    state_file.parent.mkdir(parents=True, exist_ok=True)
    state_file.write_text(json.dumps(seen, indent=2), encoding="utf-8")


def normalize_feature(feature: dict) -> dict | None:
    """Normalize a USGS GeoJSON feature into the unified earthquake schema."""
    if not isinstance(feature, dict):
        return None
    props = feature.get("properties")
    if not isinstance(props, dict) or props.get("type") != "earthquake":
        return None
    event_id = feature.get("id")
    mag = props.get("mag")
    geom = feature.get("geometry")
    coords = geom.get("coordinates") if isinstance(geom, dict) else None
    if not isinstance(coords, list):
        coords = []
    depth = coords[2] if len(coords) > 2 else None
    event_time = props.get("time")
    if not event_id or mag is None or depth is None or event_time is None:
        return None
    try:
        mag_f = float(mag)
        depth_f = float(depth)
        time_i = int(event_time)
        lon_f = float(coords[0]) if len(coords) > 0 else 0.0
        lat_f = float(coords[1]) if len(coords) > 1 else 0.0
    except (TypeError, ValueError):
        return None
    if not (math.isfinite(mag_f) and math.isfinite(depth_f)):
        return None
    return {
        "id": str(event_id),
        "properties": {
            "mag": mag_f,
            "place": str(props.get("place") or "Unknown"),
            "time": time_i,
            "type": "earthquake",
        },
        "geometry": {
            "coordinates": [lon_f, lat_f, depth_f]
        },
    }


def send_to_kafka(
    records: list[dict],
    bootstrap: str,
    topic: str,
    producer_bin: str,
    retries: int = 3,
    retry_delay: float = 2.0,
) -> bool:
    """Send normalized JSON records to Kafka with retry handling."""
    if not records:
        return True
    payload = "\n".join(json.dumps(r, separators=(",", ":"), allow_nan=False) for r in records) + "\n"
    cmd = [producer_bin, "--bootstrap-server", bootstrap, "--topic", topic]

    for attempt in range(1, retries + 1):
        try:
            proc = subprocess.run(
                cmd,
                input=payload,
                text=True,
                capture_output=True,
                timeout=30,
            )
            if proc.returncode == 0:
                return True
            print(f"[Attempt {attempt}/{retries}] Kafka producer failed: {proc.stderr.strip()}", file=sys.stderr)
        except (subprocess.SubprocessError, OSError) as exc:
            print(f"[Attempt {attempt}/{retries}] Error invoking Kafka producer: {exc}", file=sys.stderr)
        if attempt < retries:
            time.sleep(retry_delay * attempt)
    return False


def fetch_usgs_live(url: str, timeout: int = 15) -> dict:
    """Fetch live USGS GeoJSON feed."""
    req = urllib.request.Request(url, headers={"User-Agent": "EarthquakeAlertRouter/1.0"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def load_geojson_file(path: Path) -> dict:
    """Load a saved USGS GeoJSON file."""
    return json.loads(path.read_text(encoding="utf-8-sig"))


def process_geojson(
    data: dict,
    seen: dict[str, float],
    bootstrap: str,
    topic: str,
    producer_bin: str,
    retries: int,
    ttl_seconds: int = 7200,
) -> int:
    """Filter, deduplicate (including within-batch), and publish earthquake records to Kafka."""
    now = time.time()
    expired = [k for k, v in seen.items() if now - v >= ttl_seconds]
    for k in expired:
        del seen[k]

    features = data.get("features", []) if data.get("type") == "FeatureCollection" else [data]
    to_send = []
    batch_ids: set[str] = set()
    for feat in features:
        norm = normalize_feature(feat)
        if not norm:
            continue
        eid = norm["id"]
        if eid in seen or eid in batch_ids:
            continue
        batch_ids.add(eid)
        to_send.append(norm)

    if not to_send:
        print("No new earthquake records to send (all duplicates or filtered).")
        return 0

    if send_to_kafka(to_send, bootstrap, topic, producer_bin, retries=retries):
        for norm in to_send:
            seen[norm["id"]] = now
        print(f"Sent {len(to_send)} new earthquake record(s) to topic '{topic}'.")
        return len(to_send)
    return 0


def run_interactive(seen: dict[str, float], args) -> None:
    """Prompt user for manual earthquake events and publish them to Kafka."""
    print("Interactive Earthquake Producer (type 'quit' at ID prompt to exit)")
    while True:
        try:
            eid = input("Event ID (e.g. manual-001): ").strip()
            if not eid or eid.lower() == "quit":
                break
            mag = float(input("Magnitude (e.g. 4.8): ").strip())
            depth = float(input("Depth in km (e.g. 10.5): ").strip())
            place = input("Place (e.g. Cairo, Egypt): ").strip() or "Manual Entry"
        except (ValueError, EOFError):
            print("Invalid input, try again.")
            continue

        feature = {
            "id": eid,
            "properties": {
                "mag": mag,
                "place": place,
                "time": int(time.time() * 1000),
                "type": "earthquake",
            },
            "geometry": {"coordinates": [0.0, 0.0, depth]},
        }
        process_geojson(feature, seen, args.bootstrap, args.topic, args.producer_bin, args.retries, args.ttl)
        save_seen_ids(Path(args.state_file), seen)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=["live", "offline", "interactive"], default="offline")
    parser.add_argument("--file", default="data/usgs-all-hour.geojson", help="GeoJSON file for offline/fallback mode")
    parser.add_argument("--url", default=USGS_LIVE_URL, help="USGS live feed URL")
    parser.add_argument("--interval", type=int, default=60, help="Polling interval in seconds for live mode")
    parser.add_argument("--once", action="store_true", help="Run live polling once and exit")
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--topic", default="quake-events")
    parser.add_argument("--producer-bin", default=DEFAULT_KAFKA_PRODUCER_BAT)
    parser.add_argument("--state-file", default="checkpoints/seen_ids.json")
    parser.add_argument("--ttl", type=int, default=7200, help="Duplicate cache TTL in seconds (default 2h)")
    parser.add_argument("--retries", type=int, default=3, help="Kafka producer retry attempts")
    parser.add_argument("--reset", action="store_true", help="Clear duplicate cache state before running")
    args = parser.parse_args()

    state_path = Path(args.state_file)
    if args.reset and state_path.exists():
        state_path.unlink()
        print(f"Reset duplicate cache: {state_path}")

    seen = load_seen_ids(state_path, args.ttl)

    if args.mode == "offline":
        data = load_geojson_file(Path(args.file))
        process_geojson(data, seen, args.bootstrap, args.topic, args.producer_bin, args.retries)
        save_seen_ids(state_path, seen)
    elif args.mode == "interactive":
        run_interactive(seen, args)
    elif args.mode == "live":
        while True:
            try:
                data = fetch_usgs_live(args.url)
            except (urllib.error.URLError, TimeoutError, OSError) as exc:
                print(f"Live API failed ({exc}), falling back to {args.file}", file=sys.stderr)
                data = load_geojson_file(Path(args.file))
            process_geojson(data, seen, args.bootstrap, args.topic, args.producer_bin, args.retries, args.ttl)
            save_seen_ids(state_path, seen)
            if args.once:
                break
            time.sleep(args.interval)


if __name__ == "__main__":
    main()
