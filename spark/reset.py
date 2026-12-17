"""Reset script for Earthquake Alert Router.

Clears local duplicate cache, Spark streaming checkpoints, and optionally
deletes and recreates the Kafka topic.
"""
import argparse
import shutil
import subprocess
import sys
from pathlib import Path

DEFAULT_KAFKA_TOPICS_BAT = r"C:\kafka\bin\windows\kafka-topics.bat"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state-file", default="checkpoints/seen_ids.json")
    parser.add_argument("--checkpoint-dir", default="checkpoints/quake-events")
    parser.add_argument("--reset-kafka", action="store_true", help="Delete and recreate the Kafka topic")
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--topic", default="quake-events")
    parser.add_argument("--topics-bin", default=DEFAULT_KAFKA_TOPICS_BAT)
    parser.add_argument("-y", "--yes", action="store_true", help="Skip confirmation prompt")
    args = parser.parse_args()

    state_path = Path(args.state_file)
    cp_path = Path(args.checkpoint_dir)
    repo_root = Path.cwd().resolve()
    for target in (state_path, cp_path):
        resolved = target.resolve()
        if resolved == repo_root or repo_root not in resolved.parents:
            print(f"Refusing to delete path outside repository root: {target}", file=sys.stderr)
            sys.exit(1)
    if cp_path.resolve() in {repo_root / "data", repo_root / "spark", repo_root / "nifi", repo_root / "docs"}:
        print(f"Refusing to delete protected directory: {cp_path}", file=sys.stderr)
        sys.exit(1)

    if not args.yes:
        ans = input(f"Reset '{state_path}' and '{cp_path}'? [y/N]: ").strip().lower()
        if ans not in {"y", "yes"}:
            print("Aborted.")
            return
    if state_path.exists():
        state_path.unlink()
        print(f"Removed duplicate cache: {state_path}")
    else:
        print(f"Duplicate cache not found (already clean): {state_path}")

    cp_path = Path(args.checkpoint_dir)
    if cp_path.exists():
        shutil.rmtree(cp_path)
        print(f"Removed Spark checkpoint: {cp_path}")
    else:
        print(f"Spark checkpoint not found (already clean): {cp_path}")

    if args.reset_kafka:
        del_cmd = [args.topics_bin, "--delete", "--topic", args.topic, "--bootstrap-server", args.bootstrap]
        subprocess.run(del_cmd, check=False)
        create_cmd = [
            args.topics_bin, "--create", "--if-not-exists",
            "--topic", args.topic, "--bootstrap-server", args.bootstrap,
            "--partitions", "1", "--replication-factor", "1",
        ]
        res = subprocess.run(create_cmd, check=False)
        if res.returncode == 0:
            print(f"Recreated Kafka topic: {args.topic}")
        else:
            print("Failed to recreate Kafka topic.", file=sys.stderr)
            sys.exit(res.returncode)


if __name__ == "__main__":
    main()
