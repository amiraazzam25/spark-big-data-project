"""Standalone Python Kafka Consumer for Earthquake Alert Router."""
import argparse
import json
import subprocess
import sys

DEFAULT_KAFKA_CONSUMER_BAT = r"C:\kafka\bin\windows\kafka-console-consumer.bat"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--topic", default="quake-events")
    parser.add_argument("--from-beginning", action="store_true", help="Read from earliest offset")
    parser.add_argument("--max-messages", type=int, default=0, help="Stop after N messages (0 = continuous)")
    parser.add_argument("--consumer-bin", default=DEFAULT_KAFKA_CONSUMER_BAT)
    args = parser.parse_args()

    cmd = [args.consumer_bin, "--bootstrap-server", args.bootstrap, "--topic", args.topic]
    if args.from_beginning:
        cmd.append("--from-beginning")
    if args.max_messages > 0:
        cmd.extend(["--max-messages", str(args.max_messages)])

    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    try:
        assert proc.stdout is not None
        for line in proc.stdout:
            line = line.strip()
            if not line:
                continue
            try:
                event = json.loads(line)
                props = event.get("properties") or {}
                mag = props.get("mag", event.get("mag"))
                place = props.get("place", event.get("place", "Unknown"))
                eid = event.get("id", "?")
                print(f"[{eid}] mag={mag} | place={place}")
            except json.JSONDecodeError:
                print(line)
    except KeyboardInterrupt:
        pass
    finally:
        proc.terminate()


if __name__ == "__main__":
    main()
