import ctypes
import shutil
import subprocess as sp
import sys
import uuid

from kafka import KafkaConsumer, TopicPartition
from pipeline import processors, route, setup, state
from services import JAVA, ROOT, RT, N, nifi_cmd, port, wait


def running():
    flag = RT / "running"
    if not flag.exists():
        return False
    pid = int(flag.read_text())
    kernel = ctypes.windll.kernel32
    kernel.OpenProcess.restype = ctypes.c_void_p
    kernel.WaitForSingleObject.argtypes = [ctypes.c_void_p, ctypes.c_uint32]
    kernel.CloseHandle.argtypes = [ctypes.c_void_p]
    handle = kernel.OpenProcess(0x100000, False, pid)
    if not handle:
        return False
    try:
        return kernel.WaitForSingleObject(handle, 0) == 258
    finally:
        kernel.CloseHandle(handle)


def live():
    route("quake-events", True)
    if not running():
        (RT / "stop.spark").unlink(missing_ok=True)
        with (RT / "live.log").open("ab") as f:
            p = sp.Popen(
                [
                    sys.executable,
                    "-u",
                    str(ROOT / "spark/earthquake.py"),
                    "--home",
                    str(ROOT / "results"),
                    "--windows-runtime",
                    str(RT),
                    "--checkpoint",
                    str(RT / "checkpoints/monitor"),
                ],
                cwd=ROOT,
                stdout=f,
                stderr=f,
                stdin=sp.DEVNULL,
                creationflags=sp.CREATE_NO_WINDOW | sp.CREATE_NEW_PROCESS_GROUP,
            )

        def ready():
            if p.poll() is not None:
                raise RuntimeError("Spark failed. Check " + str(RT / "live.log"))
            return running() and port(8765)

        wait(ready, 100)
    print("Live USGS stream running. NiFi polls every minute.")
    print("NiFi   http://127.0.0.1:18080/nifi/")
    print("Spark  http://127.0.0.1:4040/StreamingQuery/")
    print("Dashboard  http://127.0.0.1:8765/")
    print("Output", ROOT / "results/Live.csv")
    print("You can close this window. Run Stop.cmd to end the services.")


def stop():
    if port(18080) and (RT / "nifi.pid").exists():
        for name in ["InvokeHTTP", "GetFile"]:
            state(processors()[name], "STOPPED")
    if running():
        print("Stopping Spark...", flush=True)
        (RT / "stop.spark").touch()
        wait(lambda: not running(), 45)
    if (RT / "nifi.pid").exists():
        print("Stopping NiFi...", flush=True)
        with (RT / "nifi.log").open("ab") as log:
            sp.run(
                [JAVA] + nifi_cmd("stop"),
                cwd=N,
                timeout=100,
                stdout=log,
                stderr=log,
                check=False,
            )
        wait(lambda: not port(18080) and not port(4557), 70)
        (RT / "nifi.pid").unlink(missing_ok=True)
    if (RT / "kafka.pid").exists():
        print("Stopping Kafka...", flush=True)
        (RT / "stop.kafka").touch()
        wait(lambda: not port(9092) and not port(9093), 45)
        (RT / "kafka.pid").unlink(missing_ok=True)
    print("Stopped.")


def demo():
    resume = running()
    name = "quake-demo-" + uuid.uuid4().hex[:10]
    try:
        route(name, False)
        c = KafkaConsumer(bootstrap_servers="127.0.0.1:9092", enable_auto_commit=False)
        try:
            part = TopicPartition(name, 0)
            wait(lambda: c.end_offsets([part])[part] >= 7, 60)
        finally:
            c.close()
        print("Running the saved USGS sample...", flush=True)
        with (RT / "demo-spark.log").open("w") as errors:
            sp.run(
                [
                    sys.executable,
                    "-u",
                    str(ROOT / "spark/earthquake.py"),
                    "--once",
                    "--topic",
                    name,
                    "--windows-runtime",
                    str(RT),
                    "--home",
                    str(RT / "demos" / name),
                ],
                cwd=ROOT,
                check=True,
                stderr=errors,
            )
        import csv
        from collections import Counter

        sample = RT / "demos" / name / "Live.csv"
        with sample.open(encoding="utf-8-sig") as f:
            counts = Counter()
            for row in csv.DictReader(f):
                counts[row["level"]] += int(row["earthquake_count"])
        if counts != Counter(LOW=6, MEDIUM=1):
            raise ValueError(str(counts))
        (ROOT / "results").mkdir(exist_ok=True)
        shutil.copyfile(sample, ROOT / "results/Demo.csv")
        print("PASS | 7 earthquakes | LOW 6 | MEDIUM 1 | HIGH 0")
        print("Output", ROOT / "results/Demo.csv")
    finally:
        if resume:
            live()


if __name__ == "__main__":
    mode = sys.argv[1]
    if mode == "stop":
        stop()
    else:
        setup()
        if mode == "live":
            live()
        elif mode == "demo":
            demo()
