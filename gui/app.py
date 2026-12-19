"""Earthquake Alert Router - Local Control Center & Live Dashboard GUI.

Zero-dependency Python HTTP server + process manager for:
  1. Apache Kafka (WSL Ubuntu, port 9092)
  2. Apache NiFi 1.28.1 (Windows, port 8443)
  3. PySpark Structured Streaming (spark/quake_stream.py)
  4. Test/manual event injection & live JSONL/Spark monitoring
"""
from __future__ import annotations

import collections
import glob
import http.server
import json
import os
import pathlib
import re
import shutil
import socket
import subprocess
import sys
import threading
import time
import urllib.parse
import urllib.request
import webbrowser
from typing import Any

GUI_DIR = pathlib.Path(__file__).resolve().parent
PARENT_DIR = GUI_DIR.parent
PROJECT_DIR = PARENT_DIR if (PARENT_DIR / "spark" / "quake_stream.py").exists() else (PARENT_DIR / "spark-big-data-project-main")
NIFI_DIR = pathlib.Path(r"H:\nifi-1.28.1")
NIFI_BAT = NIFI_DIR / "bin" / "run-nifi.bat"
NIFI_LOG = NIFI_DIR / "logs" / "nifi-app.log"

HOST = "127.0.0.1"
PORT = 8787

WSL_DISTRO = "Ubuntu"
WSL_JAVA_HOME = "/home/lenovo/.local/jdk-17"
WSL_KAFKA_HOME = "/home/lenovo/kafka_2.13-3.9.1"
WSL_PROJECT_DIR = "/mnt/h/projects spark/spark-big-data-project-main"


def check_port(port: int, host: str = "127.0.0.1", timeout: float = 0.35) -> bool:
    for fam, addr in ((socket.AF_INET, host), (socket.AF_INET6, "::1")):
        try:
            with socket.socket(fam, socket.SOCK_STREAM) as s:
                s.settimeout(timeout)
                if s.connect_ex((addr, port)) == 0:
                    return True
        except OSError:
            pass
    return False


class ServiceManager:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.procs: dict[str, subprocess.Popen[str] | None] = {
            "kafka": None,
            "nifi": None,
            "spark": None,
        }
        self.logs: dict[str, collections.deque[str]] = {
            "kafka": collections.deque(maxlen=400),
            "nifi": collections.deque(maxlen=400),
            "spark": collections.deque(maxlen=500),
        }
        self.spark_args: dict[str, Any] = {}

    def _append_log(self, name: str, line: str) -> None:
        with self.lock:
            self.logs[name].append(line.rstrip("\r\n"))

    def _stream_reader(self, name: str, proc: subprocess.Popen[str]) -> None:
        assert proc.stdout is not None
        try:
            for line in iter(proc.stdout.readline, ""):
                if not line:
                    break
                self._append_log(name, line)
        except Exception as exc:
            self._append_log(name, f"[GUI] log reader stopped: {exc}")
        finally:
            rc = proc.poll()
            self._append_log(name, f"[GUI] Process exited (code={rc}).")

    def is_proc_alive(self, name: str) -> bool:
        p = self.procs.get(name)
        return p is not None and p.poll() is None

    def start_kafka(self) -> tuple[bool, str]:
        if check_port(9092):
            return True, "Kafka is already listening on port 9092."
        if self.is_proc_alive("kafka"):
            return True, "Kafka is already starting."

        cmd_str = (
            f"export JAVA_HOME={WSL_JAVA_HOME} KAFKA_HOME={WSL_KAFKA_HOME}; "
            f"export PATH={WSL_JAVA_HOME}/bin:{WSL_KAFKA_HOME}/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin; "
            f"cd '{WSL_PROJECT_DIR}' && bash kafka/start.sh"
        )
        self.logs["kafka"].clear()
        self._append_log("kafka", "[GUI] Starting Apache Kafka 3.9.1 in WSL Ubuntu...")
        proc = subprocess.Popen(
            ["wsl", "-d", WSL_DISTRO, "--", "bash", "-c", cmd_str],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            encoding="utf-8",
            errors="replace",
            bufsize=1,
            creationflags=subprocess.CREATE_NO_WINDOW,
        )
        self.procs["kafka"] = proc
        threading.Thread(target=self._stream_reader, args=("kafka", proc), daemon=True).start()
        return True, "Kafka startup initiated."

    def stop_kafka(self) -> tuple[bool, str]:
        self._append_log("kafka", "[GUI] Stopping Kafka...")
        subprocess.run(
            [
                "wsl", "-d", WSL_DISTRO, "--", "bash", "-c",
                f"export JAVA_HOME={WSL_JAVA_HOME}; {WSL_KAFKA_HOME}/bin/kafka-server-stop.sh || pkill -f 'kafka\\.Kafka' || true",
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            creationflags=subprocess.CREATE_NO_WINDOW,
        )
        p = self.procs.get("kafka")
        if p and p.poll() is None:
            try:
                p.terminate()
            except Exception:
                pass
        return True, "Kafka stop signal sent."

    def create_topic(self) -> tuple[bool, str]:
        if not check_port(9092):
            return False, "Kafka is not listening on port 9092 yet. Start Kafka first."
        cmd_str = (
            f"export JAVA_HOME={WSL_JAVA_HOME}; "
            f"{WSL_KAFKA_HOME}/bin/kafka-topics.sh --create --if-not-exists "
            f"--topic quake-events --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1"
        )
        res = subprocess.run(
            ["wsl", "-d", WSL_DISTRO, "--", "bash", "-c", cmd_str],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=25,
            creationflags=subprocess.CREATE_NO_WINDOW,
        )
        out = (res.stdout + "\n" + res.stderr).strip()
        self._append_log("kafka", f"[GUI] Topic check: {out}")
        return res.returncode == 0, out or "Topic quake-events ready."

    def start_nifi(self) -> tuple[bool, str]:
        if not NIFI_BAT.exists():
            return False, f"NiFi not found at {NIFI_BAT}"
        if check_port(8443):
            return True, "NiFi is already listening on port 8443."
        if self.is_proc_alive("nifi"):
            return True, "NiFi is already starting (takes ~1-2 minutes)."

        self.logs["nifi"].clear()
        self._append_log("nifi", f"[GUI] Starting Apache NiFi from {NIFI_BAT} ...")
        env = os.environ.copy()
        env.setdefault("JAVA_HOME", r"H:\java8")
        proc = subprocess.Popen(
            ["cmd.exe", "/c", str(NIFI_BAT)],
            cwd=str(NIFI_DIR),
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            encoding="utf-8",
            errors="replace",
            bufsize=1,
            creationflags=subprocess.CREATE_NO_WINDOW,
        )
        self.procs["nifi"] = proc
        threading.Thread(target=self._stream_reader, args=("nifi", proc), daemon=True).start()
        return True, "NiFi startup initiated (takes ~1-2 minutes for port 8443)."

    def stop_nifi(self) -> tuple[bool, str]:
        self._append_log("nifi", "[GUI] Stopping Apache NiFi...")
        p = self.procs.get("nifi")
        if p and p.poll() is None:
            subprocess.run(
                ["taskkill", "/F", "/T", "/PID", str(p.pid)],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                creationflags=subprocess.CREATE_NO_WINDOW,
            )
        # Also terminate any RunNiFi / NiFi Java process
        ps_kill = (
            "Get-CimInstance Win32_Process | Where-Object { "
            "$_.CommandLine -match 'org\\.apache\\.nifi\\.(NiFi|RunNiFi)' "
            "} | ForEach-Object { Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue }"
        )
        subprocess.run(
            ["powershell", "-NoProfile", "-Command", ps_kill],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            creationflags=subprocess.CREATE_NO_WINDOW,
        )
        return True, "NiFi stopped."

    def start_spark(self, opts: dict[str, Any]) -> tuple[bool, str]:
        if self.is_proc_alive("spark"):
            return True, "Spark Streaming is already running."

        spark_submit = shutil.which("spark-submit") or r"H:\spark\bin\spark-submit.cmd"
        if not pathlib.Path(spark_submit).exists() and shutil.which("spark-submit") is None:
            return False, "spark-submit not found on PATH or H:\\spark\\bin."

        checkpoint = (opts.get("checkpoint") or "checkpoints/quake-events").strip()
        offsets = opts.get("offsets") if opts.get("offsets") in ("earliest", "latest") else "earliest"

        cmd = [
            spark_submit,
            "--master", "local[*]",
            "--packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.2.4",
            "spark/quake_stream.py",
            "--bootstrap", "localhost:9092",
            "--topic", "quake-events",
            "--checkpoint", checkpoint,
            "--offsets", offsets,
        ]
        if opts.get("min_mag") not in (None, ""):
            cmd += ["--min-mag", str(opts["min_mag"])]
        if opts.get("max_mag") not in (None, ""):
            cmd += ["--max-mag", str(opts["max_mag"])]
        if opts.get("level") in ("ALERT", "NORMAL"):
            cmd += ["--level", str(opts["level"])]
        if opts.get("place"):
            cmd += ["--place", str(opts["place"]).strip()]
        if opts.get("min_depth") not in (None, ""):
            cmd += ["--min-depth", str(opts["min_depth"])]
        if opts.get("max_depth") not in (None, ""):
            cmd += ["--max-depth", str(opts["max_depth"])]

        env = os.environ.copy()
        env["PYSPARK_PYTHON"] = sys.executable
        env.setdefault("JAVA_HOME", r"H:\java8")
        env.setdefault("HADOOP_HOME", r"H:\hadoop")

        self.spark_args = opts
        self.logs["spark"].clear()
        self._append_log("spark", f"[GUI] Starting: {' '.join(cmd)}")
        proc = subprocess.Popen(
            cmd,
            cwd=str(PROJECT_DIR),
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            encoding="utf-8",
            errors="replace",
            bufsize=1,
            creationflags=subprocess.CREATE_NO_WINDOW,
        )
        self.procs["spark"] = proc
        threading.Thread(target=self._stream_reader, args=("spark", proc), daemon=True).start()
        return True, "Spark Streaming started."

    def stop_spark(self) -> tuple[bool, str]:
        p = self.procs.get("spark")
        if p and p.poll() is None:
            self._append_log("spark", "[GUI] Stopping Spark Streaming...")
            subprocess.run(
                ["taskkill", "/F", "/T", "/PID", str(p.pid)],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                creationflags=subprocess.CREATE_NO_WINDOW,
            )
            return True, "Spark Streaming stopped."
        return True, "Spark Streaming is not running."

    def shutdown_all(self) -> None:
        self.stop_spark()
        self.stop_nifi()
        self.stop_kafka()


MANAGER = ServiceManager()


def get_nifi_credentials() -> dict[str, str]:
    if not NIFI_LOG.exists():
        return {"username": "", "password": ""}
    try:
        text = NIFI_LOG.read_text(encoding="utf-8", errors="replace")
        u = re.findall(r"Generated Username \[([^\]]+)\]", text)
        p = re.findall(r"Generated Password \[([^\]]+)\]", text)
        return {
            "username": u[-1] if u else "",
            "password": p[-1] if p else "",
        }
    except Exception:
        return {"username": "", "password": ""}


def get_nifi_log_tail(max_lines: int = 80) -> list[str]:
    if not NIFI_LOG.exists():
        return []
    try:
        with NIFI_LOG.open("r", encoding="utf-8", errors="replace") as f:
            lines = collections.deque(f, maxlen=max_lines)
        return [ln.rstrip("\r\n") for ln in lines]
    except Exception:
        return []


def read_output_events() -> dict[str, Any]:
    out_dir = PROJECT_DIR / "output" / "events"
    files = sorted(out_dir.glob("*.jsonl"), key=lambda p: p.stat().st_mtime) if out_dir.exists() else []
    events: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    alerts = 0
    normals = 0
    bands = {"6+ major": 0, "5-5.9 strong": 0, "4-4.9 moderate": 0, "3-3.9 minor": 0, "2.5-2.9 light": 0}

    for fp in files:
        try:
            for line in fp.read_text(encoding="utf-8", errors="replace").splitlines():
                line = line.strip()
                if not line:
                    continue
                try:
                    ev = json.loads(line)
                except json.JSONDecodeError:
                    continue
                events.append(ev)
                eid = str(ev.get("id", ""))
                if eid:
                    seen_ids.add(eid)
                lvl = ev.get("level")
                if lvl == "ALERT":
                    alerts += 1
                elif lvl == "NORMAL":
                    normals += 1
                mag = float(ev.get("mag") or 0.0)
                if mag >= 6.0:
                    bands["6+ major"] += 1
                elif mag >= 5.0:
                    bands["5-5.9 strong"] += 1
                elif mag >= 4.0:
                    bands["4-4.9 moderate"] += 1
                elif mag >= 3.0:
                    bands["3-3.9 minor"] += 1
                else:
                    bands["2.5-2.9 light"] += 1
        except OSError:
            pass

    events.sort(key=lambda x: int(x.get("time") or 0), reverse=True)
    return {
        "file_count": len(files),
        "total": len(events),
        "unique_ids": len(seen_ids),
        "alerts": alerts,
        "normals": normals,
        "bands": bands,
        "recent": events[:60],
    }


def parse_spark_totals(lines: list[str]) -> list[dict[str, str]]:
    """Extract the most recent 'Total per window (all classes)' lines from Spark stdout."""
    idx = -1
    for i, ln in enumerate(lines):
        if "Total per window (all classes):" in ln:
            idx = i
    if idx == -1:
        return []
    rows: list[dict[str, str]] = []
    for ln in lines[idx + 3 :]:
        s = ln.strip()
        if not s or s.startswith("Batch:") or s.startswith("----") or s.startswith("["):
            break
        m = re.match(r"^(\d{4}-\d{2}-\d{2}\s+\d{2}:\d{2})\s+(\d{2}:\d{2})\s+(\d+)\s+(\d+)\s+([0-9.]+)\s+(.*)$", s)
        if m:
            rows.append({
                "window": f"{m.group(1)} → {m.group(2)}",
                "earths": m.group(3),
                "alerts": m.group(4),
                "max_mag": m.group(5),
                "classes": m.group(6).strip(),
            })
    return rows


def deploy_nifi_flow(start_live: bool = False) -> tuple[bool, str]:
    """Import Earthquake_Alert_Router_v2.xml, set variables, enable cache services, and start processors."""
    if not check_port(8443):
        return False, "NiFi is not listening on port 8443 yet."
    creds = get_nifi_credentials()
    if not creds["username"] or not creds["password"]:
        return False, "NiFi credentials not found in nifi-app.log."

    import ssl
    import xml.etree.ElementTree as ET

    ctx = ssl._create_unverified_context()
    opener = urllib.request.build_opener(
        urllib.request.ProxyHandler({}),
        urllib.request.HTTPSHandler(context=ctx),
    )

    def api(method: str, path: str, body: Any = None, token: str = "") -> Any:
        headers: dict[str, str] = {}
        if token:
            headers["Authorization"] = f"Bearer {token}"
        data = None
        if body is not None:
            data = json.dumps(body).encode("utf-8")
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(f"https://localhost:8443/nifi-api{path}", data=data, headers=headers, method=method)
        with opener.open(req, timeout=25) as r:
            raw = r.read().decode("utf-8")
            return json.loads(raw) if raw.strip().startswith("{") else raw

    try:
        tok_data = urllib.parse.urlencode(creds).encode("utf-8")
        tok_req = urllib.request.Request("https://localhost:8443/nifi-api/access/token", data=tok_data, method="POST")
        with opener.open(tok_req, timeout=15) as r:
            token = r.read().decode("utf-8").strip()

        root_flow = api("GET", "/flow/process-groups/root", token=token)
        pgs = root_flow["processGroupFlow"]["flow"]["processGroups"]
        pg_id = None
        for pg in pgs:
            if pg["component"]["name"] == "Earthquake Alert Router":
                pg_id = pg["id"]
                break

        if not pg_id:
            created = api(
                "POST",
                "/process-groups/root/process-groups",
                {
                    "revision": {"version": 0},
                    "component": {"name": "Earthquake Alert Router", "position": {"x": 150.0, "y": 150.0}},
                },
                token=token,
            )
            pg_id = created["id"]

        pg_flow = api("GET", f"/flow/process-groups/{pg_id}", token=token)["processGroupFlow"]["flow"]
        if not pg_flow["processors"]:
            xml_path = PROJECT_DIR / "nifi" / "Earthquake_Alert_Router_v2.xml"
            if not xml_path.exists():
                return False, f"Template not found: {xml_path}"
            boundary = "----NiFiBoundary7f9a2b"
            xml_bytes = xml_path.read_bytes()
            payload = (
                f"--{boundary}\r\n"
                f'Content-Disposition: form-data; name="template"; filename="{xml_path.name}"\r\n'
                f"Content-Type: text/xml\r\n\r\n"
            ).encode("utf-8") + xml_bytes + f"\r\n--{boundary}--\r\n".encode("utf-8")
            up_req = urllib.request.Request(
                f"https://localhost:8443/nifi-api/process-groups/{pg_id}/templates/upload",
                data=payload,
                headers={
                    "Authorization": f"Bearer {token}",
                    "Content-Type": f"multipart/form-data; boundary={boundary}",
                },
                method="POST",
            )
            with opener.open(up_req, timeout=25) as r:
                up_xml = r.read().decode("utf-8")
            tid_el = ET.fromstring(up_xml).find(".//id")
            if tid_el is None or not tid_el.text:
                return False, "Failed to parse uploaded template ID."
            api(
                "POST",
                f"/process-groups/{pg_id}/template-instance",
                {"templateId": tid_el.text.strip(), "originX": 0.0, "originY": 0.0},
                token=token,
            )

        # Set the 4 Process Group Variables
        vr = api("GET", f"/process-groups/{pg_id}/variable-registry", token=token)
        vars_map = {
            "quake.input.dir": str(PROJECT_DIR / "quake-input"),
            "quake.manual.dir": str(PROJECT_DIR / "manual-input"),
            "quake.output.dir": str(PROJECT_DIR / "output" / "events"),
            "quake.capture.dir": str(PROJECT_DIR / "captures"),
        }
        upd_req = api(
            "POST",
            f"/process-groups/{pg_id}/variable-registry/update-requests",
            {
                "processGroupRevision": vr["processGroupRevision"],
                "variableRegistry": {
                    "processGroupId": pg_id,
                    "variables": [{"variable": {"name": k, "value": v}} for k, v in vars_map.items()],
                },
            },
            token=token,
        )
        req_id = upd_req["request"]["requestId"]
        for _ in range(15):
            st_req = api("GET", f"/process-groups/{pg_id}/variable-registry/update-requests/{req_id}", token=token)
            if st_req["request"].get("complete"):
                break
            time.sleep(0.4)
        api("DELETE", f"/process-groups/{pg_id}/variable-registry/update-requests/{req_id}", token=token)

        # Enable DistributedMapCacheServer first, then Client
        cs_list = api("GET", f"/flow/process-groups/{pg_id}/controller-services", token=token)["controllerServices"]
        cs_ordered = sorted(cs_list, key=lambda c: 0 if "Server" in c["component"]["type"] else 1)
        for cs in cs_ordered:
            if cs["component"]["state"] != "ENABLED":
                api(
                    "PUT",
                    f"/controller-services/{cs['id']}/run-status",
                    {"revision": cs["revision"], "state": "ENABLED"},
                    token=token,
                )
                for _ in range(15):
                    cur = api("GET", f"/controller-services/{cs['id']}", token=token)
                    if cur["component"]["state"] == "ENABLED":
                        break
                    time.sleep(0.3)

        # Start processors (skip InvokeHTTP unless start_live=True)
        pg_flow = api("GET", f"/flow/process-groups/{pg_id}", token=token)["processGroupFlow"]["flow"]
        started = 0
        for proc in pg_flow["processors"]:
            name = proc["component"]["name"]
            if name == "InvokeHTTP" and not start_live:
                continue
            if proc["component"]["state"] != "RUNNING":
                api(
                    "PUT",
                    f"/processors/{proc['id']}/run-status",
                    {"revision": proc["revision"], "state": "RUNNING"},
                    token=token,
                )
                started += 1

        return True, f"NiFi flow deployed & {started} processors started (InvokeHTTP {'ON' if start_live else 'kept OFF for clean day-file test'})."
    except Exception as exc:
        return False, f"NiFi deploy failed: {exc}"


def inject_test_file(kind: str) -> tuple[bool, str]:
    mapping = {
        "day": (PROJECT_DIR / "data" / "usgs-all-day.geojson", PROJECT_DIR / "quake-input" / "usgs-all-day.geojson"),
        "hour": (PROJECT_DIR / "data" / "usgs-all-hour.geojson", PROJECT_DIR / "quake-input" / "usgs-all-hour.geojson"),
        "manual_alert": (PROJECT_DIR / "data" / "manual" / "valid-alert.json", PROJECT_DIR / "manual-input" / f"valid-alert-{int(time.time())}.json"),
        "manual_small": (PROJECT_DIR / "data" / "manual" / "rejected-small.json", PROJECT_DIR / "manual-input" / f"rejected-small-{int(time.time())}.json"),
        "manual_explosion": (PROJECT_DIR / "data" / "manual" / "rejected-explosion.json", PROJECT_DIR / "manual-input" / f"rejected-explosion-{int(time.time())}.json"),
    }
    if kind not in mapping:
        return False, f"Unknown test kind: {kind}"
    src, dst = mapping[kind]
    if not src.exists():
        return False, f"Source file missing: {src}"
    dst.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(src, dst)
    return True, f"Copied {src.name} → {dst.parent.name}/{dst.name}"


def inject_custom_event(payload: dict[str, Any]) -> tuple[bool, str]:
    eid = str(payload.get("id") or f"gui-{int(time.time())}").strip()
    mag = float(payload.get("mag") or 5.0)
    place = str(payload.get("place") or "Manual GUI event, Cairo, Egypt").strip()
    depth = float(payload.get("depth") or 15.0)
    ev_type = str(payload.get("type") or "earthquake").strip()
    doc = {
        "type": "FeatureCollection",
        "features": [
            {
                "type": "Feature",
                "id": eid,
                "properties": {
                    "mag": mag,
                    "place": place,
                    "time": "__NOW__",
                    "type": ev_type,
                },
                "geometry": {
                    "type": "Point",
                    "coordinates": [31.23, 30.04, depth],
                },
            }
        ],
    }
    dst = PROJECT_DIR / "manual-input" / f"custom-{int(time.time())}.json"
    dst.parent.mkdir(parents=True, exist_ok=True)
    dst.write_text(json.dumps(doc, ensure_ascii=False), encoding="utf-8")
    return True, f"Sent custom event '{eid}' (M {mag}, {ev_type}) → manual-input/{dst.name}"


def clean_slate(clear_outputs: bool = False) -> tuple[bool, str]:
    if MANAGER.is_proc_alive("spark"):
        return False, "Stop Spark Streaming first before clearing checkpoints."
    ckpt = PROJECT_DIR / "checkpoints"
    if ckpt.exists():
        shutil.rmtree(ckpt, ignore_errors=True)
    removed_out = 0
    if clear_outputs:
        out_dir = PROJECT_DIR / "output" / "events"
        if out_dir.exists():
            for fp in out_dir.glob("*.jsonl"):
                fp.unlink(missing_ok=True)
                removed_out += 1
    return True, f"Clean slate complete (checkpoints cleared, {removed_out} output files removed)."


class Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self, format: str, *args: Any) -> None:
        pass

    def _send_json(self, code: int, data: Any) -> None:
        body = json.dumps(data, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        if parsed.path in ("/", "/index.html"):
            html = (GUI_DIR / "index.html").read_bytes()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(html)))
            self.end_headers()
            self.wfile.write(html)
            return

        if parsed.path == "/api/state":
            with MANAGER.lock:
                kafka_logs = list(MANAGER.logs["kafka"])[-120:]
                spark_logs = list(MANAGER.logs["spark"])[-180:]
                nifi_proc_logs = list(MANAGER.logs["nifi"])[-60:]

            nifi_log_tail = get_nifi_log_tail(60)
            combined_nifi = nifi_log_tail if nifi_log_tail else nifi_proc_logs

            captures_dir = PROJECT_DIR / "captures"
            capture_count = len(list(captures_dir.glob("*"))) if captures_dir.exists() else 0

            data = {
                "services": {
                    "kafka": {
                        "listening": check_port(9092),
                        "proc_alive": MANAGER.is_proc_alive("kafka"),
                        "port": 9092,
                    },
                    "nifi": {
                        "listening": check_port(8443),
                        "proc_alive": MANAGER.is_proc_alive("nifi"),
                        "port": 8443,
                        "url": "https://localhost:8443/nifi",
                        "creds": get_nifi_credentials(),
                    },
                    "spark": {
                        "proc_alive": MANAGER.is_proc_alive("spark"),
                        "args": MANAGER.spark_args,
                    },
                },
                "events": read_output_events(),
                "captures_count": capture_count,
                "spark_windows": parse_spark_totals(spark_logs),
                "logs": {
                    "kafka": kafka_logs,
                    "nifi": combined_nifi,
                    "spark": spark_logs,
                },
            }
            self._send_json(200, data)
            return

        self._send_json(404, {"error": "Not found"})

    def do_POST(self) -> None:
        length = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(length) if length > 0 else b"{}"
        try:
            body = json.loads(raw.decode("utf-8"))
        except Exception:
            body = {}

        path = urllib.parse.urlparse(self.path).path
        ok, msg = False, "Unknown action"

        if path == "/api/kafka/start":
            ok, msg = MANAGER.start_kafka()
        elif path == "/api/kafka/stop":
            ok, msg = MANAGER.stop_kafka()
        elif path == "/api/kafka/topic":
            ok, msg = MANAGER.create_topic()
        elif path == "/api/nifi/start":
            ok, msg = MANAGER.start_nifi()
        elif path == "/api/nifi/stop":
            ok, msg = MANAGER.stop_nifi()
        elif path == "/api/nifi/deploy":
            ok, msg = deploy_nifi_flow(bool(body.get("start_live", False)))
        elif path == "/api/spark/start":
            ok, msg = MANAGER.start_spark(body)
        elif path == "/api/spark/stop":
            ok, msg = MANAGER.stop_spark()
        elif path == "/api/inject":
            ok, msg = inject_test_file(str(body.get("kind", "")))
        elif path == "/api/inject/custom":
            ok, msg = inject_custom_event(body)
        elif path == "/api/clean":
            ok, msg = clean_slate(bool(body.get("clear_outputs", False)))

        self._send_json(200 if ok else 400, {"ok": ok, "message": msg})


def main() -> None:
    server = http.server.ThreadingHTTPServer((HOST, PORT), Handler)
    url = f"http://{HOST}:{PORT}"
    print(f"Earthquake Alert Router GUI running at {url}", flush=True)
    if "--no-browser" not in sys.argv:
        edge = shutil.which("msedge") or r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe"
        if pathlib.Path(edge).exists():
            subprocess.Popen([edge, f"--app={url}"], creationflags=subprocess.DETACHED_PROCESS)
        else:
            webbrowser.open(url)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        MANAGER.shutdown_all()
        server.server_close()


if __name__ == "__main__":
    main()
