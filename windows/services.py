import base64
import os
import re
import shutil
import socket
import subprocess as sp
import sys
import time
import uuid
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parents[1]
RT = Path(os.environ["LOCALAPPDATA"]) / "QuakeSpark"
N = RT / "nifi-1.28.1"
K = RT / "kafka_2.13-3.9.1"
J = next(RT.glob("jdk-11*"))
JAVA = str(J / "bin/java.exe")
os.environ.update(
    JAVA_HOME=str(J),
    SPARK_LOCAL_IP="127.0.0.1",
    PYSPARK_PYTHON=sys.executable,
    PYSPARK_DRIVER_PYTHON=sys.executable,
    PYTHONUTF8="1",
    PATH=os.pathsep.join(
        [
            str(J / "bin"),
            str(Path(sys.executable).parent),
            str(Path(sys.executable).parent / "Scripts"),
            os.environ["PATH"],
        ]
    ),
)
API = "http://127.0.0.1:18080/nifi-api"


def port(number):
    with socket.socket() as s:
        s.settimeout(0.3)
        return s.connect_ex(("127.0.0.1", number)) == 0


def wait(fn, timeout=90):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        try:
            result = fn()
            if result:
                return result
        except requests.ConnectionError:
            pass
        time.sleep(1)
    raise TimeoutError(f"Service did not become ready. Check logs in {RT}")


def start_java(name, cmd, cwd):
    with (RT / (name + ".log")).open("ab") as log:
        p = sp.Popen(
            [JAVA] + cmd,
            cwd=cwd,
            stdin=sp.DEVNULL,
            stdout=log,
            stderr=sp.STDOUT,
            creationflags=sp.CREATE_NO_WINDOW | sp.CREATE_NEW_PROCESS_GROUP,
        )
    (RT / (name + ".pid")).write_text(str(p.pid))
    return p


def nifi_cmd(action):
    return [
        "-Xms32m",
        "-Xmx64m",
        "-cp",
        r"conf;lib\bootstrap\*",
        "-Dorg.apache.nifi.bootstrap.config.log.dir=" + str(N / "logs"),
        "-Dorg.apache.nifi.bootstrap.config.pid.dir=" + str(N / "run"),
        "-Dorg.apache.nifi.bootstrap.config.file=" + str(N / "conf/bootstrap.conf"),
        "-Dnifi.properties.file.path=" + str(N / "conf/nifi.properties"),
        "org.apache.nifi.bootstrap.RunNiFi",
        action,
    ]


def nifi():
    if port(18080):
        if not (RT / "nifi.pid").exists():
            raise RuntimeError("Port 18080 is in use.")
        return
    print("Starting NiFi on http://127.0.0.1:18080/nifi/", flush=True)
    cfg = N / "conf/nifi.properties"
    if not (N / "conf/nifi.properties.original").exists():
        if any((N / "conf").glob("flow.*.gz")):
            raise RuntimeError(
                "Use a fresh, dedicated NiFi installation in QuakeSpark."
            )
        shutil.copyfile(cfg, N / "conf/nifi.properties.original")
        props = cfg.read_text()
        changes = {
            "nifi.web.http.host": "127.0.0.1",
            "nifi.web.http.port": "18080",
            "nifi.web.https.host": "",
            "nifi.web.https.port": "",
            "nifi.remote.input.secure": "false",
            "nifi.remote.input.http.enabled": "false",
            "nifi.security.keystore": "",
            "nifi.security.keystoreType": "",
            "nifi.security.truststore": "",
            "nifi.security.truststoreType": "",
            "nifi.security.user.login.identity.provider": "",
            "nifi.sensitive.props.key": uuid.uuid4().hex,
        }
        for key, value in changes.items():
            props = re.sub("(?m)^" + re.escape(key) + "=.*$", key + "=" + value, props)
        cfg.write_text(props)
        boot = N / "conf/bootstrap.conf"
        boot.write_text(
            boot.read_text()
            .replace("-Xms1g", "-Xms256m")
            .replace("java=java\n", "java=" + Path(JAVA).as_posix() + "\n")
        )
    start_java("nifi", nifi_cmd("run"), N)


def kafka():
    if port(9092):
        if not (RT / "kafka.pid").exists():
            raise RuntimeError("Port 9092 is already in use.")
        return
    if port(9093):
        raise RuntimeError("Port 9093 is already in use.")
    print("Starting Kafka 3.9.1", flush=True)
    config = RT / "broker.properties"
    if not config.exists():
        config.write_text(
            """process.roles=broker,controller
node.id=1
controller.quorum.voters=1@127.0.0.1:9093
listeners=PLAINTEXT://127.0.0.1:9092,CONTROLLER://127.0.0.1:9093
advertised.listeners=PLAINTEXT://127.0.0.1:9092
inter.broker.listener.name=PLAINTEXT
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
num.partitions=1
offsets.topic.replication.factor=1
offsets.topic.num.partitions=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
group.initial.rebalance.delay.ms=0
log.dirs="""
            + (RT / "broker-data").as_posix()
            + "\n"
        )
    cmd = [
        "-Xms128m",
        "-Xmx512m",
        "-Dlog4j.configuration=" + (K / "config/log4j.properties").as_uri(),
        "-Dkafka.logs.dir=" + (RT / "kafka-logs").as_posix(),
        "-cp",
        str(K / "libs/*") + ";" + str(RT / "bin"),
    ]
    if not (RT / "broker-data/meta.properties").exists():
        cid = base64.urlsafe_b64encode(uuid.uuid4().bytes).decode().rstrip("=")
        sp.run(
            [JAVA]
            + cmd
            + ["kafka.tools.StorageTool", "format", "-t", cid, "-c", str(config)],
            cwd=K,
            check=True,
        )
    (RT / "stop.kafka").unlink(missing_ok=True)
    start_java("kafka", cmd + ["LocalBroker", str(config), str(RT / "stop.kafka")], K)
    wait(lambda: port(9092), 60)


if __name__ == "__main__":
    if sys.argv[1] == "nifi":
        nifi()
    if sys.argv[1] == "kafka":
        kafka()
