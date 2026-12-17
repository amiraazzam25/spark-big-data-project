import shutil
import sys
import xml.etree.ElementTree as ET

import requests
from services import API, ROOT, RT, kafka, nifi, port, wait

sys.path.insert(0, str(ROOT / "spark"))
from earthquake import ensure_topics


def api(path, data=None, method=None, **kw):
    r = requests.request(
        method or ("PUT" if data else "GET"), API + path, json=data, timeout=45, **kw
    )
    if not r.ok:
        raise RuntimeError(f"{path} {r.status_code}: {r.text[:500]}")
    return r.json() if "json" in r.headers.get("Content-Type", "") else r.content


def flow():
    return api("/flow/process-groups/root")["processGroupFlow"]


def processors():
    return {e["component"]["name"]: e for e in flow()["flow"]["processors"]}


def services():
    return {
        e["component"]["name"]: e
        for e in api("/flow/process-groups/root/controller-services")[
            "controllerServices"
        ]
    }


def state(e, desired, service=False):
    path = ("/controller-services/" if service else "/processors/") + e["id"]
    if e["component"]["state"] == desired:
        return
    if desired in ["RUNNING", "RUN_ONCE", "ENABLED"]:

        def valid():
            c = api(path)["component"]
            if c.get("validationStatus") == "INVALID":
                raise ValueError(c["name"] + str(c.get("validationErrors")))
            return c.get("validationStatus") != "VALIDATING"

        wait(valid, 15)
    api(
        path + "/run-status",
        {
            "revision": e["revision"],
            "state": desired,
            "disconnectedNodeAcknowledged": False,
        },
    )
    if desired != "RUN_ONCE":
        wait(lambda: api(path)["component"]["state"] == desired, 35)


def props(e, settings):
    if all(
        e["component"]["config"]["properties"].get(k) == v for k, v in settings.items()
    ):
        return
    state(e, "STOPPED")
    path = "/processors/" + e["id"]
    current = api(path)
    api(
        path,
        {
            "revision": current["revision"],
            "component": {"id": e["id"], "config": {"properties": settings}},
        },
    )


def setup():
    nifi()
    kafka()
    print("Waiting for NiFi...", flush=True)
    wait(lambda: requests.get(API + "/flow/process-groups/root", timeout=10).ok, 200)
    group = flow()["id"]
    if processors() and not {
        "ControlRate",
        "UpdateAttribute",
        "PutFile",
        "PublishKafka_2_6",
        "DetectDuplicate",
    }.issubset(processors()):
        raise RuntimeError(
            "Use a dedicated NiFi instance with an empty root or the enhanced template."
        )
    if not processors():
        templates = api("/flow/templates")["templates"]
        tid = next(
            (
                t["id"]
                for t in templates
                if t["template"]["name"]
                == "Earthquake Alert Router - Rate Control and Archive"
            ),
            None,
        )
        if not tid:
            template = ROOT / "nifi/Quake_Router_Enhanced.xml"
            with template.open("rb") as f:
                r = api(
                    f"/process-groups/{group}/templates/upload",
                    method="POST",
                    files={"template": (template.name, f, "application/xml")},
                    headers={"Accept": "application/xml"},
                )
            tid = ET.fromstring(r).findtext(".//id")
            if not tid:
                raise ValueError(r[:400])
        api(
            f"/process-groups/{group}/template-instance",
            {"templateId": tid, "originX": 100, "originY": 100},
            "POST",
        )
    name = "DistributedMapCacheServer"
    if name not in services():
        if port(4557):
            raise RuntimeError("Cache port 4557 occupied")
        api(
            f"/process-groups/{group}/controller-services",
            {
                "revision": {"version": 0},
                "component": {
                    "name": name,
                    "type": "org.apache.nifi.distributed.cache.server.map.DistributedMapCacheServer",
                    "bundle": {
                        "group": "org.apache.nifi",
                        "artifact": "nifi-distributed-cache-services-nar",
                        "version": "1.28.1",
                    },
                    "properties": {"Port": "4557"},
                },
            },
            "POST",
        )
    if "Quake Cache TLS" not in services():
        from cache_tls import configure

        configure()
    for svc in ["Quake Cache TLS", name, "DistributedMapCacheClientService"]:
        if svc in services():
            state(services()[svc], "ENABLED", True)
    props(processors()["GetFile"], {"Input Directory": str(RT / "inbox")})
    shutil.copyfile(
        ROOT / "data/usgs-all-hour.geojson", RT / "inbox/usgs-all-hour.geojson"
    )
    print("NiFi template and cache ready.", flush=True)


def route(name, live):
    ensure_topics("127.0.0.1:9092", [name])
    for proc in ["InvokeHTTP", "GetFile"]:
        state(processors()[proc], "STOPPED")
    wait(
        lambda: (
            all(
                c["status"]["aggregateSnapshot"]["flowFilesQueued"] == 0
                for c in flow()["flow"]["connections"]
            )
            and not any(
                p["status"]["aggregateSnapshot"]["activeThreadCount"]
                for p in processors().values()
            )
        ),
        30,
    )
    props(
        processors()["PutFile"],
        {"Directory": (RT / "archive" / name).as_posix() + "/${quake.level}"},
    )
    props(processors()["PublishKafka_2_6"], {"topic": name})
    props(
        processors()["DetectDuplicate"],
        {"Cache Entry Identifier": ("" if live else name + "-") + "${id}"},
    )
    for proc in [
        "LogAttribute",
        "PutFile",
        "PublishKafka_2_6",
        "UpdateAttribute",
        "ControlRate",
        "RouteOnAttribute",
        "DetectDuplicate",
        "Filter Earthquakes",
        "EvaluateJsonPath",
        "SplitJson",
    ]:
        state(processors()[proc], "RUNNING")
    state(
        processors()["InvokeHTTP" if live else "GetFile"],
        "RUNNING" if live else "RUN_ONCE",
    )
    print("NiFi -> Kafka:", name, flush=True)


if __name__ == "__main__":
    setup()
