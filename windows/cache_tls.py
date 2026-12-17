"""Configure a private cache certificate for a fresh, dedicated NiFi flow."""

import os
import secrets
import subprocess

from services import RT, J


def configure():
    from pipeline import api, flow, services, state

    name = "Quake Cache TLS"
    store = RT / "cache.p12"
    if store.exists():
        raise RuntimeError(
            "Found an existing cache certificate. Restore its NiFi SSL service before continuing."
        )

    def change(service, values):
        e = services()[service]
        api(
            "/controller-services/" + e["id"],
            {
                "revision": e["revision"],
                "component": {"id": e["id"], "properties": values},
            },
        )

    pw = secrets.token_hex(24)
    subprocess.run(
        [
            str(J / "bin/keytool.exe"),
            "-genkeypair",
            "-alias",
            "local-cache",
            "-keyalg",
            "RSA",
            "-keysize",
            "2048",
            "-validity",
            "3650",
            "-dname",
            "CN=localhost",
            "-ext",
            "SAN=dns:localhost,ip:127.0.0.1",
            "-keystore",
            str(store),
            "-storetype",
            "PKCS12",
            "-storepass:env",
            "CACHE_KEY",
        ],
        env=dict(os.environ, CACHE_KEY=pw),
        check=True,
    )
    api(
        "/process-groups/" + flow()["id"] + "/controller-services",
        {
            "revision": {"version": 0},
            "component": {
                "name": name,
                "type": "org.apache.nifi.ssl.StandardRestrictedSSLContextService",
                "bundle": {
                    "group": "org.apache.nifi",
                    "artifact": "nifi-ssl-context-service-nar",
                    "version": "1.28.1",
                },
                "properties": {
                    "Keystore Filename": str(store),
                    "Keystore Password": pw,
                    "Keystore Type": "PKCS12",
                    "Truststore Filename": str(store),
                    "Truststore Password": pw,
                    "Truststore Type": "PKCS12",
                    "SSL Protocol": "TLS",
                },
            },
        },
        "POST",
    )
    (RT / "cache-data").mkdir(exist_ok=True)
    tls = {"SSL Context Service": services()[name]["id"]}
    for service in ("DistributedMapCacheClientService", "DistributedMapCacheServer"):
        state(services()[service], "DISABLED", True)
        change(
            service,
            tls
            if service.endswith("ClientService")
            else {**tls, "Persistence Directory": str(RT / "cache-data")},
        )
