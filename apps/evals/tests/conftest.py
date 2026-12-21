import json
import os
import secrets
import socket
import subprocess
from dataclasses import dataclass
from pathlib import Path
from time import monotonic, sleep
from uuid import uuid4

import httpx
import pytest

from patina_eval.client import Patina
from patina_eval.seed import API, require_fixture, seed

ROOT = Path(__file__).resolve().parents[3]


@dataclass(repr=False)
class Gateway:
    url: str
    token: str
    log: Path

    def writes(self):
        return [
            row["outcome"]
            for line in self.log.read_text().splitlines()
            if (row := json.loads(line)).get("tool") == "cancel_order"
        ]


def gateway_host():
    # Patina requires an assigned private address for HTTP application gateways.
    if host := os.getenv("TEST_GATEWAY_BIND_IP"):
        return host
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as route:
        route.connect(("10.0.0.1", 9))
        return route.getsockname()[0]


@dataclass(repr=False)
class Scenario:
    api: Patina
    session: str
    script: str
    gateway: Gateway | None
    agent: dict

    def run(self, text: str, **options):
        if self.gateway:
            options["toolGateway"] = {
                "mode": "fenced-v1",
                "token": self.gateway.token,
                "productFence": 1,
                "grantGeneration": 1,
            }
        return self.api.submit(
            self.session, uuid4().hex, input={"kind": "text", "text": text}, **options
        )

    def requests(self):
        return httpx.get(self.script, trust_env=False).raise_for_status().json()


def start_gateway(request, tmp_path, app_key):
    service = Gateway(
        f"http://{gateway_host()}:18082/mcp",
        secrets.token_hex(24),
        tmp_path / "gateway.log",
    )
    with service.log.open("w") as log:
        process = subprocess.Popen(
            ["node", ROOT / "deploy/test-gateway/server.mjs"],
            env={
                "PATH": os.environ["PATH"],
                "PORT": "18082",
                "ROUTER_API_URL": API,
                "ROUTER_APP_KEY": app_key,
                "GATEWAY_TOKEN": service.token,
                "ROUTER_MCP_URL": service.url,
            },
            stdout=log,
        )

    def stop_gateway():
        process.terminate()
        process.wait(timeout=5)

    request.addfinalizer(stop_gateway)
    deadline = monotonic() + 10
    while not service.log.stat().st_size:
        if process.poll() is not None or monotonic() >= deadline:
            raise RuntimeError("Test gateway did not start")
        sleep(0.05)
    return service


@pytest.fixture(scope="session")
def fixture_worker():
    if "PATINA_EVAL_WORKER_LOG" not in os.environ and "ADMIN_API_KEY" not in os.environ:
        pytest.skip("Run just eval-scripted for the isolated deployment")
    require_fixture()


@pytest.fixture
def scenario(request, tmp_path, fixture_worker):
    def start(
        *turns, gateway=False, gateway_owns_writes=False, policy=None, settings=None
    ):
        def setup(key):
            return start_gateway(request, tmp_path, key)

        name, secret, script, service, options = seed(
            turns,
            policy=policy,
            settings=settings,
            gateway=setup if gateway else None,
            gateway_owns_writes=gateway_owns_writes,
        )
        api = Patina(API, secret, "synthetic", "tester")
        request.addfinalizer(api.close)
        agent = {
            "type": "inline",
            "definition": {
                "formatVersion": 1,
                "profile": {"id": name, "revision": 1},
            },
        }
        return Scenario(api, api.session(agent, **options), script, service, agent)

    return start
