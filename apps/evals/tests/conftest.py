import json
import os
import re
import secrets
import signal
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
from patina_eval.suites.mcp import grant
from patina_eval.suites.orders import Orders

ROOT = Path(__file__).resolve().parents[3]


@pytest.hookimpl(trylast=True)
def pytest_collection_modifyitems(config, items):
    shard = os.getenv("PATINA_EVAL_SHARD")
    if shard is None:
        return

    if not re.fullmatch(r"[1-9][0-9]*/[1-9][0-9]*", shard):
        raise pytest.UsageError(
            "PATINA_EVAL_SHARD must be two positive integers, e.g. 1/2"
        )
    index, total = map(int, shard.split("/"))
    if index > total:
        raise pytest.UsageError(f"PATINA_EVAL_SHARD={shard} exceeds the shard count")

    selected = items[index - 1 :: total]
    if not selected:
        raise pytest.UsageError(f"PATINA_EVAL_SHARD={shard} selected no tests")
    deselected = [item for i, item in enumerate(items) if i % total != index - 1]
    config.hook.pytest_deselected(items=deselected)
    items[:] = selected


@dataclass(repr=False)
class Gateway:
    url: str
    token: str
    log: Path
    catalog_reads: tuple[str, ...]
    catalog_writes: tuple[str, ...]

    process: subprocess.Popen | None = None
    next_token: str = ""

    def expire_bearer(self, deadline):
        self.process.send_signal(signal.SIGUSR2)
        while monotonic() < deadline:
            if any(
                json.loads(line).get("outcome") == "renewed"
                for line in self.log.read_text().splitlines()
            ):
                return self.next_token
            sleep(0.05)
        raise TimeoutError("Gateway did not expire the original bearer")

    @property
    def catalog_digest(self):
        for line in reversed(self.log.read_text().splitlines()):
            if digest := json.loads(line).get("catalogDigest"):
                return digest
        raise RuntimeError("Gateway did not publish an offer")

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
            options["toolGateway"] = grant(
                self.gateway.token, self.gateway.catalog_digest
            )
        return self.api.submit(
            self.session, uuid4().hex, input={"kind": "text", "text": text}, **options
        )

    def requests(self):
        return httpx.get(self.script, trust_env=False).raise_for_status().json()


def start_gateway(request, tmp_path, app_key, discovery=None):
    service = Gateway(
        f"http://{gateway_host()}:18082/mcp",
        secrets.token_hex(24),
        tmp_path / "gateway.log",
        {
            None: Orders.catalog_reads,
            "direct": ("records.get",),
            "changing": ("records.get", "records.previous", "records.recent"),
            "wrapper": ("find_records", "invoke_record"),
        }[discovery],
        () if discovery else Orders.catalog_writes,
    )
    if discovery == "direct":
        service.next_token = secrets.token_hex(24)
    with service.log.open("w") as log:
        process = subprocess.Popen(
            ["node", ROOT / "deploy/test-gateway/server.mjs"],
            env={
                "PATH": os.environ["PATH"],
                "PATINA_DISCOVERY_FIXTURE": discovery or "",
                "PORT": "18082",
                "ROUTER_API_URL": API,
                "ROUTER_APP_KEY": app_key,
                "GATEWAY_TOKEN": service.token,
                "PATINA_RENEWED_TOKEN": service.next_token,
                "ROUTER_MCP_URL": service.url,
            },
            stdout=log,
        )

    service.process = process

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
        *turns,
        gateway=False,
        gateway_owns_writes=False,
        settings=None,
        discovery=None,
        supports_tools=True,
    ):
        def setup(key):
            return start_gateway(request, tmp_path, key, discovery)

        name, secret, script, service, options = seed(
            turns,
            settings=settings,
            gateway=setup if gateway or discovery else None,
            gateway_owns_writes=gateway_owns_writes,
            supports_tools=supports_tools,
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
