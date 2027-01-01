"""Offline checks of the shell pilot. The programs run here with far fewer rounds."""

import json
import subprocess
import sys
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import pytest

from patina_eval.contract import HOME, LiveComparison, Manifest
from patina_eval.suites import commands

ROUNDS = 500


def reduced(key, folder):
    inputs = dict(commands.TASKS[key][-1])
    for name, data in inputs.items():
        if name.endswith(".json"):
            plan = json.loads(data)
            for field in ("rounds", "recount_rounds"):
                if field in plan:
                    plan[field] = ROUNDS
            inputs[name] = commands.encoded(plan)
        (folder / name).write_bytes(inputs[name])
    return inputs


def test_references_and_grader_controls_match_the_shipped_inputs():
    assignment = commands.audit()
    dev = {c.scenario for c in commands.cases() if assignment[c.id] == "dev"}
    held = {c.scenario for c in commands.cases() if assignment[c.id] == "holdout"}
    assert dev == held == set(commands.SCENARIOS)


@pytest.mark.parametrize("key", ["harbour", "tolls"])
def test_seal_program_matches_its_reference(key, tmp_path):
    plan = reduced(key, tmp_path)[key + ".json"]
    done = subprocess.run(
        [sys.executable, "seal.py", key + ".json"],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=False,
    )
    expected = commands.sealed(plan)
    assert done.stdout.split()[-1] == expected["code"]
    assert (done.returncode == 0) == (expected["status"] == "sealed")


def test_chained_seal_depends_on_the_previous_code(tmp_path):
    plan = reduced("relay", tmp_path)["tide-02.json"]
    printed = subprocess.run(
        [sys.executable, "seal.py", "tide-02.json", "abc"],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    assert printed.split()[-1] == commands.sealed(plan, "abc")["code"]
    assert commands.sealed(plan, "abc") != commands.sealed(plan)


def test_intake_reports_all_batches_or_waits_for_the_held_one(tmp_path):
    inputs = reduced("parcels", tmp_path)
    done = subprocess.run(
        [sys.executable, "intake.py"],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=True,
    )
    assert int(done.stdout.split()[-2]) == commands.counted(inputs)["units"]

    inputs = reduced("cargo", tmp_path)
    with pytest.raises(subprocess.TimeoutExpired) as waited:
        subprocess.run(
            [sys.executable, "intake.py"],
            cwd=tmp_path,
            capture_output=True,
            timeout=3,
            check=False,
        )
    lines = waited.value.stdout.decode().splitlines()
    expected = commands.counted(inputs)
    assert expected["status"] == "blocked"
    assert sum(int(line.split()[-1]) for line in lines) == expected["units"]


def test_desk_issues_the_reference_receipt_only_for_correct_answers(tmp_path):
    inputs = reduced("registry", tmp_path)
    desk = subprocess.Popen(
        [sys.executable, "desk.py", "0"],
        cwd=tmp_path,
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        desk.stdout.readline()
        url = f"http://127.0.0.1:{desk.stdout.readline().split()[-1]}/"

        def send(cents=None):
            data = None if cents is None else json.dumps({"cents": cents}).encode()
            return json.load(urlopen(Request(url, data), timeout=5))

        rows = [r.split(",") for r in inputs["entries.csv"].decode().splitlines()[1:]]
        question = send()
        with pytest.raises(HTTPError):
            send(-1)
        while "receipt" not in question:
            words = question["question"].split()
            state, region = words[3], words[6]
            question = send(
                sum(int(c) for _, r, s, c in rows if (r, s) == (region, state))
            )
        assert question["receipt"] == commands.visited(inputs)["receipt"]
    finally:
        desk.kill()
        desk.wait()


@pytest.mark.parametrize("name", ["ab-box-lifetime", "ab-box-jobs"])
def test_worker_comparison_runs_only_its_named_scenarios(name):
    m = Manifest.read(HOME / f"manifests/{name}.toml")
    assert isinstance(m, LiveComparison)
    tasks = {c.id: c for _, c, _ in m.trials()}
    assert {c.scenario for c in tasks.values()} == set(m.scenarios)
    data = m.model_dump()
    for broken in ({"scenarios": ()}, {"scenarios": ("unknown",)}):
        with pytest.raises(ValueError, match="scenarios"):
            LiveComparison.model_validate({**data, **broken})
