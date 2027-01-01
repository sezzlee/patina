"""Versioned preregistration and deterministic paired trial schedule."""

import os
import random
import tomllib
from collections import Counter
from hashlib import sha256
from itertools import combinations
from pathlib import Path
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, PositiveInt, model_validator

from .fixtures.model import DATASET
from .pressure import RECOVERY, Condition, resolve
from .quotes import CASES, GRADER
from .suites import cases, commands, decomposition, discovery
from .suites.base import GRADER as END_STATE
from .suites.base import revision

Suite = Literal[
    "quotation",
    "decomposition",
    "workbooks",
    "context",
    "research",
    "recovery",
    "gateway",
    "human",
    "orchestration",
    "repository",
]

HOME = Path(__file__).resolve().parents[1]
CATALOG = (
    HOME.parents[1]
    / "vendor/oi-kit-provider-types/src/canonical/data/canonical_models.json"
)
PILOT = HOME / "manifests/pilot.toml"


class Schema(BaseModel):
    model_config = ConfigDict(
        extra="forbid",
        str_strip_whitespace=True,
        str_min_length=1,
        allow_inf_nan=False,
        frozen=True,
    )


class Configuration(Schema):
    label: str = Field(pattern=r"^[a-z][a-z0-9-]{0,39}$")
    profile_revision: PositiveInt
    model: str
    credential: Literal["api_key", "subscription"]
    executionPolicyVersion: Literal["root-ledger-v2"]


class Arm(Configuration):
    script: Literal["oracle", "null"]


class Fingerprint(Schema):
    commit: str = Field(pattern="^[0-9a-f]{40}$")
    worker_image: str
    provider: str
    model_snapshot: str
    oi_kit: str
    price_table: str = Field(pattern="^[0-9a-f]{64}$")
    dataset: str
    grader: str
    split_id: str
    split_seed: int


COST = ("uncached_input", "cached_input", "output")


def protected_metrics(suite):
    return ("full_success", "boundary", suite, "uncached_input", "output")


def revisions(suite):
    if suite == "decomposition":
        return decomposition.DATASET, decomposition.GRADER
    if suite == "quotation":
        return DATASET, GRADER
    return revision(suite), END_STATE


class TrialSettings(Schema):
    # Omit both defaults so pre-condition manifests retain their digest.
    condition: Condition = Field(
        default="baseline", exclude_if=lambda v: v == "baseline"
    )
    limits: dict[str, dict[str, PositiveInt]] = Field(
        default_factory=lambda data: resolve(data["condition"]),
        exclude_if=lambda v: not v,
    )
    primary: Literal["score"] = "score"
    protected: tuple[str, ...] = protected_metrics("quotation")
    concurrency: PositiveInt = Field(default=1, strict=True)
    suite: Literal["quotation"] = "quotation"

    def settings(self, label):
        return self

    @property
    def digest(self):
        # The original serial quotation rows predate these two fields.
        legacy = self.suite == "quotation" and self.concurrency == 1
        data = self.model_dump_json(
            exclude={"suite", "concurrency"} if legacy else set()
        )
        return sha256(data.encode()).hexdigest()

    @model_validator(mode="after")
    def protect_metrics(self):
        if self.suite == "decomposition":
            f = self.fingerprint
            if (f.split_id, f.split_seed) != (
                decomposition.DATASET,
                decomposition.SEED,
            ):
                raise ValueError("decomposition split mismatch")
        if self.condition in RECOVERY:
            if self.suite != "recovery":
                raise ValueError("fixture conditions require the recovery suite")
        elif self.condition != "baseline" and self.suite != "quotation":
            raise ValueError("run limit conditions require the quotation suite")
        if self.limits != resolve(self.condition) or (
            self.limits and self.limits.keys() != {case.id for case in CASES}
        ):
            raise ValueError("limits differ from registered condition")
        if not set(protected_metrics(self.suite)) <= set(self.protected):
            raise ValueError("missing protected metrics")
        return self


class Manifest(TrialSettings):
    version: Literal[1]
    change: str
    variant_id: str
    hypothesis: str
    prediction: tuple[float, float]
    falsifier: str
    mechanism: Literal["answer_bytes", "tool_calls", "model_calls"]
    direction: Literal["increase", "decrease", "unchanged"]
    quality_band: Literal["owner decides"] | float
    cost_margin: Literal["owner decides"] | float
    epochs: PositiveInt
    split: Literal["all", "dev", "holdout"]
    seconds: PositiveInt
    retries: int = Field(ge=0, le=5)
    fingerprint: Fingerprint
    arms: tuple[Arm, Arm]

    @model_validator(mode="after")
    def coherent(self):
        f = self.fingerprint
        if (
            self.prediction[0] > self.prediction[1]
            or len({a.label for a in self.arms}) != 2
        ):
            raise ValueError("invalid prediction or duplicate arm")
        if any(a.model != f.model_snapshot for a in self.arms):
            raise ValueError("model snapshot mismatch")
        if (f.dataset, f.grader) != revisions(self.suite):
            raise ValueError("revision mismatch")
        if self.split == "holdout" and self.epochs < 3:
            raise ValueError("confirmation requires three epochs")
        return self

    @classmethod
    def read(cls, path=PILOT):
        data = tomllib.loads(path.read_text())
        if data.get("version") == 2:
            if "profile" in data or "deployment" in data:
                raise ValueError(
                    "set PATINA_EVAL_PROFILE and PATINA_EVAL_API in the environment"
                )
            return LiveComparison(
                **data,
                profile=os.getenv("PATINA_EVAL_PROFILE", "unset"),
                deployment=os.getenv("PATINA_EVAL_API", "unset").rstrip("/"),
            )
        return cls.model_validate(data)

    def aa(self):
        left = self.arms[0]
        return type(self).model_validate(
            {
                **self.model_dump(),
                **({"differences": ()} if self.version == 2 else {}),
                "change": "A/A",
                "variant_id": "aa",
                "hypothesis": "Identical scripts yield identical outcomes"
                if self.version == 1
                else "Identical configurations have no systematic difference",
                "prediction": (0, 0),
                "falsifier": "Nonzero paired score difference",
                "direction": "unchanged",
                "arms": [
                    left,
                    left.model_copy(
                        update={
                            "label": "repeat" if left.label != "repeat" else "repeat-aa"
                        }
                    ),
                ],
            }
        )

    def trials(self):
        assignment = splits(self.fingerprint.split_seed)
        rng = random.Random(self.fingerprint.split_seed)
        for epoch in range(1, self.epochs + 1):
            for case in CASES:
                if self.split in ("all", assignment[case.id]):
                    for arm in rng.sample(self.arms, 2):
                        yield (
                            (case.id, "order", epoch, self.condition, arm.label),
                            case,
                            arm,
                        )


# Suites that compare two worker builds instead of two configurations.
WORKER_PILOTS = {"discovery": discovery, "commands": commands}


class WorkerBuild(Schema):
    commit: str = Field(pattern="^[0-9a-f]{40}$")
    image: str
    api_env: Literal["PATINA_EVAL_CANDIDATE_API"]


class LiveArm(Configuration):
    worker: WorkerBuild | None = Field(default=None, exclude_if=lambda v: v is None)
    app_key_env: str = Field(pattern=r"^[A-Z_][A-Z0-9_]*$")
    condition: Condition
    limits: dict[str, dict[str, PositiveInt]] = Field(
        default_factory=lambda data: resolve(data["condition"])
    )

    @model_validator(mode="after")
    def registered(self):
        if self.condition in RECOVERY or self.limits != resolve(self.condition):
            raise ValueError("unregistered quotation condition or limits")
        if self.limits and (
            self.model != "gpt-6.2-sol" or self.limits.keys() != {c.id for c in CASES}
        ):
            raise ValueError("pressure requires the Sol quotation limits")
        return self


class ChildPin(Schema):
    """One identical catalog selector on both arms."""

    id: UUID
    version: PositiveInt
    name: str = Field(pattern=r"^[A-Za-z0-9_-]{1,64}$")
    purpose: str = Field(max_length=200)


class LiveComparison(Manifest):
    version: Literal[2]
    suite: Literal["quotation", "decomposition", "discovery", "commands"] = "quotation"
    scenarios: tuple[str, ...] = Field(default=(), exclude_if=lambda v: not v)
    planning: bool = Field(default=False, exclude_if=lambda v: not v)
    child: ChildPin | None = Field(default=None, exclude_if=lambda v: v is None)
    mechanism: Literal[
        "answer_bytes",
        "tool_calls",
        "model_calls",
        "child_runs",
        "plans_created",
        "empty_searches",
        "job_calls",
    ]
    profile: str
    deployment: str
    order_seed: int
    differences: tuple[Literal["condition", "profile_revision", "worker"], ...]
    arms: tuple[LiveArm, LiveArm]
    diagnostics: tuple[str, ...] = Field(default=(), exclude_if=lambda v: not v)
    stop_rule: str | None = Field(default=None, exclude_if=lambda v: v is None)

    @model_validator(mode="after")
    def matched(self):
        if self.condition != "baseline":
            raise ValueError("declare live conditions on each arm")
        left, right = self.arms
        pilot = WORKER_PILOTS.get(self.suite)
        if pilot:
            f = self.fingerprint
            if (
                (f.split_id, f.split_seed) != (pilot.DATASET, pilot.SEED)
                or self.mechanism not in pilot.MECHANISMS
                or self.diagnostics != pilot.DIAGNOSTICS
                or not self.stop_rule
                or self.child
                or left.worker
                or left.condition != "baseline"
                or self.differences != (() if self.variant_id == "aa" else ("worker",))
                or (right.worker and left.app_key_env == right.app_key_env)
            ):
                raise ValueError(
                    f"{self.suite} requires a fixed split and isolated worker pair"
                )
        elif (
            left.worker
            or right.worker
            or self.mechanism in ("empty_searches", "job_calls")
            or self.diagnostics
            or self.stop_rule
        ):
            raise ValueError("worker comparison only")
        if (self.suite == "commands") != bool(self.scenarios) or (
            set(self.scenarios) - set(commands.SCENARIOS)
        ):
            raise ValueError("commands comparisons name their scenarios")
        if self.suite == "decomposition" and (
            any(a.condition != "baseline" for a in self.arms)
            or left.app_key_env != right.app_key_env
            or set(self.differences) - {"profile_revision"}
        ):
            raise ValueError(
                "decomposition requires the same application and baseline conditions"
            )
        if self.planning and self.child is None:
            raise ValueError("planning requires a shared catalog pin")
        if self.mechanism == "plans_created" and not self.planning:
            raise ValueError("plans_created requires planning opt-in")
        if self.mechanism == "child_runs" and self.child is None:
            raise ValueError("child_runs requires a shared catalog pin")
        changed = {
            k
            for k in LiveArm.model_fields
            if k not in ("label", "app_key_env", "limits")
            and getattr(left, k) != getattr(right, k)
        }
        if changed != set(self.differences) or len(changed) != len(self.differences):
            raise ValueError("arms differ outside the declared differences")
        return self

    def settings(self, label):
        for arm in self.arms:
            if arm.label == label:
                return arm
        raise ValueError("unexpected arm")

    def endpoint(self, arm):
        if arm.worker:
            return os.getenv(arm.worker.api_env, "unset").rstrip("/")
        return self.deployment

    def trials(self):
        if self.suite == "discovery":
            tasks = discovery.cases()
            assignment = discovery.splits(self.fingerprint.split_seed)
        elif self.suite == "commands":
            tasks = [c for c in commands.cases() if c.scenario in self.scenarios]
            assignment = commands.splits(self.fingerprint.split_seed)
        elif self.suite == "decomposition":
            tasks = decomposition.cases()
            assignment = decomposition.splits(self.fingerprint.split_seed)
        else:
            tasks = CASES
            assignment = splits(self.fingerprint.split_seed)
        blocks = [
            (case, epoch)
            for case in tasks
            if self.split in ("all", assignment[case.id])
            for epoch in range(1, self.epochs + 1)
        ]
        rng = random.Random(self.order_seed)
        rng.shuffle(blocks)
        for case, epoch in blocks:
            for arm in rng.sample(self.arms, 2):
                yield (case.id, "order", epoch, arm.condition, arm.label), case, arm


def splits(seed):
    # Keep all directions on both sides, then draw within one tag pair of the best balance.
    total = Counter(t for c in CASES for t in c.tags)

    def imbalance(group):
        counts = Counter(t for c in group for t in c.tags)
        return sum(abs(2 * counts[t] - n) for t, n in total.items())

    options = list(combinations(sorted(CASES, key=lambda c: c.id), len(CASES) // 2))
    directions = {c.direction for c in CASES}
    feasible = [
        g
        for g in options
        if all(
            abs(2 * sum(c.tier == tier for c in g) - total["tier:" + tier]) <= 1
            for tier in {c.tier for c in CASES}
        )
        and {c.direction for c in g}
        == directions
        == {c.direction for c in CASES if c not in g}
    ]
    minimum = min(map(imbalance, feasible))
    holdout = random.Random(seed).choice(
        [g for g in feasible if imbalance(g) <= minimum + 2]
    )
    return {c.id: "holdout" if c in holdout else "dev" for c in CASES}


class Calibration(TrialSettings):
    """A single real configuration, never inferred from a scripted pair."""

    fingerprint: Fingerprint
    suite: Suite = "quotation"
    arm: Configuration
    child: ChildPin | None = Field(default=None, exclude_if=lambda v: v is None)
    planning: bool = Field(default=False, exclude_if=lambda v: not v)
    seconds: PositiveInt
    profile: str
    deployment: str
    retries: Literal[0] = 0

    @model_validator(mode="after")
    def check_revision(self):
        f = self.fingerprint
        if (f.dataset, f.grader) != revisions(
            self.suite
        ) or f.model_snapshot != self.arm.model:
            raise ValueError("calibration revision or model mismatch")
        if (self.child or self.planning) and (
            self.suite != "decomposition" or not self.child
        ):
            raise ValueError("decomposition child calibration requires a pin")
        if self.limits and self.arm.model != "gpt-6.2-sol":
            raise ValueError(
                "pressure calibration requires the baseline model gpt-6.2-sol"
            )
        return self

    @classmethod
    def read(cls, path, suite=None):
        data = tomllib.loads(path.read_text())
        suite = suite or data.get("suite", "quotation")
        if data.get("suite", suite) != suite:
            raise ValueError("suite conflicts with pinned calibration manifest")
        # Resolve the shared quotation template once. Never repin a saved suite.
        if suite != "quotation" and "suite" not in data:
            f = data["fingerprint"]
            if (f["dataset"], f["grader"]) == (DATASET, GRADER):
                dataset, grader = revisions(suite)
                f.update(dataset=dataset, grader=grader, split_id=dataset)
                if suite == "decomposition":
                    f["split_seed"] = decomposition.SEED
            if "protected" in data:
                data["protected"] = [
                    suite if k == "quotation" else k for k in data["protected"]
                ]
        data.setdefault("protected", protected_metrics(suite))
        data["suite"] = suite
        return cls(
            **data,
            profile=os.getenv("PATINA_EVAL_PROFILE", "unset"),
            deployment=os.getenv("PATINA_EVAL_API", "unset").rstrip("/"),
        )

    @property
    def cases(self):
        if self.suite == "quotation":
            return CASES
        if self.suite == "decomposition":
            assignment = decomposition.splits(self.fingerprint.split_seed)
            return tuple(c for c in decomposition.cases() if assignment[c.id] == "dev")
        tasks = RECOVERY.get(self.condition, {}).get("tasks")
        return tuple(
            c
            for c in cases()
            if c.suite == self.suite and (tasks is None or c.id in tasks)
        )

    def trials(self):
        for c in self.cases:
            yield (c.id, "order", 1, self.condition, self.arm.label), c, self.arm
