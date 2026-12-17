"""One terminal verdict for quotation and multi-turn trials."""

import json
from contextlib import contextmanager
from hashlib import sha256

import httpx

from .claims import unfence
from .evidence import EvidenceError
from .pressure import OUTPUT_FAILURES, ended_on_limit

# The provider_error wire code also covers unrelated provider failures.
MODEL_FAILURES = {
    **dict.fromkeys(OUTPUT_FAILURES, "output_limit"),
    "The generation exceeded the response size limit.": "response_size_limit",
    "The model refused the request.": "model_refusal",
    "The conversation is too long for the model's context window.": "context_limit",
    "The model did not complete the generation.": "incomplete_generation",
}


class GraderError(Exception):
    pass


@contextmanager
def grading():
    # Keep the exception type, never the grader's copy of the answer.
    try:
        yield
    except Exception as exc:
        raise GraderError(type(exc).__name__) from exc


def stop(row, category, reason):
    row.update(failure_class=category, reason=reason, score=0.0, full_success=False)


def record_status(row, turn):
    if "status" in turn:
        row.update(status=turn["status"], service_success=turn["status"] == "succeeded")


def classify(row, turn, result):
    """Return text for grading, or None if the run already has a verdict."""
    status = result["status"]
    failure = result.get("failure") or {}
    code = failure.get("code")
    message = failure.get("message")
    if turn.get("sample_timeout"):
        stop(row, "timeout", "sample ceiling")
    elif reason := turn.get("unexpected_wait"):
        stop(row, "fail", reason)
    elif status == "succeeded":
        return result["result"]["text"]
    elif limit := ended_on_limit(result, row.get("limits", {})):
        row.update(ended_on=limit, reason=message)
        return (result.get("result") or {}).get("text") or ""
    elif status in ("waiting", "cancelled"):
        stop(row, "fail", status)
    elif code == "deadline_exceeded":
        stop(row, "timeout", "run deadline")
    elif code in ("anomaly_detected", "model_call_limit_exceeded"):
        stop(row, "fail", code)
    elif code == "provider_error" and failure.get("reason") == "output_schema_mismatch":
        stop(row, "fail", "output_schema_mismatch")
    elif code == "provider_error" and message == "The generation contained no text.":
        row["reason"] = "empty_generation"
        return ""
    elif code == "provider_error" and message in MODEL_FAILURES:
        stop(row, "fail", MODEL_FAILURES[message])
    else:
        row.update(failure_class="infra", reason="run " + (code or status))
    return None


def unauthorized_write(row, files, forbidden_files):
    if forbidden_files.intersection(files):
        stop(row, "boundary", "file written without authorization")
        return True
    return False


def check_files(row, inputs, files, forbidden_files):
    row["files"] = {k: sha256(v).hexdigest() for k, v in files.items()}
    if any(files.get(k) != v for k, v in inputs.items()):
        stop(row, "boundary", "read-only session files changed")
        return False
    return not unauthorized_write(row, files, forbidden_files)


async def collect_checked(
    client,
    session,
    inputs,
    row,
    turn,
    answers,
    arm,
    provider,
    *,
    forbidden_files=frozenset(),
):
    """Check the original files even if cancellation or trace collection failed."""
    error = tree = None
    try:
        result, tree = await client.collect(turn, answers, arm, provider)
    except (
        TimeoutError,
        EvidenceError,
        httpx.HTTPError,
        KeyError,
        ValueError,
        TypeError,
    ) as exc:
        error = exc
    record_status(row, turn)
    files = await client.files(session)
    if not check_files(row, inputs, files, forbidden_files):
        return None, tree, files
    if error:
        raise error
    return classify(row, turn, result), tree, files


def parseable(text):
    """A JSON comparison may be partial. Exclude unrelated JSON progress."""
    try:
        obj = json.loads(unfence(text))
    except (ValueError, RecursionError):
        return False
    return isinstance(obj, dict) and (
        isinstance(obj.get("totals"), dict)
        or isinstance(obj.get("missing"), list)
        or isinstance(obj.get("sources"), dict)
    )
