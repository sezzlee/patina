"""Read JSON claims without choosing a winner between conflicting keys."""

import json
import re

DUPLICATE = object()
# A reply that is exactly one fenced block carries the same claims as the bare JSON.
FENCE = re.compile(r"\A\s*```(?:json)?[ \t]*\n(.*?)\n?```\s*\Z", re.DOTALL)


def mark_duplicates(pairs):
    # Keep the marker at the repeated key's path. Neither value is authoritative.
    result = {}
    for key, value in pairs:
        result[key] = DUPLICATE if key in result else value
    return result


def unfence(text):
    # Workspace files arrive as bytes and must parse as written; only replies are unfenced.
    match = FENCE.match(text) if isinstance(text, str) else None
    return match.group(1) if match else text


def parse_object(text, **options):
    try:
        value = json.loads(unfence(text), object_pairs_hook=mark_duplicates, **options)
    except (ValueError, RecursionError):
        return {}
    return value if isinstance(value, dict) else {}
