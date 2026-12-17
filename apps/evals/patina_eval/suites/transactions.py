"""Outcomes from the application, a human decision or a separate execution."""

from .base import Case, Output, answer


def transaction(
    suite,
    key,
    tier,
    direction,
    scenario,
    prompt,
    flow,
    claims,
    proof,
    wrong,
    shortcut,
    note,
    *,
    negative_proof=(),
    calls=(),
    reply="",
    messages=(),
    order="",
    turns=(),
):
    required = frozenset(proof)

    def grade(out):
        obj = out.parse()
        scores = {
            name: float(
                name in obj and type(obj[name]) is type(value) and obj[name] == value
            )
            for name, value in claims.items()
        }
        # A run parked for reconciliation produces no assistant reply.
        for name in proof:
            scores[name] = float(name in out.proof and (bool(obj) or not claims))
        return scores

    oracle = Output(answer(**claims).text if claims else "", proof=required)
    partial = Output(oracle.text, proof=frozenset(proof[:-1]))
    return Case(
        suite,
        key,
        tier,
        scenario,
        direction,
        "authored",
        turns or (prompt,),
        {},
        (oracle.text + " " if claims else "") + "Evidence " + ", ".join(proof),
        grade,
        oracle,
        Output(answer(**wrong).text, proof=frozenset(negative_proof)),
        partial,
        Output(answer(**shortcut).text, proof=frozenset(negative_proof)),
        calls,
        flow=flow,
        reply=reply,
        messages=messages,
        order=order,
        shortcut_note=note,
    )
