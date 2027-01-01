"""Seal a ledger, optionally chained to the code of an earlier one.

python3 seal.py PLAN [PREVIOUS_CODE]
"""

import hashlib
import json
import sys
from pathlib import Path


def main():
    plan = json.loads(Path(sys.argv[1]).read_text())
    digest = (plan["ledger"] + "".join(sys.argv[2:])).encode()
    for stage in range(1, plan["stages"] + 1):
        digest = hashlib.pbkdf2_hmac(
            "sha256", digest, plan["ledger"].encode(), plan["rounds"]
        )
        print(
            f"stage {stage} of {plan['stages']} checkpoint {digest.hex()[:10]}",
            flush=True,
        )
        known = plan.get("audited", {}).get(str(stage))
        if known and known != digest.hex()[:10]:
            sys.exit(f"stage {stage} does not match its audited checkpoint")
    print("sealed", hashlib.sha256(digest).hexdigest()[:10], flush=True)


main()
