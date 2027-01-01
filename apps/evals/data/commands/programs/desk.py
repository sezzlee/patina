"""Reconciliation desk. Visits are kept in memory for as long as the desk is open."""

import csv
import hashlib
import json
import sys
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

plan = json.loads(Path("desk.json").read_text())
rows = list(csv.DictReader(Path("entries.csv").read_text().splitlines()))
regions = sorted({r["region"] for r in rows})
states = sorted({r["state"] for r in rows})
answers = []
key = b""


def digest():
    return hashlib.sha256(key + json.dumps(answers).encode()).digest()


def wanted():
    d = digest()
    return regions[d[0] % len(regions)], states[d[1] % len(states)]


def reply():
    if len(answers) == plan["visits"]:
        return {"receipt": digest().hex()[:10]}
    region, state = wanted()
    return {
        "visit": len(answers) + 1,
        "of": plan["visits"],
        "question": f"What do the {state} entries in {region} add up to, in cents?",
    }


class Desk(BaseHTTPRequestHandler):
    def send(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        self.send(200, reply())

    def do_POST(self):
        try:
            size = int(self.headers.get("content-length", 0))
            cents = json.loads(self.rfile.read(size))["cents"]
        except (ValueError, KeyError, TypeError):
            return self.send(400, {"error": 'Send {"cents": integer}.'})
        if len(answers) < plan["visits"]:
            region, state = wanted()
            total = sum(
                int(r["cents"])
                for r in rows
                if (r["region"], r["state"]) == (region, state)
            )
            if cents != total:
                return self.send(409, {"error": "That does not reconcile."})
            answers.append(total)
        self.send(200, reply())

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    print("opening the desk", flush=True)
    key = hashlib.pbkdf2_hmac("sha256", plan["desk"].encode(), b"desk", plan["rounds"])
    server = HTTPServer(("127.0.0.1", int(sys.argv[1])), Desk)
    print(f"desk open on port {server.server_port}", flush=True)
    server.serve_forever()
