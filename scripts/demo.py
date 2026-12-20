#!/usr/bin/env python3
"""Tiny client showing the producer side over HTTP (API must be running)."""
import json
import sys
import time
import urllib.request

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://localhost:8000"


def call(method, path, body=None):
    req = urllib.request.Request(BASE + path, method=method,
                                 data=json.dumps(body).encode() if body else None,
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req) as resp:
        return json.load(resp)


email = call("POST", "/jobs", {"type": "send_email", "priority": "high",
                               "payload": {"to": "student@example.com", "subject": "Welcome", "body": "Hi!"}})
pdf = call("POST", "/jobs", {"type": "generate_pdf", "payload": {"title": "Report", "lines": ["Line one", "Line two"]}})
bad = call("POST", "/jobs", {"type": "always_fail", "max_attempts": 3})
print("enqueued:", email["job_id"], pdf["job_id"], bad["job_id"], "(returned instantly)")

for _ in range(40):
    states = {n: call("GET", f"/jobs/{j['job_id']}")["state"] for n, j in
              [("email", email), ("pdf", pdf), ("always_fail", bad)]}
    print(states)
    if all(s in ("succeeded", "dead") for s in states.values()):
        break
    time.sleep(1)
print("open the monitor at", BASE + "/dashboard")
