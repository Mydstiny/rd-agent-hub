#!/usr/bin/env python3
"""
User-initiated stdio fixture recorder & automatic sanitizer for RD Agent Hub adapters.

Usage (only run manually by a developer when intentionally recording a trace):
  python3 tools/record-fixture/record.py --out fixture.ndjson -- <command> [args...]

Captures stdin/stdout JSON lines as {"dir":"in","expect":...} / {"dir":"out","line":...}
and redacts emails, home paths, bearer tokens, and secret-looking keys before saving.
"""

import argparse
import json
import os
import re
import subprocess
import sys
import threading

EMAIL_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
BEARER_RE = re.compile(r"(?i)(bearer\s+)[A-Za-z0-9._\-+/=]{12,}")
SECRET_PREFIX_RE = re.compile(r"\b(sk|pk|ghp|gho|ghu|ghs|xoxb|xoxp)-[A-Za-z0-9_\-]{12,}\b")
HOME_DIR = os.path.expanduser("~")
SENSITIVE_KEY_PARTS = ("token", "secret", "password", "passwd", "authorization", "cookie", "apikey", "api_key")


def sanitize_str(s: str) -> str:
    if HOME_DIR and HOME_DIR != "/" and HOME_DIR in s:
        s = s.replace(HOME_DIR, "/Users/fixture-user")
    s = EMAIL_RE.sub("user@example.invalid", s)
    s = BEARER_RE.sub(r"\1<REDACTED>", s)
    s = SECRET_PREFIX_RE.sub("<REDACTED_SECRET>", s)
    return s


def sanitize_obj(obj):
    if isinstance(obj, str):
        return sanitize_str(obj)
    if isinstance(obj, list):
        return [sanitize_obj(v) for v in obj]
    if isinstance(obj, dict):
        out = {}
        for k, v in obj.items():
            low = k.lower()
            if any(part in low for part in SENSITIVE_KEY_PARTS):
                out[k] = "<REDACTED>"
            else:
                out[k] = sanitize_obj(v)
        return out
    return obj


def main() -> int:
    parser = argparse.ArgumentParser(description="Record sanitized NDJSON adapter fixtures")
    parser.add_argument("--out", required=True, help="Output .ndjson fixture path")
    parser.add_argument("cmd", nargs=argparse.REMAINDER, help="Command after --")
    args = parser.parse_args()

    cmd = args.cmd
    if cmd and cmd[0] == "--":
        cmd = cmd[1:]
    if not cmd:
        parser.error("Provide the target command after --")

    lock = threading.Lock()
    out_file = open(args.out, "w", encoding="utf-8")
    out_file.write("# Recorded and sanitized by tools/record-fixture/record.py\n")

    proc = subprocess.Popen(
        cmd,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=sys.stderr,
        text=True,
        bufsize=1,
    )
    assert proc.stdin is not None and proc.stdout is not None

    def pump_stdin():
        for line in sys.stdin:
            proc.stdin.write(line)
            proc.stdin.flush()
            trimmed = line.strip()
            if not trimmed:
                continue
            try:
                parsed = sanitize_obj(json.loads(trimmed))
                with lock:
                    out_file.write(json.dumps({"dir": "in", "expect": parsed}, ensure_ascii=False) + "\n")
                    out_file.flush()
            except json.JSONDecodeError:
                pass
        proc.stdin.close()

    def pump_stdout():
        for line in proc.stdout:
            sys.stdout.write(line)
            sys.stdout.flush()
            trimmed = line.strip()
            if not trimmed:
                continue
            try:
                parsed = sanitize_obj(json.loads(trimmed))
                with lock:
                    out_file.write(json.dumps({"dir": "out", "line": parsed}, ensure_ascii=False) + "\n")
                    out_file.flush()
            except json.JSONDecodeError:
                pass

    t_in = threading.Thread(target=pump_stdin, daemon=True)
    t_out = threading.Thread(target=pump_stdout, daemon=True)
    t_in.start()
    t_out.start()

    code = proc.wait()
    t_out.join(timeout=2.0)
    out_file.close()
    return code


if __name__ == "__main__":
    raise SystemExit(main())
