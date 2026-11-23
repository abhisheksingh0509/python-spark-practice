"""Smoke-run every solution and report PASS/FAIL counts. Takes a few minutes.

Use it to confirm the repo is healthy after regenerating data or changing src/.

    python run_all_solutions.py            # all coding days (Days 01-24, 31-44)
    python run_all_solutions.py 5 6 7      # just those days
"""

from __future__ import annotations

import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent


def main() -> int:
    wanted = {int(a) for a in sys.argv[1:]} if len(sys.argv) > 1 else None
    files = sorted(ROOT.glob("solutions/day*.py"))
    if wanted:
        files = [f for f in files if int(f.name[3:5]) in wanted]

    total_pass = total_fail = 0
    for f in files:
        out = subprocess.run([sys.executable, str(f)], capture_output=True, text=True, cwd=ROOT)
        text = out.stdout + out.stderr
        passed = len(re.findall(r"^\s+PASS ", text, re.M))
        failed = len(re.findall(r"^\s+(FAIL|ERR) ", text, re.M))
        total_pass += passed
        total_fail += failed
        # A non-zero exit matters even when every check passed: a crash AFTER the checks
        # (in a summary print, say) still means the file is broken for the user.
        crashed = out.returncode != 0
        bad = failed > 0 or passed == 0 or crashed
        status = "BAD" if bad else "ok "
        note = "  <- non-zero exit" if crashed else ""
        print(f"[{status}] {f.name:<38} {passed} pass, {failed} fail{note}")
        if bad:
            total_fail += crashed and not failed
            for line in text.splitlines():
                if re.match(r"^\s+(FAIL|ERR) ", line) or "Error:" in line:
                    print(f"        {line.strip()[:160]}")

    print(f"\nTOTAL: {total_pass} pass, {total_fail} fail across {len(files)} days")
    return 1 if total_fail else 0


if __name__ == "__main__":
    raise SystemExit(main())
