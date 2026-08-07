"""Day 04 — solutions."""

from __future__ import annotations

import csv
import json
import sys
from datetime import date, datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from exercises.day04_parsing_files import CSV_PATH, EXPECTED_HEADER, JSON_PATH  # noqa: E402
from src.asserts import assert_equal, check, header  # noqa: E402

DATE_FORMATS = ("%Y-%m-%d", "%d/%m/%Y")          # priority order matters; never guess
TRUE = {"true", "1", "yes", "y", "t"}
FALSE = {"false", "0", "no", "n", "f"}


def read_csv_rows(path):
    good, rejects = [], []
    with path.open("r", encoding="utf-8", newline="") as fh:
        reader = csv.reader(fh)                  # reader over the FILE OBJECT -> streaming + RFC4180
        header = next(reader)
        for lineno, fields in enumerate(reader, start=2):
            if not fields or all(f.strip() == "" for f in fields):
                rejects.append((lineno, "blank"))
            elif len(fields) != len(header):
                rejects.append((lineno, "ragged"))
            else:
                good.append(dict(zip(header, fields)))
    return good, rejects


def parse_date_multi(raw):
    raw = (raw or "").strip()
    if not raw:
        return None
    for fmt in DATE_FORMATS:
        try:
            return datetime.strptime(raw, fmt).date()
        except ValueError:
            continue
    return None


def parse_bool(raw):
    v = (raw or "").strip().lower()
    if v in TRUE:
        return True
    if v in FALSE:
        return False
    return None                                   # unknown != false


def parse_amount(raw):
    v = (raw or "").replace(" ", "").replace(" ", "").strip()
    if not v:
        return None
    try:
        return float(v)
    except ValueError:
        return None


def stream_json(path):
    with path.open("r", encoding="utf-8") as fh:
        for lineno, line in enumerate(fh, start=1):   # lazy: one line in memory at a time
            line = line.strip()
            if not line:
                continue
            try:
                yield lineno, json.loads(line), None
            except json.JSONDecodeError as exc:
                yield lineno, None, f"{type(exc).__name__}: {exc.msg} at col {exc.colno}"


def flatten_ticket(rec):
    tags = rec.get("tags") or []
    meta = rec.get("meta") or {}
    return {
        "ticket_id": rec.get("ticket_id"),
        "tag_count": len(tags),
        "tags": "|".join(tags),
        "channel": meta.get("channel"),
        "csat": meta.get("csat"),
    }


def main():
    header("Day 04 — solutions")

    if not CSV_PATH.exists():
        print("  data missing — run: python -m src.datagen")
        return

    def t1():
        good, rejects = read_csv_rows(CSV_PATH)
        assert_equal(len(good), 500, "well-formed data rows")
        assert_equal(sorted({r for _, r in rejects}), ["blank", "ragged"])
        assert_equal(sum(1 for _, r in rejects if r == "ragged"), 3)
        assert_equal(list(good[0].keys()), EXPECTED_HEADER)
        cities = {r["city"] for r in good}
        assert_equal("Berlin, DE" in cities, True)
        assert_equal('London "The City"' in cities, True)

    def t2():
        assert_equal(parse_date_multi("2024-03-01"), date(2024, 3, 1))
        assert_equal(parse_date_multi("01/03/2024"), date(2024, 3, 1))
        assert_equal(parse_date_multi("2024-13-45"), None)
        assert_equal(parse_date_multi(""), None)

    def t3():
        assert_equal([parse_bool(v) for v in ["true", "TRUE", "1", "yes", "N", "", "maybe"]],
                     [True, True, True, True, False, None, None])

    def t4():
        assert_equal([parse_amount(v) for v in ["10000", "20 000", "", "1e4", "-500", "35000.50"]],
                     [10000.0, 20000.0, None, 10000.0, -500.0, 35000.5])

    def t5():
        rows = list(stream_json(JSON_PATH))
        assert_equal(len(rows), 400)
        assert_equal(len([r for _, r, e in rows if e is None]), 398)
        assert_equal(len([n for n, _, e in rows if e is not None]), 2)

    def t6():
        assert_equal(flatten_ticket({"ticket_id": "T1", "tags": ["a", "b"],
                                     "meta": {"channel": "chat", "csat": 4}}),
                     {"ticket_id": "T1", "tag_count": 2, "tags": "a|b", "channel": "chat", "csat": 4})
        assert_equal(flatten_ticket({"ticket_id": "T2"}),
                     {"ticket_id": "T2", "tag_count": 0, "tags": "", "channel": None, "csat": None})

    for name, fn in [("1. read_csv_rows + rejects", t1), ("2. parse_date_multi", t2),
                     ("3. parse_bool", t3), ("4. parse_amount", t4),
                     ("5. stream_json", t5), ("6. flatten_ticket", t6)]:
        check(name, fn)

    print("""
Notes worth internalising
  1. csv.reader over the file object: streaming AND correct quoting. line.split(',') would
     have silently shifted every column on the 'Berlin, DE' rows -> corrupt data, no error.
  2. Two explicit formats beat one clever guesser. '01/03/2024' is 1 March or 3 January
     depending on who wrote it; the pipeline must not decide that by accident.
  3. None vs False matters. 'we don't know' is not 'no'.
  5. The generator yields the ERROR alongside the row. Neither crashing nor silently dropping
     is acceptable — this is the quarantine pattern in 4 lines.
  6. `rec.get("meta") or {}` handles both missing AND explicit-null. `.get("meta", {})` does not.
""")


if __name__ == "__main__":
    main()
