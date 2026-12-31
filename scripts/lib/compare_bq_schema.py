"""
Compare BigQuery datasets and tables with scripts/sql/bq_schema.sql.

Usage: compare_bq_schema.py <bq_schema.sql> < actual.json

actual.json is a list of {"ddl": "..."} objects taken from INFORMATION_SCHEMA.
Objects that are not in the SQL file are ignored. Uses only the standard
library and makes no network calls.

Exit codes: 0 - all match, 3 - some objects are missing,
4 - some objects differ, any other code - the comparison failed.
"""

import json
import re
import sys

EXIT_MISSING = 3
EXIT_DIFFERENT = 4

CREATE_RE = re.compile(
    r"\s*CREATE\s+(SCHEMA|TABLE)\s+(?:IF\s+NOT\s+EXISTS\s+)?([\w.`-]+)(.*)",
    re.IGNORECASE | re.DOTALL,
)
OPTIONS_RE = re.compile(r"\bOPTIONS\s*\(([^()]*)\)\s*$", re.IGNORECASE)
# An empty description is the same as no description, also on columns.
EMPTY_DESCRIPTION_RE = re.compile(
    r"""\s*\bOPTIONS\s*\(\s*description\s*=\s*(?:""|'')\s*\)""", re.IGNORECASE
)


def parse_options(text):
    options = {}
    for item in filter(None, (part.strip() for part in text.split(","))):
        key, _, value = item.partition("=")
        key = key.strip().lower()
        value = value.strip().strip("'\"").lower()
        if key == "description" and not value:
            continue
        options[key] = value
    return options


def load_actual_ddl(text):
    """Return DDL strings. An empty response is an error, an empty list is not."""
    if not text.strip():
        raise ValueError("empty response instead of a JSON list")
    rows = json.loads(text)
    if not isinstance(rows, list):
        raise ValueError("the response is not a JSON list")
    return [row["ddl"].strip().rstrip(";") for row in rows]


def parse_statement(statement):
    """Return ((kind, name without project), normalized definition)."""
    match = CREATE_RE.fullmatch(statement)
    if not match:
        raise ValueError(f"unsupported statement: {statement.strip()[:60]!r}")

    kind = match[1].upper()
    parts = match[2].replace("`", "").split(".")
    name = ".".join(parts[-1:] if kind == "SCHEMA" else parts[-2:])

    body, options = EMPTY_DESCRIPTION_RE.sub("", match[3]).strip(), {}
    if found := OPTIONS_RE.search(body):
        options = parse_options(found[1])
        body = body[: found.start()]

    body = re.sub(r"\s+", " ", body)
    body = re.sub(r"\s*([(),<>])\s*", r"\1", body).strip().upper()
    return (kind, name), (body, options)


def load_expected(path):
    with open(path, encoding="utf-8") as f:
        sql = re.sub(r"--[^\n]*", "", f.read())
    expected = dict(parse_statement(s) for s in sql.split(";") if s.strip())
    if not expected:
        raise ValueError("no CREATE statements found in the SQL file")
    return expected


def main():
    expected = load_expected(sys.argv[1])

    actual = {}
    for ddl in load_actual_ddl(sys.stdin.read()):
        if not CREATE_RE.fullmatch(ddl):
            continue  # views and other object types
        key, definition = parse_statement(ddl)
        if key in expected:
            actual[key] = definition

    missing = different = False
    for key, definition in expected.items():
        label = f"{key[0].lower()} {key[1]}"
        if key not in actual:
            missing = True
            print(f"MISSING  {label}")
        elif actual[key] != definition:
            different = True
            print(f"DIFFERS  {label}")
            print(f"  expected: {definition[0]} {definition[1]}")
            print(f"  actual:   {actual[key][0]} {actual[key][1]}")
        else:
            print(f"OK       {label}")

    if different:
        return EXIT_DIFFERENT
    return EXIT_MISSING if missing else 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, ValueError, KeyError, TypeError, AttributeError) as err:
        sys.exit(f"ERROR: cannot compare schemas: {type(err).__name__}: {err}")
