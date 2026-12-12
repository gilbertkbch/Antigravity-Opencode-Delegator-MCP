"""
Command-line entry point for jlq.

Contract (from the harness):
    main() -> int      # 0 on success, 2 on usage/filter/format error

Usage:
    python -m jlq [--filter EXPR] [--project F,F,...] [--format json|lines]

Input:
    JSONL on stdin. Each non-empty line is parsed independently with
    json.loads. A line that fails to parse is a hard error -> exit 2
    with "invalid input: <msg>" on stderr.

Output:
    --format json  (default):
        for each matching row, print
            json.dumps(row, separators=(",", ":")) + "\\n"
        If --project is set, print only those fields in the order given,
        with missing fields emitted as null:
            {"a": 1, "z": null}
        Key order in the emitted object must match the --project list.

    --format lines:
        for each matching row, print the ORIGINAL input line verbatim
        (leading/trailing whitespace preserved, no trailing newline
        beyond the one added) + "\\n".
        --project is INVALID with --format lines -> exit 2.

Errors (stderr, exit 2):
    "invalid format: <arg>"     -- format not in {"json","lines"}
    "invalid filter: <msg>"     -- expr.parse raised ValueError
    "invalid filter: empty"     -- --filter "" given
    "invalid input: <msg>"      -- a stdin line failed json.loads
    "invalid: --project requires --format json"
                                 -- --project with --format lines
    Any other unexpected exception -> re-raise (let the harness see it).

Order of evaluation per row:
    1. parse the filter once (NOT per row)
    2. json.loads the row
    3. predicate(row)
    4. if True: emit via the selected formatter
"""

import sys


def main(argv=None):
    """Parse argv, read stdin, emit matches, return exit code."""
    raise NotImplementedError("implement main()")