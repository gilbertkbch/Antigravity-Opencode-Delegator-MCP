"""
Field resolution for jlq filter expressions.

Contract (from the harness):
    get_field(record, path) -> value | None

    path is a pre-parsed list of steps:
        str   -> object key lookup
        int   -> array index

    Examples:
        get_field({"a": 1}, ["a"])                          -> 1
        get_field({"user": {"age": 30}}, ["user", "age"])    -> 30
        get_field({"tags": ["x", "y"]}, ["tags", 0])         -> "x"
        get_field({"a": 1}, ["b"])                           -> None
        get_field({"a": 1}, ["a", "b"])                      -> None  (a is not a dict)
        get_field({"tags": ["x"]}, ["tags", 5])              -> None  (out of range)
        get_field({"a": 1}, ["tags", 0])                     -> None  (missing parent)

    Rules:
        - Any failing step (missing key, wrong type, index out of range,
          non-int index on a list, non-str key on a dict) yields None.
        - Empty path is not a valid call; the parser guarantees len >= 1.
        - Never raises on malformed data; always returns None on failure.
"""


def get_field(record, path):
    """Return the value at `path` in `record`, or None if unreachable."""
    raise NotImplementedError("implement get_field()")