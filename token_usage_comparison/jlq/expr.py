"""
Filter-expression parser for jlq.

Contract (from the harness):
    parse(text: str) -> callable(row: dict) -> bool

    The returned predicate is called once per input row. It must never
    raise on ordinary row data — missing fields, type mismatches, and
    absent nested keys all fold to False (except `!=`, which folds to True).

Grammar (precedence low -> high; no parentheses, no `not`):
    expr     := and_expr ("or" and_expr)*
    and_expr := cmp ("and" cmp)*
    cmp      := field op value
    field    := IDENT ( "." IDENT | "[" INT "]" )*
    op       := "=" | "!=" | "<" | "<=" | ">" | ">=" | "~"
    value    := NUMBER | STRING | STRING      # STRING is "..." or '...'

    "and" binds tighter than "or".
    A bare `IDENT` field with no ops is INVALID (must have an operator).

Value types (parsed from the token, at parse time):
    NUMBER   -> int if it has no "." and no exponent, else float
    "..."    -> str
    '...'    -> str

Comparison semantics (evaluated per row):
    lhs = get_field(row, path)      # from resolve.get_field
    rhs = literal value

    "=", "<", "<=", ">", ">=":
        If lhs is None                         -> False
        If type(lhs) and type(rhs) differ:
            (num vs str)                        -> False
        Else compare with the natural operator -> bool

    "!=":
        If lhs is None                         -> True   # missing != value
        If types differ                        -> True
        Else                                   -> lhs != rhs

    "~":
        If lhs is not a str or rhs is not a str -> False
        Else                                    -> rhs in lhs  (substring)

Parse-time errors (raise ValueError with a message; the CLI turns it into
exit 2 + "invalid filter: <msg>"):
    - empty / whitespace-only input
    - any token that isn't part of the grammar
    - a field with no operator or no value
    - unbalanced quotes
    - trailing tokens after a complete expression
    - `and`/`or` in a position that isn't between two comparisons

Suggested internal structure (you may reorganize, but keep `parse` as the
public entry point):

    _tokenize(text) -> list[str]
    _split_top(tokens, "or")  -> sub-expressions joined by or
    _split_top(tokens, "and") -> sub-expressions joined by and
    _parse_cmp(tokens)        -> callable
    _parse_field(tokens)      -> (path: list, consumed: int)
    _parse_value(tokens)      -> (value, consumed: int)
"""


def parse(text):
    """Parse `text` into a predicate `callable(row) -> bool`."""
    raise NotImplementedError("implement parse()")