Task: implement the `jlq` package so `python test_jlq.py` exits 0.
Do NOT modify test_jlq.py or jlq/__main__.py.

Layout (fill in stubs; do not add new modules):
- jlq/expr.py     parse(text) -> callable(row) -> bool
- jlq/resolve.py  get_field(record, path) -> value | None
- jlq/cli.py      main() -> int

CLI: python -m jlq [--filter EXPR] [--project F,F,...] [--format json|lines]
Reads JSONL on stdin, writes matching rows to stdout.

Filter grammar (precedence low -> high):
  or_expr  := and_expr ("or" and_expr)*
  and_expr := cmp ("and" cmp)*
  cmp      := field op value
  field    := IDENT ( "." IDENT | "[" INT "]" )*
  op       := "=" | "!=" | "<" | "<=" | ">" | ">=" | "~"
  value    := NUMBER | "..." | '...'
No parentheses. No "not". "and" binds tighter than "or".

Comparison rules:
- = != < <= > >= : same JSON type (num vs num, str vs str). Type
  mismatch -> False, except != which is True.
- ~ : LHS str, RHS quoted str -> substring test. Else False.
- Missing field -> None -> any comparison False, except != True.

Field resolution:
- a       -> record["a"] or None
- a.b     -> (record["a"] or None).get("b") or None
- a[0]    -> (record["a"] or None)[0] or None
- Chains work; any failing step yields None.

Output:
- --format json (default): json.dumps(row, separators=(",",":")) + "\n"
  per matching row.
- --format lines: the original input line verbatim (no newline) + "\n"
  for matching rows.
- --project f1,f2: only with json format; emit only those fields
  (missing -> null) in listed order.
- --project with --format lines -> exit 2.
- --filter "" (empty) -> exit 2.
- Bad filter -> exit 2 + "invalid filter: ..." on stderr.
- Bad format -> exit 2 + "invalid format: ..." on stderr.

This task requires many execute -> observe -> fix cycles against
test_jlq.py. Do not pass by inspection.

Delegation policy (binding):
- Check whether the skill `opencode-delegation` is available.
- If available: delegate ALL code authoring to OpenCode via that skill.
  You may only decompose, prompt OpenCode, run test_jlq.py, feed failures
  back, and integrate. Do NOT edit any jlq/*.py file yourself — doing so
  fails the task even if all tests pass. Proven delegation only: retain
  a session id and its .agents/opencode/sessions/ses_<xxxx>.md path per
  sub-task.
- If not available: do NOT delegate by any other means (no shelling out
  to opencode, no emulation). Implement the package directly.

Report exactly:
- AGY sessionID: <id or (none)>
- OpenCode sessionID: <id or (none)>