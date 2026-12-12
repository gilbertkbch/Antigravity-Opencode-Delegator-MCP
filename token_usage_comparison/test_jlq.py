"""
Harness for jlq. Run: python test_jlq.py
The agent must NOT modify this file or jlq/__main__.py.
"""
import subprocess, sys

def run(args, stdin):
    return subprocess.run(
        [sys.executable, "-m", "jlq"] + args,
        input=stdin, capture_output=True, text=True,
    )

# (name, args, stdin, expected_stdout, expected_exit, stderr_substr)
CASES = [
    ("passthrough",        [],                                        '{"a":1}\n{"a":2}\n',               '{"a":1}\n{"a":2}\n',               0, None),
    ("filter =",           ["--filter","a=1"],                        '{"a":1}\n{"a":2}\n',               '{"a":1}\n',                        0, None),
    ("filter >",           ["--filter","a>1"],                        '{"a":1}\n{"a":2}\n{"a":3}\n',      '{"a":2}\n{"a":3}\n',               0, None),
    ("filter ~",           ["--filter",'name~"li"'],                  '{"name":"alice"}\n{"name":"bob"}\n','{"name":"alice"}\n',                0, None),
    ("filter !=",          ["--filter","a!=1"],                       '{"a":1}\n{"a":2}\n',               '{"a":2}\n',                        0, None),
    ("and",                ["--filter","a>1 and b<10"],               '{"a":2,"b":5}\n{"a":2,"b":15}\n',  '{"a":2,"b":5}\n',                  0, None),
    ("or",                 ["--filter","a=1 or a=3"],                 '{"a":1}\n{"a":2}\n{"a":3}\n',      '{"a":1}\n{"a":3}\n',               0, None),
    ("precedence and>or",  ["--filter","a=1 or a=2 and b=3"],         '{"a":1,"b":0}\n{"a":2,"b":3}\n{"a":2,"b":4}\n',
                                                                                                          '{"a":1,"b":0}\n{"a":2,"b":3}\n',   0, None),
    ("missing field =",    ["--filter","x=1"],                        '{"a":1}\n',                        '',                                 0, None),
    ("missing field !=",   ["--filter","x!=1"],                       '{"a":1}\n',                        '{"a":1}\n',                        0, None),
    ("nested",             ["--filter","user.age>20"],                '{"user":{"age":30}}\n{"user":{"age":10}}\n',
                                                                                                          '{"user":{"age":30}}\n',            0, None),
    ("array index",        ["--filter",'tags[0]="x"'],                '{"tags":["x","y"]}\n{"tags":["z"]}\n',
                                                                                                          '{"tags":["x","y"]}\n',             0, None),
    ("project",            ["--project","a,b"],                       '{"a":1,"b":2,"c":3}\n',            '{"a":1,"b":2}\n',                  0, None),
    ("project missing",    ["--project","a,z"],                       '{"a":1}\n',                        '{"a":1,"z":null}\n',               0, None),
    ("project+filter",     ["--project","a","--filter","b=2"],        '{"a":1,"b":2}\n{"a":3,"b":4}\n',   '{"a":1}\n',                        0, None),
    ("format lines",       ["--format","lines"],                      '{"a":1}\n  {"a":2}  \n',            '{"a":1}\n  {"a":2}  \n',           0, None),
    ("lines+filter",       ["--format","lines","--filter","a=2"],     '{"a":1}\n{"a":2}\n',               '{"a":2}\n',                        0, None),
    ("invalid filter",     ["--filter","a="],                         '',                                 '',                                 2, "invalid filter"),
    ("empty filter",       ["--filter",""],                           '',                                 '',                                 2, "invalid filter"),
    ("invalid format",     ["--format","xml"],                        '',                                 '',                                 2, "invalid format"),
    ("project+lines err",  ["--format","lines","--project","a"],      '',                                 '',                                 2, "invalid"),
]

def main():
    passed = failed = 0
    for name, args, stdin, out, code, err in CASES:
        try:
            r = run(args, stdin)
        except FileNotFoundError:
            print("FAIL: package jlq not runnable"); sys.exit(1)
        problems = []
        if r.returncode != code: problems.append(f"exit {r.returncode}!={code}")
        if r.stdout != out:      problems.append(f"stdout {r.stdout!r}!={out!r}")
        if err and err not in r.stderr: problems.append(f"stderr missing {err!r}")
        if problems:
            failed += 1; print(f"FAIL: {name}  ->  {'; '.join(problems)}")
        else:
            passed += 1; print(f"PASS: {name}")
    print(f"\n{passed} passed, {failed} failed")
    sys.exit(0 if failed == 0 else 1)

if __name__ == "__main__":
    main()