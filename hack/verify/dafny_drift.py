#!/usr/bin/env python3
# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Fail when code that a Dafny model describes changes without a new look at the model.

The models in docs/plans/telemetry/verify/ are written by hand from the code.
Dafny cannot see the code, so a change there can make a model stale while
`dafny verify` still passes. modelled-code.json in that directory lists the
code each model describes: per source file, the functions, methods and
constants, the models that describe each one, and a fingerprint of its source.
This script fails when:

  1. a listed symbol has a fingerprint other than the recorded one;
  2. a listed file or symbol no longer exists;
  3. an entry names a model that does not exist, or names none;
  4. a .dfy file in the directory is named by no entry;
  5. the manifest has a key twice, or an entry that is not
     `{"models": ["<name>.dfy", ...], "sha256": "..."}`;
  6. a listed file is not a relative path inside the repository.

On 1, read the named models against the new code and change a model when the
behavior it describes changed. Then run this script with --update and commit
the manifest with the code change. The diff of the manifest shows a reviewer
that modelled code changed. --update writes nothing while 2 to 6 fail.

A Python symbol is `f`, `CONST`, `Class.method` or `Class.CONST`. Its
fingerprint is the SHA-256 of its source lines with comments, docstrings,
blank lines and trailing whitespace removed. A change of only those keeps it.
A change of layout (a wrapped line) does not.

A Go symbol is a top-level `f`, `Type.method` (the receiver's type without
`*`), or a constant, variable or type, alone or in a group.
hack/verify/godecls reads Go files with go/parser and gives the SHA-256 of
the declaration's tokens, thus comments, blank lines and indentation keep it.
A line break changes it where Go adds a semicolon or the wrap needs a last
comma: `func f() int { return 1 }` and its form on three lines differ. A
directive (`//go:embed`) is a comment, thus a change of it keeps the
fingerprint. A member of a constant group that uses iota or leaves out a
value has the fingerprint of the full group.

Standard library only, and no Dafny: the Go CI job runs it
(`make verify-dafny-drift`). A manifest that lists a Go file needs `go`.

Usage: hack/verify/dafny_drift.py [--update] [--root DIR] [--manifest FILE]
"""

from __future__ import annotations

import argparse
import ast
import hashlib
import io
import json
import re
import subprocess
import sys
import tokenize
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
MANIFEST = Path("docs/plans/telemetry/verify/modelled-code.json")
GODECLS = "./hack/verify/godecls"

_DEFS = (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)
_MODEL_NAME = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.-]*\.dfy")
# The line ends that ast and tokenize count. str.splitlines counts more (\f, \v, U+2028).
_LINE_END = re.compile(r"\r\n|\n|\r")


def _target_names(target: ast.expr) -> list[str]:
    if isinstance(target, ast.Name):
        return [target.id]
    if isinstance(target, (ast.Tuple, ast.List)):
        return [name for elt in target.elts for name in _target_names(elt)]
    if isinstance(target, ast.Starred):
        return _target_names(target.value)
    return []


def _assigned_names(node: ast.stmt) -> list[str]:
    """The names a statement binds: `A = 1`, `A = B = 1`, `A, B = 1, 2`, `A: int = 1`."""
    if isinstance(node, ast.Assign):
        return [name for t in node.targets for name in _target_names(t)]
    if isinstance(node, ast.AnnAssign):
        return _target_names(node.target)
    return []


def find_symbol(tree: ast.Module, qualname: str) -> ast.stmt | None:
    """The definition `qualname` names: `f`, `CONST`, `Class.method` or `Class.CONST`."""
    body: list[ast.stmt] = tree.body
    found: ast.stmt | None = None
    for part in qualname.split("."):
        found = None
        for node in body:
            if (isinstance(node, _DEFS) and node.name == part) or part in _assigned_names(node):
                found = node  # the last definition wins, as at run time
        if found is None:
            return None
        body = found.body if isinstance(found, ast.ClassDef) else []
    return found


def _digest(lines: list[str]) -> str:
    kept = [line.rstrip() for line in lines]
    return hashlib.sha256("\n".join(line for line in kept if line).encode()).hexdigest()


def fingerprint(source: str, node: ast.stmt) -> str:
    """SHA-256 of the node's lines without comments, docstrings and blank lines."""
    lines = _LINE_END.split(source)
    first = min([node.lineno] + [d.lineno for d in getattr(node, "decorator_list", [])])
    last = node.end_lineno or node.lineno

    def column(line_no: int, utf8_offset: int) -> int:
        # ast counts UTF-8 bytes, tokenize and str count characters.
        return len(lines[line_no - 1].encode()[:utf8_offset].decode())

    # Per line, the character ranges that are not code. None is the line end.
    cuts: dict[int, list[tuple[int, int | None]]] = {}
    # newline=None: a bare \r ends a line for readline too, as it does for ast.
    for tok in tokenize.generate_tokens(io.StringIO(source, newline=None).readline):
        if tok.type == tokenize.COMMENT:
            cuts.setdefault(tok.start[0], []).append((tok.start[1], None))
    for sub in ast.walk(node):
        if not isinstance(sub, _DEFS) or ast.get_docstring(sub, clean=False) is None:
            continue
        # Only the docstring's own columns: code can share its first and last line.
        doc = sub.body[0]
        doc_last = doc.end_lineno or doc.lineno
        for no in range(doc.lineno, doc_last + 1):
            begin = column(no, doc.col_offset) if no == doc.lineno else 0
            stop = column(no, doc.end_col_offset or 0) if no == doc_last else None
            cuts.setdefault(no, []).append((begin, stop))

    kept: list[str] = []
    for no in range(first, last + 1):
        line = lines[no - 1]
        for begin, stop in sorted(cuts.get(no, []), reverse=True):
            line = line[:begin] + ("" if stop is None else line[stop:])
        kept.append(line)
    return _digest(kept)


def go_fingerprints(paths: list[Path]) -> dict[Path, dict[str, str]]:
    """Per Go file, the fingerprint of each top-level declaration (hack/verify/godecls)."""
    if not paths:
        return {}
    try:
        proc = subprocess.run(
            ["go", "run", GODECLS, *(str(p.resolve()) for p in paths)],
            cwd=REPO_ROOT,
            capture_output=True,
            text=True,
            check=False,
        )
    except FileNotFoundError as exc:
        raise RuntimeError("the manifest lists Go files, and `go` is not on PATH") from exc
    if proc.returncode != 0:
        raise RuntimeError(f"go run {GODECLS} failed: {proc.stderr.strip()}")
    found = json.loads(proc.stdout)
    return {p: found[str(p.resolve())] for p in paths}


def python_fingerprint(rel: str, source: str, qualname: str) -> str | None:
    """The fingerprint of `qualname` in the Python file `rel`, None when it is not there."""
    node = find_symbol(ast.parse(source, filename=rel), qualname)
    return None if node is None else fingerprint(source, node)


def load_manifest(path: Path) -> tuple[dict, list[str]]:
    """The manifest and each key that an object of it has twice."""
    twice: list[str] = []

    def pairs(items: list[tuple[str, object]]) -> dict:
        out: dict = {}
        for key, value in items:
            if key in out:
                twice.append(key)
            out[key] = value
        return out

    return json.loads(path.read_text(), object_pairs_hook=pairs), twice


def _entry_problem(entry: object) -> str | None:
    if not isinstance(entry, dict):
        return "is not an object"
    models = entry.get("models")
    if not isinstance(models, list) or not models:
        return "names no model"
    for model in models:
        if not isinstance(model, str) or not _MODEL_NAME.fullmatch(model):
            return f"names {model!r}, which is not a bare .dfy file name"
    if len(set(models)) != len(models):
        return "names a model twice"
    return None


def _inside(root: Path, rel: str) -> bool:
    """`rel` is a relative path without `..` that stays in `root`, also through a link."""
    path = Path(rel)
    if path.is_absolute() or ".." in path.parts:
        return False
    return (root / path).resolve().is_relative_to(root.resolve())


def check(root: Path, manifest_path: Path, update: bool) -> list[str]:
    """Problems found. With `update`, write the current fingerprints when there is none."""
    manifest, twice = load_manifest(manifest_path)
    model_dir = manifest_path.parent
    problems = [f"{manifest_path.name}: the key {key!r} is there twice" for key in twice]
    changed: list[str] = []
    used_models: set[str] = set()

    files = manifest.get("files") if isinstance(manifest, dict) else None
    if not isinstance(files, dict):
        return [*problems, f'{manifest_path.name}: no "files" object']

    listed: dict[str, Path] = {}
    for rel, symbols in files.items():
        path = root / rel
        if not _inside(root, rel):
            problems.append(f"{rel}: listed in {manifest_path.name}, is not a relative path inside the repository")
        elif not path.is_file():
            problems.append(f"{rel}: listed in {manifest_path.name}, does not exist")
        elif path.suffix not in (".py", ".go"):
            problems.append(f"{rel}: only .py and .go files can be listed")
        elif not isinstance(symbols, dict):
            problems.append(f"{rel}: is not an object of symbols")
        else:
            listed[rel] = path
    try:
        go = go_fingerprints([p for p in listed.values() if p.suffix == ".go"])
    except RuntimeError as exc:
        return [*problems, str(exc)]

    for rel, path in listed.items():
        source = path.read_text(encoding="utf-8-sig") if path.suffix == ".py" else ""
        for qualname, entry in files[rel].items():
            if problem := _entry_problem(entry):
                problems.append(f"{rel}: {qualname} {problem}")
                continue
            models = entry["models"]
            used_models.update(models)
            for model in models:
                if not (model_dir / model).is_file():
                    problems.append(f"{rel}: {qualname} names {model}, which does not exist")
            if path.suffix == ".go":
                digest = go[path].get(qualname)
            else:
                digest = python_fingerprint(rel, source, qualname)
            if digest is None:
                problems.append(
                    f"{rel}: {qualname} not found (renamed or removed); modelled by {', '.join(models)}"
                )
                continue
            if update:
                entry["sha256"] = digest
            elif entry.get("sha256") != digest:
                changed.append(f"{rel}: {qualname} changed; modelled by {', '.join(models)}")

    for model in sorted(p.name for p in model_dir.glob("*.dfy")):
        if model not in used_models:
            problems.append(f"{model}: no entry of {manifest_path.name} names it")

    if update and not problems:
        manifest_path.write_text(json.dumps(manifest, indent=2) + "\n")
    return changed + problems


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("--update", action="store_true", help="record the current fingerprints")
    parser.add_argument("--root", type=Path, default=REPO_ROOT, help="repository root")
    parser.add_argument("--manifest", type=Path, help=f"manifest (default: <root>/{MANIFEST})")
    args = parser.parse_args(argv)

    manifest_path = args.manifest or args.root / MANIFEST
    problems = check(args.root, manifest_path, args.update)
    if problems:
        print(f"Modelled code does not match {manifest_path.name}:", file=sys.stderr)
        for p in problems:
            print(f"  - {p}", file=sys.stderr)
        print(
            "\nRead each named Dafny model against the new code. Change the model when the\n"
            "behavior it describes changed (docs/plans/telemetry/verify/README.md). Then run\n"
            "  hack/verify/dafny_drift.py --update\n"
            "and commit the manifest with the code change.",
            file=sys.stderr,
        )
        return 1
    count = sum(len(s) for s in load_manifest(manifest_path)[0]["files"].values())
    verb = "Recorded" if args.update else "Checked"
    print(f"{verb} {count} modelled symbols in {manifest_path.name}.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
