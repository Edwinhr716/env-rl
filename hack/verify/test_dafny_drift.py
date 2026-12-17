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

"""Tests of hack/verify/dafny_drift.py. Standard library only, so the Go CI
job runs it without the Python test environment:

    python3 hack/verify/test_dafny_drift.py
"""

from __future__ import annotations

import ast
import contextlib
import io
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))

import dafny_drift

SOURCE = '''\
LIMIT = 3


def plain(x):
    """Docstring."""
    return x + LIMIT


class Driver:
    SIZE: int = 4

    @staticmethod
    def step(a):
        # a comment
        if a:
            return 1

        return 2

    async def wait(self):
        return self.SIZE
'''


GO_SOURCE = """\
package env

import "fmt"

const (
\t// attempts is the budget.
\tattempts = 11
\twindow   = 4 * time.Minute
\tlong     = "a" +
\t\t"b"
)

const single = 3

var errEnded = errors.New("env: ended // not a comment")

type output struct {
\tstdout bytes.Buffer
}

// follow reads the output.
func (p *Process) follow(ctx context.Context) error {
\t// a comment
\tfor {
\t\tif err := p.step(); err != nil { /* inline */
\t\t\treturn fmt.Errorf("%w // text", err)
\t\t}

\t}
}

func (c outputCursor) flush() error { return nil }

func addOffset(off int64, n int) int64 {
\treturn off + int64(n)
}

func generic[T any](v T) T {
\treturn v
}

func (s *Set[T]) Add(v T) {
\ts.items = append(s.items, v)
}

func (*Process) unnamed() int { return 1 }

func wrapped(
\tctx context.Context,
\tname string,
) (int, error) { // why
\treturn len(name), nil
}

const usage = `first
}
) last`

var joined = "a" +
\t"b"

type (
\tfirst struct {
\t\ta int

\t\tb int
\t}

\tsecond int
)

const low, high = 1, 2

var (
\tleft, right = 3, 4
)

const (
\tzero = iota
\tone
\ttwo
)
"""


def go_decls(source: str) -> dict[str, str]:
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "code.go"
        path.write_text(source)
        return dafny_drift.go_fingerprints([path])[path]


def digest(source: str, qualname: str) -> str:
    node = dafny_drift.find_symbol(ast.parse(source), qualname)
    assert node is not None, qualname
    return dafny_drift.fingerprint(source, node)


class Fingerprint(unittest.TestCase):
    def test_finds_each_kind_of_symbol(self):
        tree = ast.parse(SOURCE)
        for name in ("LIMIT", "plain", "Driver", "Driver.SIZE", "Driver.step", "Driver.wait"):
            self.assertIsNotNone(dafny_drift.find_symbol(tree, name), name)
        for name in ("missing", "Driver.missing", "plain.x", "step"):
            self.assertIsNone(dafny_drift.find_symbol(tree, name), name)

    def test_comments_docstring_and_blank_lines_keep_it(self):
        edited = (
            SOURCE.replace('"""Docstring."""', '"""Other text.\n\n    More.\n    """')
            .replace("# a comment", "# another comment")
            .replace("            return 1\n\n", "            return 1  # why\n\n\n")
            .replace("LIMIT = 3", "LIMIT = 3  # the limit")
        )
        self.assertNotEqual(edited, SOURCE)
        for name in ("LIMIT", "plain", "Driver.step", "Driver"):
            self.assertEqual(digest(edited, name), digest(SOURCE, name), name)

    def test_a_move_in_the_file_keeps_it(self):
        moved = "import os\n\n\n" + SOURCE
        self.assertEqual(digest(moved, "Driver.step"), digest(SOURCE, "Driver.step"))

    def test_code_changes_change_it(self):
        for old, new, name in (
            ("return x + LIMIT", "return x - LIMIT", "plain"),
            ("LIMIT = 3", "LIMIT = 4", "LIMIT"),
            ("SIZE: int = 4", "SIZE: int = 5", "Driver.SIZE"),
            ("@staticmethod", "@classmethod", "Driver.step"),
            ("return 2", "return 3", "Driver.step"),
            ("def plain(x):", "def plain(x, y=0):", "plain"),
        ):
            edited = SOURCE.replace(old, new)
            self.assertNotEqual(digest(edited, name), digest(SOURCE, name), new)

    def test_a_change_touches_only_its_symbol(self):
        edited = SOURCE.replace("return 2", "return 3")
        self.assertEqual(digest(edited, "plain"), digest(SOURCE, "plain"))
        self.assertEqual(digest(edited, "Driver.wait"), digest(SOURCE, "Driver.wait"))

    def test_a_hash_in_a_string_is_not_a_comment(self):
        a = 'def f():\n    return "# one"\n'
        b = 'def f():\n    return "# two"\n'
        self.assertNotEqual(digest(a, "f"), digest(b, "f"))


    def test_code_on_a_docstring_line_is_code(self):
        for a, b in (
            ('def f(x=1): """Doc."""\n', 'def f(x=2): """Doc."""\n'),
            ('def f():\n    """Doc."""; return 1\n', 'def f():\n    """Doc."""; return 2\n'),
            ('def f():\n    """Doc.\n    """; return 1\n', 'def f():\n    """Doc.\n    """; return 2\n'),
        ):
            self.assertNotEqual(digest(a, "f"), digest(b, "f"), a)
            self.assertEqual(digest(a, "f"), digest(a.replace("Doc.", "Other, é."), "f"), a)

    def test_a_docstring_after_a_wide_character_is_cut_at_its_columns(self):
        a = 'def f(x="é"): """Doc."""; return 1\n'
        self.assertEqual(digest(a, "f"), digest(a.replace("Doc.", "Other."), "f"))
        self.assertNotEqual(digest(a, "f"), digest(a.replace("return 1", "return 2"), "f"))

    def test_a_docstring_and_a_comment_on_one_line_are_both_cut(self):
        a = 'def f(): """Doc."""; return 1  # c1\n'
        self.assertEqual(digest(a, "f"), dafny_drift._digest(["def f(): ; return 1"]))
        self.assertEqual(digest(a, "f"), digest(a.replace("# c1", "# another, longer"), "f"))
        self.assertEqual(digest(a, "f"), digest(a.replace("Doc.", "Other text."), "f"))
        self.assertNotEqual(digest(a, "f"), digest(a.replace("return 1", "return 2"), "f"))

    def test_a_class_ignores_the_docstrings_of_its_methods(self):
        a = 'class C:\n    """One."""\n\n    def m(self):\n        """Two."""\n        return 1\n'
        b = a.replace("One.", "Uno.").replace("Two.", "Dos.")
        self.assertEqual(digest(a, "C"), digest(b, "C"))
        self.assertNotEqual(digest(a, "C"), digest(a.replace("return 1", "return 2"), "C"))
        # A string that is not the first statement is code.
        c = 'def f():\n    x = 1\n    """text"""\n    return x\n'
        self.assertNotEqual(digest(c, "f"), digest(c.replace("text", "other"), "f"))

    def test_each_name_of_an_assignment_is_a_symbol(self):
        source = "A = B = 1\nC, (D, *E) = 2, (3, 4)\n[F, G] = 5, 6\nH: int = 7\nx.y = 8\n"
        tree = ast.parse(source)
        for name in "ABCDEFGH":
            self.assertIsNotNone(dafny_drift.find_symbol(tree, name), name)
        for name in ("x", "y", "x.y"):
            self.assertIsNone(dafny_drift.find_symbol(tree, name), name)
        self.assertNotEqual(digest(source, "B"), digest(source.replace("B = 1", "B = 9"), "B"))
        self.assertNotEqual(digest(source, "E"), digest(source.replace("(3, 4)", "(3, 5)"), "E"))
        self.assertEqual(digest(source, "A"), digest(source.replace("(3, 4)", "(3, 5)"), "A"))

    def test_the_last_definition_wins(self):
        source = "def f():\n    return 1\n\n\ndef f():\n    return 2\n"
        self.assertEqual(digest(source, "f"), digest(source.replace("return 1", "return 0"), "f"))
        self.assertNotEqual(digest(source, "f"), digest(source.replace("return 2", "return 3"), "f"))

    def test_a_separator_that_python_does_not_count_keeps_the_line(self):
        # str.splitlines splits on these. ast and tokenize do not.
        for sep in ("\f", "\v", "\x1c", "\x1d", "\x1e", "\x85", "\u2028", "\u2029"):
            for a in (
                f'def f():\n    x = "a{sep}b"\n    return 1  # why\n',
                f'X = "a{sep}b"  # one\n\n\ndef f():\n    return 1  # why\n',
            ):
                self.assertNotEqual(digest(a, "f"), digest(a.replace("return 1", "return 2"), "f"), repr(a))
                self.assertEqual(digest(a, "f"), digest(a.replace("# why", "# because"), "f"), repr(a))

    def test_each_line_end_that_python_counts_ends_a_line(self):
        unix = 'X = 1  # one\n\n\ndef f(x="é"): """Doc."""\n\n\ndef g():\n    """Doc.\n    """\n    return 1  # why\n'
        for end in ("\r\n", "\r"):
            a = unix.replace("\n", end)
            for name in ("X", "f", "g"):
                self.assertEqual(digest(a, name), digest(unix, name), (end, name))
            self.assertEqual(digest(a, "g"), digest(a.replace("# why", "# because"), "g"), repr(end))
            self.assertNotEqual(digest(a, "g"), digest(a.replace("return 1", "return 2"), "g"), repr(end))


class GoFingerprint(unittest.TestCase):
    NAMES = (
        "attempts",
        "window",
        "long",
        "single",
        "errEnded",
        "output",
        "Process.follow",
        "outputCursor.flush",
        "addOffset",
        "generic",
        "Set.Add",
        "Process.unnamed",
        "wrapped",
        "usage",
        "joined",
        "first",
        "second",
        "low",
        "high",
        "left",
        "right",
        "zero",
        "one",
        "two",
    )

    @classmethod
    def setUpClass(cls):
        cls.base = go_decls(GO_SOURCE)

    def test_finds_each_kind_of_declaration(self):
        self.assertEqual(sorted(self.base), sorted(self.NAMES))

    def test_comments_and_layout_keep_it(self):
        edited = (
            GO_SOURCE.replace("// a comment", "// another comment\n\t// and a line")
            .replace("/* inline */", "/* other */")
            .replace("\t\t}\n\n\t}", "\t\t}\n\t}")
            .replace("// follow reads the output.", "// follow follows.")
            .replace("\tattempts = 11", "\tattempts = 11 // eleven")
            .replace("{ // why", "{ // because")
            .replace("\t\ta int\n\n", "\t\ta int\n\t\t// b is next.\n")
            .replace("return off + int64(n)", "return off +\n\t\tint64(n)")
            .replace('"a" +\n\t"b"', '"a" + "b"')
        )
        self.assertNotEqual(edited, GO_SOURCE)
        self.assertEqual(go_decls(edited), self.base)

    def test_a_line_break_that_adds_a_token_changes_it(self):
        # A limit the README states: the scanner adds `;`, a wrapped list needs a last `,`.
        for folded, on_lines, name in (
            ("func f() int { return 1 }", "func f() int {\n\treturn 1\n}", "f"),
            ("type S struct { a int }", "type S struct {\n\ta int\n}", "S"),
            ("var v = g(1, 2)", "var v = g(\n\t1,\n\t2,\n)", "v"),
        ):
            a, b = go_decls(f"package p\n\n{folded}\n"), go_decls(f"package p\n\n{on_lines}\n")
            self.assertNotEqual(a[name], b[name], folded)
        a, b = go_decls("package p\n\nvar v = g(1, 2)\n"), go_decls("package p\n\nvar v = g(1,\n\t2)\n")
        self.assertEqual(a, b)

    def test_a_directive_is_a_comment(self):
        # A limit the README states.
        source = 'package p\n\nimport _ "embed"\n\n//go:embed a.txt\nvar text string\n'
        self.assertEqual(go_decls(source), go_decls(source.replace("a.txt", "b.txt")))

    def test_a_code_change_changes_only_its_declaration(self):
        for old, new, names in (
            ("attempts = 11", "attempts = 12", ["attempts"]),
            ('"a" +\n\t\t"b"', '"a" +\n\t\t"c"', ["long"]),
            ("single = 3", "single = 4", ["single"]),
            ("// not a comment", "// still not a comment", ["errEnded"]),
            ("%w // text", "%w // other", ["Process.follow"]),
            ("p.step()", "p.next()", ["Process.follow"]),
            ("return nil }", "return io.EOF }", ["outputCursor.flush"]),
            ("off + int64(n)", "off - int64(n)", ["addOffset"]),
            ("stdout bytes.Buffer", "stdout, stderr bytes.Buffer", ["output"]),
            # The line parser of the first version ended these too early.
            ("return len(name), nil", "return len(name) + 1, nil", ["wrapped"]),
            ("name string,", "name, other string,", ["wrapped"]),
            (") last`", ") end`", ["usage"]),
            ("first\n}", "first\n}}", ["usage"]),
            ('var joined = "a" +\n\t"b"', 'var joined = "a" +\n\t"c"', ["joined"]),
            ("\t\tb int\n\t}", "\t\tb int64\n\t}", ["first"]),
            ("second int", "second int64", ["second"]),
            ("s.items = append(s.items, v)", "s.items = append(s.items, v, v)", ["Set.Add"]),
            ("unnamed() int { return 1 }", "unnamed() int { return 2 }", ["Process.unnamed"]),
            # Each name of a specification has the specification's fingerprint.
            ("const low, high = 1, 2", "const low, high = 1, 3", ["high", "low"]),
            ("left, right = 3, 4", "left, right = 3, 5", ["left", "right"]),
            # A member of an iota group has the fingerprint of the group.
            ("\tzero = iota\n\tone", "\tzero = iota\n\tadded\n\tone", ["added", "one", "two", "zero"]),
            ("\tone\n\ttwo", "\ttwo\n\tone", ["one", "two", "zero"]),
        ):
            self.assertIn(old, GO_SOURCE)
            got = go_decls(GO_SOURCE.replace(old, new))
            moved = sorted(n for n in got if got[n] != self.base.get(n))
            self.assertEqual(moved, names, new)

    def test_a_constant_that_leaves_out_its_value_has_the_fingerprint_of_the_group(self):
        # No iota: b repeats the expression of a.
        source = "package p\n\nconst (\n\ta = 1\n\tb\n)\n"
        base, got = go_decls(source), go_decls(source.replace("a = 1", "a = 2"))
        self.assertNotEqual(got["a"], base["a"])
        self.assertNotEqual(got["b"], base["b"])

    def test_a_constant_group_with_iota_in_each_member_is_one_unit(self):
        # Each member has a value, thus only iota makes the position count.
        source = "package p\n\nconst (\n\ta = iota\n\tb = 1 << iota\n)\n"
        base = go_decls(source)
        got = go_decls(source.replace("\tb = 1", "\tc = iota\n\tb = 1"))
        self.assertNotEqual(got["a"], base["a"])
        self.assertNotEqual(got["b"], base["b"])

    def test_a_constant_group_with_each_value_written_has_one_fingerprint_per_member(self):
        source = "package p\n\nconst (\n\ta = 1\n\tb = 2\n)\n"
        base, got = go_decls(source), go_decls(source.replace("a = 1", "a = 3"))
        self.assertNotEqual(got["a"], base["a"])
        self.assertEqual(got["b"], base["b"])

    def test_the_receiver_type_is_named_without_parentheses_and_type_arguments(self):
        source = (
            "package p\n\n"
            "func (t (*T)) paren() {}\n\n"
            "func (t (T)) value() {}\n\n"
            "func (m *Map[K, V]) Get(k K) V { return m.items[k] }\n\n"
            "func (m Map[K, V]) Len() int { return len(m.items) }\n"
        )
        self.assertEqual(sorted(go_decls(source)), ["Map.Get", "Map.Len", "T.paren", "T.value"])

    def test_a_written_semicolon_is_the_one_a_line_end_adds(self):
        lines = "package p\n\nfunc f() {\n\ta()\n\tb()\n}\n"
        written = "package p\n\nfunc f() {\n\ta(); b();\n}\n"
        self.assertEqual(go_decls(lines), go_decls(written))

    def test_each_declaration_of_init_and_of_the_blank_name_counts(self):
        source = "package p\n\nfunc init() { a() }\n\nvar _ = 1\n\nfunc init() { b() }\n\nvar _ = 2\n"
        base = go_decls(source)
        self.assertEqual(sorted(base), ["_", "init"])
        for old, new, name in (
            ("a()", "c()", "init"),
            ("b()", "c()", "init"),
            ("_ = 1", "_ = 3", "_"),
            ("_ = 2", "_ = 3", "_"),
        ):
            got = go_decls(source.replace(old, new))
            self.assertEqual([n for n in sorted(got) if got[n] != base[n]], [name], new)

    def test_a_group_member_differs_from_the_same_text_under_another_keyword(self):
        a = go_decls("package p\n\nconst (\n\tx = 1\n\ty = 2\n)\n")
        b = go_decls("package p\n\nvar (\n\tx = 1\n\ty = 2\n)\n")
        self.assertNotEqual(a["x"], b["x"])

    def test_the_working_directory_does_not_matter(self):
        here = os.getcwd()
        with tempfile.TemporaryDirectory() as tmp:
            os.chdir(tmp)
            try:
                self.assertEqual(go_decls(GO_SOURCE), self.base)
            finally:
                os.chdir(here)

    def test_a_file_that_does_not_parse_is_an_error(self):
        with self.assertRaisesRegex(RuntimeError, "expected"):
            go_decls("package p\n\nfunc f( {\n")


class Check(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.models = self.root / "docs" / "plans" / "telemetry" / "verify"
        self.models.mkdir(parents=True)
        (self.models / "a.dfy").write_text("module A {}\n")
        (self.models / "b.dfy").write_text("module B {}\n")
        self.code = self.root / "pkg" / "code.py"
        self.code.parent.mkdir()
        self.code.write_text(SOURCE)
        self.manifest = self.root / dafny_drift.MANIFEST
        self.write_manifest(
            {
                "Driver.step": {"models": ["a.dfy", "b.dfy"]},
                "LIMIT": {"models": ["a.dfy"]},
            }
        )
        self.assertEqual(self.run_main("--update"), (0, "Recorded 2 modelled symbols in modelled-code.json.\n", ""))

    def write_manifest(self, symbols: dict) -> None:
        self.manifest.write_text(json.dumps({"files": {"pkg/code.py": symbols}}))

    def symbols(self) -> dict:
        return json.loads(self.manifest.read_text())["files"]["pkg/code.py"]

    def run_main(self, *args: str) -> tuple[int, str, str]:
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            rc = dafny_drift.main(["--root", str(self.root), *args])
        return rc, out.getvalue(), err.getvalue()

    def test_unchanged_code_passes(self):
        self.assertEqual(self.run_main(), (0, "Checked 2 modelled symbols in modelled-code.json.\n", ""))

    def test_changed_symbol_fails_and_names_its_models(self):
        self.code.write_text(SOURCE.replace("return 2", "return 3"))
        rc, _, err = self.run_main()
        self.assertEqual(rc, 1)
        self.assertIn("pkg/code.py: Driver.step changed; modelled by a.dfy, b.dfy", err)
        self.assertNotIn("LIMIT", err)
        self.assertIn("hack/verify/dafny_drift.py --update", err)

    def test_update_records_the_change(self):
        before = self.symbols()
        self.code.write_text(SOURCE.replace("return 2", "return 3"))
        self.assertEqual(self.run_main("--update")[0], 0)
        after = self.symbols()
        self.assertNotEqual(after["Driver.step"]["sha256"], before["Driver.step"]["sha256"])
        self.assertEqual(after["LIMIT"], before["LIMIT"])
        self.assertEqual(self.run_main()[0], 0)

    def test_a_byte_order_mark_does_not_change_a_python_file(self):
        self.code.write_bytes(b"\xef\xbb\xbf" + SOURCE.encode())
        self.assertEqual(self.run_main(), (0, "Checked 2 modelled symbols in modelled-code.json.\n", ""))

    def test_unchanged_code_passes_after_a_comment_edit(self):
        self.code.write_text(SOURCE.replace("# a comment", "# reworded"))
        self.assertEqual(self.run_main()[0], 0)

    def test_removed_symbol_fails_also_with_update(self):
        self.code.write_text(SOURCE.replace("def step(a):", "def step2(a):"))
        for args in ((), ("--update",)):
            rc, _, err = self.run_main(*args)
            self.assertEqual(rc, 1, args)
            self.assertIn("Driver.step not found (renamed or removed); modelled by a.dfy, b.dfy", err)

    def test_go_file(self):
        (self.root / "pkg" / "code.go").write_text(GO_SOURCE)
        manifest = json.loads(self.manifest.read_text())
        manifest["files"]["pkg/code.go"] = {
            "Process.follow": {"models": ["a.dfy"]},
            "attempts": {"models": ["b.dfy"]},
        }
        self.manifest.write_text(json.dumps(manifest))
        self.assertEqual(self.run_main()[0], 1)
        self.assertEqual(self.run_main("--update")[0], 0)
        self.assertEqual(
            json.loads(self.manifest.read_text())["files"]["pkg/code.go"]["attempts"]["sha256"],
            go_decls(GO_SOURCE)["attempts"],
        )
        self.assertEqual(self.run_main(), (0, "Checked 4 modelled symbols in modelled-code.json.\n", ""))
        (self.root / "pkg" / "code.go").write_text(GO_SOURCE.replace("p.step()", "p.next()"))
        rc, _, err = self.run_main()
        self.assertEqual(rc, 1)
        self.assertIn("pkg/code.go: Process.follow changed; modelled by a.dfy", err)
        self.assertNotIn("attempts", err)
        (self.root / "pkg" / "code.go").write_text(GO_SOURCE.replace("follow(", "follow2("))
        rc, _, err = self.run_main()
        self.assertEqual(rc, 1)
        self.assertIn("pkg/code.go: Process.follow not found (renamed or removed); modelled by a.dfy", err)
        (self.root / "pkg" / "code.go").write_text("package env\n\nfunc broken( {\n")
        rc, _, err = self.run_main()
        self.assertEqual(rc, 1)
        self.assertIn("go run ./hack/verify/godecls failed", err)

    def test_go_is_needed_only_when_a_go_file_is_listed(self):
        with mock.patch.object(dafny_drift.subprocess, "run", side_effect=FileNotFoundError("go")) as run:
            self.assertEqual(dafny_drift.go_fingerprints([]), {})
            self.assertEqual(self.run_main(), (0, "Checked 2 modelled symbols in modelled-code.json.\n", ""))
            run.assert_not_called()
            (self.root / "pkg" / "code.go").write_text(GO_SOURCE)
            manifest = json.loads(self.manifest.read_text())
            manifest["files"]["pkg/code.go"] = {"attempts": {"models": ["b.dfy"]}}
            text = json.dumps(manifest)
            self.manifest.write_text(text)
            for args in ((), ("--update",)):
                rc, out, err = self.run_main(*args)
                self.assertEqual((rc, out), (1, ""), args)
                self.assertIn("  - the manifest lists Go files, and `go` is not on PATH\n", err)
            self.assertEqual(run.call_count, 2)
            self.assertEqual(self.manifest.read_text(), text)

    def test_a_manifest_of_another_shape_fails(self):
        for text, problem in (
            ("[]", 'modelled-code.json: no "files" object'),
            ('"files"', 'modelled-code.json: no "files" object'),
            ("{}", 'modelled-code.json: no "files" object'),
            ('{"files": []}', 'modelled-code.json: no "files" object'),
            ('{"files": "pkg/code.py"}', 'modelled-code.json: no "files" object'),
            ('{"files": {"pkg/code.py": []}}', "pkg/code.py: is not an object of symbols"),
            ('{"files": {"pkg/code.py": "LIMIT"}}', "pkg/code.py: is not an object of symbols"),
        ):
            self.manifest.write_text(text)
            for args in ((), ("--update",)):
                rc, out, err = self.run_main(*args)
                self.assertEqual((rc, out), (1, ""), text)
                self.assertIn(f"  - {problem}\n", err)
            self.assertEqual(self.manifest.read_text(), text)

    def test_other_file_types_fail(self):
        (self.root / "pkg" / "code.rs").write_text("fn main() {}\n")
        manifest = json.loads(self.manifest.read_text())
        manifest["files"]["pkg/code.rs"] = {"main": {"models": ["a.dfy"]}}
        self.manifest.write_text(json.dumps(manifest))
        rc, _, err = self.run_main()
        self.assertEqual(rc, 1)
        self.assertIn("pkg/code.rs: only .py and .go files can be listed", err)

    def test_missing_file_fails(self):
        self.code.unlink()
        rc, _, err = self.run_main()
        self.assertEqual(rc, 1)
        self.assertIn("pkg/code.py: listed in modelled-code.json, does not exist", err)

    def test_a_listed_file_must_be_inside_the_root(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        outside = Path(tmp.name) / "outside.py"
        outside.write_text(SOURCE)
        (self.root / "pkg" / "link.py").symlink_to(outside)
        for rel in (
            os.path.relpath(outside, self.root),
            str(outside),
            "pkg/link.py",
            "pkg/../pkg/code.py",
            str(self.code),
        ):
            manifest = json.loads(self.manifest.read_text())
            manifest["files"][rel] = {"LIMIT": {"models": ["a.dfy"]}}
            text = json.dumps(manifest)
            self.manifest.write_text(text)
            for args in ((), ("--update",)):
                rc, _, err = self.run_main(*args)
                self.assertEqual(rc, 1, rel)
                self.assertIn(f"{rel}: listed in modelled-code.json, is not a relative path inside the repository", err)
            self.assertEqual(self.manifest.read_text(), text)

    def test_a_link_to_a_file_inside_the_root_passes(self):
        (self.root / "pkg" / "link.py").symlink_to(self.code)
        manifest = json.loads(self.manifest.read_text())
        manifest["files"]["pkg/link.py"] = {"LIMIT": {"models": ["a.dfy"]}}
        self.manifest.write_text(json.dumps(manifest))
        self.assertEqual(self.run_main("--update")[0], 0)
        self.assertEqual(self.run_main()[0], 0)

    def test_entry_without_fingerprint_fails(self):
        symbols = self.symbols()
        del symbols["LIMIT"]["sha256"]
        self.write_manifest(symbols)
        rc, _, err = self.run_main()
        self.assertEqual(rc, 1)
        self.assertIn("pkg/code.py: LIMIT changed", err)

    def test_unknown_or_missing_model_fails(self):
        symbols = self.symbols()
        symbols["LIMIT"]["models"] = ["gone.dfy"]
        symbols["plain"] = {"models": []}
        self.write_manifest(symbols)
        rc, _, err = self.run_main()
        self.assertEqual(rc, 1)
        self.assertIn("pkg/code.py: LIMIT names gone.dfy, which does not exist", err)
        self.assertIn("pkg/code.py: plain names no model", err)

    def test_update_writes_nothing_when_a_problem_remains(self):
        self.code.write_text(SOURCE.replace("return 2", "return 3").replace("LIMIT = 3", "LIMIT = 4"))
        symbols = self.symbols()
        symbols["missing"] = {"models": ["a.dfy"]}
        self.write_manifest(symbols)
        before = self.manifest.read_text()
        rc, out, err = self.run_main("--update")
        self.assertEqual((rc, out), (1, ""))
        self.assertIn("pkg/code.py: missing not found", err)
        self.assertEqual(self.manifest.read_text(), before)

    def test_models_must_be_a_list_of_bare_dfy_names(self):
        (self.models / "sub").mkdir()
        (self.models / "sub" / "c.dfy").write_text("module C {}\n")
        (self.models / "notes.txt").write_text("text\n")
        for name in ("axdfy", ".dfy", ".a.dfy", "a.dfy\n"):
            (self.models / name).write_text("module D {}\n")
        for models, text in (
            ("a.dfy", "names no model"),
            (None, "names no model"),
            (["sub/c.dfy"], "names 'sub/c.dfy', which is not a bare .dfy file name"),
            (["../verify/a.dfy"], "names '../verify/a.dfy', which is not a bare .dfy file name"),
            (["notes.txt"], "names 'notes.txt', which is not a bare .dfy file name"),
            (["axdfy"], "names 'axdfy', which is not a bare .dfy file name"),
            ([".dfy"], "names '.dfy', which is not a bare .dfy file name"),
            ([".a.dfy"], "names '.a.dfy', which is not a bare .dfy file name"),
            # `$` also matches before a last line end.
            (["a.dfy\n"], "names 'a.dfy\\n', which is not a bare .dfy file name"),
            ([3], "names 3, which is not a bare .dfy file name"),
            (["a.dfy", "a.dfy"], "names a model twice"),
        ):
            symbols = self.symbols()
            symbols["LIMIT"]["models"] = models
            self.write_manifest(symbols)
            for args in ((), ("--update",)):
                rc, _, err = self.run_main(*args)
                self.assertEqual(rc, 1, models)
                self.assertIn(f"pkg/code.py: LIMIT {text}", err)
        symbols = self.symbols()
        symbols["LIMIT"] = "a.dfy"
        self.write_manifest(symbols)
        before = self.manifest.read_text()
        for args in ((), ("--update",)):
            rc, out, err = self.run_main(*args)
            self.assertEqual((rc, out), (1, ""), args)
            self.assertIn("pkg/code.py: LIMIT is not an object", err)
        self.assertEqual(self.manifest.read_text(), before)

    def test_a_key_that_is_there_twice_fails(self):
        entry = json.dumps(self.symbols()["LIMIT"])
        text = '{"files": {"pkg/code.py": {"LIMIT": {"models": ["b.dfy"], "sha256": "0"}, "LIMIT": ' + entry + "}}}"
        self.manifest.write_text(text)
        (self.models / "b.dfy").unlink()
        for args in ((), ("--update",)):
            rc, _, err = self.run_main(*args)
            self.assertEqual(rc, 1)
            self.assertIn("modelled-code.json: the key 'LIMIT' is there twice", err)
        self.assertEqual(self.manifest.read_text(), text)

    def test_model_with_no_entry_fails(self):
        (self.models / "c.dfy").write_text("module C {}\n")
        rc, _, err = self.run_main()
        self.assertEqual(rc, 1)
        self.assertIn("c.dfy: no entry of modelled-code.json names it", err)


class Repository(unittest.TestCase):
    def test_manifest_lists_each_model_file(self):
        manifest = json.loads((dafny_drift.REPO_ROOT / dafny_drift.MANIFEST).read_text())
        named = {m for symbols in manifest["files"].values() for e in symbols.values() for m in e["models"]}
        on_disk = {p.name for p in (dafny_drift.REPO_ROOT / dafny_drift.MANIFEST).parent.glob("*.dfy")}
        self.assertEqual(named, on_disk)


if __name__ == "__main__":
    unittest.main()
