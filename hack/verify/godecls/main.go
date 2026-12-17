// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Command godecls prints a fingerprint of each top-level declaration of the
// Go files it is given, for hack/verify/dafny_drift.py.
//
// The output is one JSON object: file path -> declaration name -> SHA-256.
// A function is `f`, a method is `Type.method` (the receiver's type without
// `*` and type arguments), and a constant, variable or type has its own name.
//
// The fingerprint is the SHA-256 of the declaration's tokens, one per line.
// Comments, blank lines and indentation are not tokens, so a change of only
// those keeps it. A line break is not a token either, but the scanner adds a
// semicolon at a line end that can end a statement, and a wrapped list needs
// a last comma. Thus `func f() int { return 1 }` and its
// form on three lines differ, and `a +` with the operand on the next line
// does not. A directive (`//go:embed a.txt`, `//go:build linux`) is a
// comment: a change of it keeps the fingerprint.
// A name in a `const (`, `var (` or `type (` group has the tokens of its own
// specification, after the keyword. A specification with more than one name
// (`a, b = 1, 2`) gives each name the same fingerprint. In a constant group
// that uses iota or leaves out a value, the value of a member depends on the
// members before it, thus each name has the tokens of the full group.
//
// Standard library only.
package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/scanner"
	"go/token"
	"os"
	"strings"
)

func main() {
	out := map[string]map[string]string{}
	for _, path := range os.Args[1:] {
		src, err := os.ReadFile(path)
		if err == nil {
			out[path], err = fingerprints(path, src)
		}
		if err != nil {
			fmt.Fprintf(os.Stderr, "godecls: %v\n", err)
			os.Exit(1)
		}
	}
	if err := json.NewEncoder(os.Stdout).Encode(out); err != nil {
		fmt.Fprintf(os.Stderr, "godecls: %v\n", err)
		os.Exit(1)
	}
}

// fingerprints returns the fingerprint of each top-level declaration of src.
func fingerprints(path string, src []byte) (map[string]string, error) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, path, src, parser.SkipObjectResolution)
	if err != nil {
		return nil, err
	}
	// Tokens per name. Go permits more than one `init` and `_`; they add up.
	tokens := map[string][]string{}
	add := func(name string, prefix string, from, to token.Pos) {
		if prefix != "" {
			tokens[name] = append(tokens[name], prefix)
		}
		tokens[name] = append(tokens[name], scan(src[fset.Position(from).Offset:fset.Position(to).Offset])...)
	}
	for _, decl := range file.Decls {
		switch d := decl.(type) {
		case *ast.FuncDecl:
			name := d.Name.Name
			if d.Recv != nil && len(d.Recv.List) == 1 {
				name = receiver(d.Recv.List[0].Type) + "." + name
			}
			add(name, "", d.Pos(), d.End())
		case *ast.GenDecl:
			if d.Tok == token.IMPORT {
				continue
			}
			whole := !d.Lparen.IsValid() || (d.Tok == token.CONST && positional(d))
			for _, spec := range d.Specs {
				var names []*ast.Ident
				switch s := spec.(type) {
				case *ast.ValueSpec:
					names = s.Names
				case *ast.TypeSpec:
					names = []*ast.Ident{s.Name}
				}
				for _, n := range names {
					if whole {
						add(n.Name, "", d.Pos(), d.End())
					} else {
						add(n.Name, d.Tok.String(), spec.Pos(), spec.End())
					}
				}
			}
		}
	}
	out := make(map[string]string, len(tokens))
	for name, toks := range tokens {
		sum := sha256.Sum256([]byte(strings.Join(toks, "\n")))
		out[name] = hex.EncodeToString(sum[:])
	}
	return out, nil
}

// positional reports whether the value of a member of the constant group d
// can depend on its position: a member uses iota or repeats the expression
// of the member before it.
func positional(d *ast.GenDecl) bool {
	found := false
	for _, spec := range d.Specs {
		s, ok := spec.(*ast.ValueSpec)
		if !ok {
			continue
		}
		if len(s.Values) == 0 {
			return true
		}
		for _, v := range s.Values {
			ast.Inspect(v, func(n ast.Node) bool {
				if id, ok := n.(*ast.Ident); ok && id.Name == "iota" {
					found = true
				}
				return !found
			})
		}
	}
	return found
}

// receiver returns the name of the receiver's type without `*`, parentheses
// and type arguments.
func receiver(expr ast.Expr) string {
	for {
		switch e := expr.(type) {
		case *ast.StarExpr:
			expr = e.X
		case *ast.ParenExpr:
			expr = e.X
		case *ast.IndexExpr:
			expr = e.X
		case *ast.IndexListExpr:
			expr = e.X
		case *ast.Ident:
			return e.Name
		default:
			return "?"
		}
	}
}

// scan returns the tokens of src without comments. A semicolon that the
// scanner adds at a line end is the same token as a written one.
func scan(src []byte) []string {
	fset := token.NewFileSet()
	var s scanner.Scanner
	s.Init(fset.AddFile("", fset.Base(), len(src)), src, nil, 0)
	var out []string
	for {
		_, tok, lit := s.Scan()
		switch {
		case tok == token.EOF:
			return out
		case tok == token.SEMICOLON:
			out = append(out, ";")
		case lit != "":
			out = append(out, lit)
		default:
			out = append(out, tok.String())
		}
	}
}
