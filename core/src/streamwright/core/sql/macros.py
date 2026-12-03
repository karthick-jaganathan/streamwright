#!/usr/bin/env python
# /*************************************************************************
# * Copyright 2026 Karthick Jaganathan
# *
# * Licensed under the Apache License, Version 2.0 (the "License");
# * you may not use this file except in compliance with the License.
# * You may obtain a copy of the License at
# *
# * https://www.apache.org/licenses/LICENSE-2.0
# *
# * Unless required by applicable law or agreed to in writing, software
# * distributed under the License is distributed on an "AS IS" BASIS,
# * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# * See the License for the specific language governing permissions and
# * limitations under the License.
# **************************************************************************/


"""
Macros: the `.sql` files of `CREATE MACRO` statements a source (source.yaml) or a DuckDBJob lists under `macros:`,
made in the DuckDB its SQL runs in (a source's sandbox, a job's session), so that every step can call them by name:

    -- shared/sql/ads_macros.sql
    CREATE MACRO from_micros(v) AS round(v::BIGINT * 0.000001, 2);

    macros: [../shared/sql/ads_macros.sql]       # in source.yaml or a job, relative to its folder

Only scalar macros, `CREATE [OR REPLACE] MACRO name(parameters) AS expression` (with overloads; FUNCTION is DuckDB's
other word for MACRO), each made as a TEMP macro, in the order the files list them. A body is an expression over its
parameters, built-in scalar functions and the macros made before it (DuckDB binds a body when it makes the macro, so
none calls itself): it reads no table, calls no table function nor what a source's steps may not call
(sql.analysis.DENIED_FUNCTIONS: a step's checks cannot see inside a macro it calls). A parameter's default is a
literal (DuckDB keeps it apart from the body). A name is defined once and is not a DuckDB function's (the macro
would replace it). A file is at most MAX_FILE_BYTES. The statements are checked in a scratch DuckDB without files,
network, extensions or proxy settings before they are made anywhere else.
"""

import dataclasses
import functools
import hashlib
import json
import os
import re
from types import MappingProxyType

import duckdb

from streamwright.core.sql.analysis import clear_proxy, denied_functions, query_references

__all__ = ["MAX_FILE_BYTES", "NO_MACROS", "Macro", "MacroError", "MacroProblem", "Macros", "check_macros",
           "load_macros"]

# a statement: comments and blank space, then the words that make a macro, and its name
_LEAD = re.compile(r"(?:\s+|--[^\n]*(?:\n|$)|/\*.*?\*/)*", re.S)
_CREATE = re.compile(r"CREATE\s+(?:OR\s+REPLACE\s+)?(?:(?:TEMP|TEMPORARY)\s+)?(?:MACRO|FUNCTION)\s+"
                     r"(?P<name>[A-Za-z_][A-Za-z0-9_]*)\s*\(", re.I)
_LINE = re.compile(r"\bLINE (\d+):")
# no files, network or extensions; small: it only makes macros
_SCRATCH = MappingProxyType({"enable_external_access": False, "autoinstall_known_extensions": False,
                             "autoload_known_extensions": False, "python_enable_replacements": False,
                             "memory_limit": "256MB", "threads": 1})
_SHAPE = "write each as CREATE MACRO name(parameters) AS expression"
MAX_FILE_BYTES = 1024 * 1024                    # a macro file is a few statements
_LITERAL_TOKENS = frozenset({"numeric_const", "string_const"})
_LITERAL_WORDS = frozenset({"true", "false", "null"})


@dataclasses.dataclass(frozen=True)
class MacroProblem:
    """What is wrong in a macro file: at `line` (from 1), or in the file as a whole (None)."""

    file: str
    message: str
    line: int | None = None

    def __str__(self):
        return "%s%s: %s" % (self.file, "" if self.line is None else ":%d" % self.line, self.message)


class MacroError(ValueError):
    """Macro files that cannot be used; `problems` (MacroProblem) says what is wrong with them."""

    def __init__(self, problems):
        self.problems = list(problems)
        super().__init__("macros: %s" % "; ".join(str(problem) for problem in self.problems))


@dataclasses.dataclass(frozen=True)
class Macro:
    """One macro (with its overloads): the file and line of its statement, and the SQL that makes it a TEMP macro."""

    name: str
    file: str
    line: int
    sql: str


@dataclasses.dataclass(frozen=True)
class Macros:
    """The macros of a source or job, in the order its files make them, and each file's (path, sha256)."""

    items: tuple = ()
    files: tuple = ()

    def __bool__(self):
        return bool(self.items)

    def install(self, connection):
        """Makes every macro in `connection`, each a TEMP macro."""
        for macro in self.items:
            connection.execute(macro.sql)

    def described(self):
        """A run log's lines: each file, the macros it makes and the start of its sha256."""
        return ["macros %s from %s (sha256 %s)" % (", ".join(macro.name for macro in self.items if macro.file == path),
                                                   path, digest[:12]) for path, digest in self.files]


NO_MACROS = Macros()


def load_macros(paths, base_dir=None):
    """The Macros of a `macros:` list (relative files start at `base_dir`); raises MacroError on any problem."""
    macros, problems = check_macros(paths, base_dir)
    if problems:
        raise MacroError(problems)
    return macros


def check_macros(paths, base_dir=None):
    """
    (Macros, problems) of a `macros:` list: what its files make, and every MacroProblem (a relative file without
    `base_dir`, a file listed twice or unreadable, a statement that is not a scalar macro, a body that reads a table
    or calls what it may not, a name taken or defined twice). A list with problems makes no macro: its Macros are
    empty.
    """
    if not paths:
        return NO_MACROS, []
    files, problems = _read(paths, base_dir)
    macros, found = _checked(tuple(files))
    problems += found
    return (NO_MACROS, problems) if problems else (macros, problems)


def _read(paths, base_dir):
    """([(file, bytes)], problems) of a `macros:` list's files."""
    if not isinstance(paths, (list, tuple)):
        return [], [MacroProblem("macros", "expected a list of .sql files")]
    files, problems = [], []
    for path in paths:
        if not (isinstance(path, str) and path.strip()):
            problems.append(MacroProblem("macros", "expected the path of a .sql file, got %r" % (path,)))
            continue
        if not os.path.isabs(path) and base_dir is None:
            problems.append(MacroProblem(path, "a relative path starts at the manifest's folder, and this manifest "
                                               "was not read from a file: use an absolute path"))
            continue
        file = os.path.normpath(os.path.join(base_dir or "", path))
        if any(file == seen for seen, _ in files):
            problems.append(MacroProblem(file, "listed twice under macros"))
            continue
        try:
            if not os.path.isfile(file):
                raise OSError("not a file" if os.path.exists(file) else "No such file or directory")
            with open(file, "rb") as handle:
                data = handle.read(MAX_FILE_BYTES + 1)
        except OSError as exc:
            problems.append(MacroProblem(file, "cannot read it: %s" % (exc.strerror or exc)))
            continue
        if len(data) > MAX_FILE_BYTES:
            problems.append(MacroProblem(file, "larger than %d bytes: a macro file is a few statements" %
                                         MAX_FILE_BYTES))
            continue
        files.append((file, data))
    return files, problems


@functools.lru_cache(maxsize=32)
def _checked(files):
    """(Macros, problems) of the files' contents ((file, bytes), ...): each run reads them, the checks run once."""
    with duckdb.connect(":memory:", config=dict(_SCRATCH)) as scratch:
        clear_proxy(scratch)
        checks = _Checks(scratch)
        for file, data in files:
            checks.file(file, data)
    digests = tuple((file, hashlib.sha256(data).hexdigest()) for file, data in files)
    return Macros(tuple(checks.items), digests), tuple(checks.problems)


class _Checks:
    """The statements of macro files made one by one in a scratch DuckDB, and what is wrong with them."""

    def __init__(self, scratch):
        self.scratch = scratch
        self.builtins = {row[0].lower() for row in scratch.execute(
            "SELECT DISTINCT function_name FROM duckdb_functions()").fetchall()}
        self.denied = {name.lower() for name in denied_functions(scratch)}
        self.items, self.problems = [], []
        self.defined = {}             # lowercase name -> Macro

    def file(self, file, data):
        try:
            text = data.decode("utf-8")
            statements = duckdb.extract_statements(text)
        except UnicodeDecodeError:
            self.problems.append(MacroProblem(file, "not UTF-8 text"))
            return
        except duckdb.Error as exc:
            line = _LINE.search(str(exc))
            self.problems.append(MacroProblem(file, _message(exc), int(line.group(1)) if line else None))
            return
        if not statements:
            self.problems.append(MacroProblem(file, "makes no macro: %s" % _SHAPE))
        position = 0
        for statement in statements:
            found = text.find(statement.query, position)
            start = position if found < 0 else found
            position = start + len(statement.query)
            lead = _LEAD.match(statement.query).end()
            self.statement(file, text.count("\n", 0, start + lead) + 1,
                           statement.query[lead:].rstrip().rstrip(";").rstrip())

    def statement(self, file, line, text):
        match = _CREATE.match(text)
        if match is None:
            self.problems.append(MacroProblem(file, "only CREATE MACRO statements (%s), not: %s" % (
                _SHAPE, _excerpt(text)), line))
            return
        name = match.group("name")
        key = name.lower()
        if key in self.builtins:
            self.problems.append(MacroProblem(file, "macro %s would replace DuckDB's function %s: rename it" % (
                name, name), line))
            return
        if key in self.defined:
            first = self.defined[key]
            self.problems.append(MacroProblem(file, "macro %s is defined twice (first at %s:%d)" % (
                name, first.file, first.line), line))
            return
        default = _default_problem(text, match.end())
        if default:
            self.problems.append(MacroProblem(file, "macro %s: %s" % (name, default), line))
            return
        macro = Macro(name, file, line, "CREATE TEMP MACRO " + text[match.start("name"):])
        try:
            self.scratch.execute(macro.sql)
        except duckdb.Error as exc:
            message = _message(exc)
            if isinstance(exc, duckdb.CatalogException) and "does not exist" in message:
                message += " (a macro calls built-in functions and the macros made before it)"
            self.problems.append(MacroProblem(file, "macro %s: %s" % (name, message), line))
            return
        self.defined[key] = macro
        problems = [problem for kind, body in self.scratch.execute(
            "SELECT function_type, macro_definition FROM duckdb_functions() WHERE database_name = 'temp' AND "
            "lower(function_name) = $name", {"name": key}).fetchall() for problem in self.body(name, kind, body)]
        self.problems += [MacroProblem(file, problem, line) for problem in problems]
        if not problems:
            self.items.append(macro)

    def body(self, name, kind, body):
        """What is wrong with one body (an overload) of macro `name`."""
        if kind != "macro":
            return ["macro %s is a table macro (AS TABLE): only scalar macros, one expression" % name]
        tree = json.loads(self.scratch.execute("SELECT json_serialize_sql($query)", {
            "query": "SELECT %s" % body}).fetchone()[0])
        if tree.get("error"):
            return ["macro %s: its body cannot be read: %s" % (name, tree.get("error_message"))]
        used = query_references(tree)
        problems = []
        tables = sorted(name.lstrip(".") for name in used["tables"] - used["ctes"])
        if tables:
            problems.append("macro %s reads %s: a macro is one expression over its parameters" % (
                name, ", ".join(tables)))
        if used["table_functions"]:
            problems.append("macro %s calls the table function(s) %s: a macro is one expression over its "
                            "parameters" % (name, ", ".join(sorted(used["table_functions"]))))
        denied = sorted(used["functions"] & self.denied)
        if denied:
            problems.append("macro %s calls %s, which SQL here may not call" % (name, ", ".join(denied)))
        if used["parameters"]:
            problems.append("macro %s reads `$name` parameters: a macro reads its own parameters" % name)
        return problems


def _default_problem(text, start):
    """
    Why a parameter's default (`name := value`, in the list that starts at `start`) cannot be taken: DuckDB keeps it
    apart from the body, which the checks read, so a default is a literal (a number, text, true, false or null).
    """
    tokens = duckdb.tokenize(text)
    words = [(kind.name, text[offset:end].strip()) for (offset, kind), end in zip(
        tokens, [offset for offset, _ in tokens[1:]] + [len(text)], strict=True) if offset >= start - 1]
    depth, default = 0, None
    for kind, word in words:
        if kind == "comment":
            continue
        if kind == "operator" and word in ("(", ")", ","):
            depth += {"(": 1, ")": -1}.get(word, 0)
            if depth == 0 or (depth == 1 and word == ","):
                if default is not None and not _literal(default):
                    return "a parameter's default is a number, text, true, false or null, not %s" % " ".join(
                        word for _, word in default)
                default = None
                if depth == 0:
                    return None
                continue
        if depth == 1 and kind == "operator" and word == ":=":
            default = []
        elif default is not None:
            default.append((kind, word))
    return None


def _literal(tokens):
    if tokens and tokens[0] == ("operator", "-"):
        tokens = tokens[1:]
    return len(tokens) == 1 and (tokens[0][0] in _LITERAL_TOKENS or (tokens[0][0] == "keyword" and
                                                                     tokens[0][1].lower() in _LITERAL_WORDS))


def _message(exc):
    """DuckDB's message without its query excerpt, on one line."""
    text = str(exc).strip().split("\n\n")[0]
    return " ".join(line.strip() for line in text.splitlines() if line.strip()) or type(exc).__name__


def _excerpt(text):
    first = text.strip().splitlines()[0] if text.strip() else ""
    return first if len(first) <= 60 else first[:57] + "..."
