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

"""Scan repository or archive files for internal references and static secrets."""

import argparse
import os
import pathlib
import re
import subprocess
import sys

PATTERNS = (
    (
        "internal_shortlink_url",
        re.compile(
            r"https?://(go|b|cl|cr|cs|yaqs|moma|buganizer|sponge|fusion2)/",
            re.I,
        ),
    ),
    (
        "internal_issue_or_cl",
        re.compile(r"(?:^|[^a-zA-Z0-9_./:-])(b|cl)/[0-9]{6,}\b"),
    ),
    (
        "internal_go_link",
        re.compile(r"(?:^|[^a-zA-Z0-9_./:\"\'-])go/[a-z][a-z0-9_-]{2,}"),
    ),
    (
        "corp_domain",
        re.compile(r"\.(corp\.google|googleplex)\.com\b", re.I),
    ),
    (
        "google3_path",
        re.compile(
            r"(//depot/google3/|/google/src/(cloud|files)/|(?:^|[^a-zA-Z0-9_.-])google3/)"
        ),
    ),
    (
        "private_key",
        re.compile(
            r"-----BEGIN (RSA |EC |DSA |OPENSSH )?PRIVATE KEY-----"
        ),
    ),
    (
        "static_gsa_key",
        re.compile(r'"type"\s*:\s*"service_account"'),
    ),
)

SELF_REL_PATH = ".github/scripts/check_public_hygiene.py"


def iter_files(root: str | None) -> list[tuple[pathlib.Path, str]]:
    """Return (filesystem_path, display_path) pairs to scan."""
    if root is None:
        tracked = subprocess.check_output(["git", "ls-files"], text=True).splitlines()
        results: list[tuple[pathlib.Path, str]] = []
        for rel in tracked:
            norm = pathlib.PurePosixPath(rel).as_posix()
            if norm == SELF_REL_PATH:
                continue
            path = pathlib.Path(rel)
            if path.is_file():
                results.append((path, norm))
        return results

    root_path = pathlib.Path(root)
    results = []
    for dirpath, dirnames, filenames in os.walk(root_path):
        dirnames[:] = sorted(d for d in dirnames if d != ".git")
        for fname in sorted(filenames):
            if fname == "check_public_hygiene.py":
                continue
            full_path = pathlib.Path(dirpath) / fname
            rel_path = full_path.relative_to(root_path).as_posix()
            results.append((full_path, rel_path))
    return results


def scan_files(files: list[tuple[pathlib.Path, str]]) -> list[str]:
    """Scan UTF-8 text files and return formatted violation lines."""
    violations: list[str] = []
    for fs_path, display_path in files:
        try:
            text = fs_path.read_text(encoding="utf-8", errors="strict")
        except (UnicodeDecodeError, OSError):
            continue
        for lineno, line in enumerate(text.splitlines(), 1):
            for rule_name, pattern in PATTERNS:
                if pattern.search(line):
                    violations.append(
                        f"{display_path}:{lineno}: [{rule_name}] violation detected"
                    )
    return violations


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Scan files for internal links, private paths, and static credentials."
    )
    parser.add_argument(
        "--root",
        default=None,
        help="Optional directory root to walk instead of scanning git ls-files.",
    )
    args = parser.parse_args()

    files = iter_files(args.root)
    violations = scan_files(files)
    if violations:
        for v in violations:
            print(v, file=sys.stderr)
        print(
            f"Public hygiene check failed: {len(violations)} violation(s) across {len(files)} files.",
            file=sys.stderr,
        )
        return 1

    print(f"Public hygiene check passed ({len(files)} files scanned).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
