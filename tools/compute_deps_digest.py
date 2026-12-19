#!/usr/bin/env python3
"""Compute a deterministic SHA-256 digest of resolved V dependencies in VMODULES.

Pure Python 3 standard library. Reads `v.mod` direct/resolved modules from the
configured VMODULES search paths and hashes canonical sorted
`[module, version, revision_or_tree_sha256]` records for injection via
`v -d edge_deps_digest=<digest>`.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys

VMOD_NAME_RE = re.compile(r"^\s*name:\s*'([^']+)'", re.M)
VMOD_VER_RE = re.compile(r"^\s*version:\s*'([^']+)'", re.M)
VMOD_DEP_RE = re.compile(r"'https://github\.com/radoxv/([a-z0-9_-]+)(?:\.git)?/?'")
IGNORED_DIRS = frozenset({".git", ".build", ".drift", ".drift-work", ".toolchain", ".vendor", "tests", "tools", "examples"})


def parse_vmod(vmod_path: Path) -> tuple[str, str, list[str]]:
    txt = vmod_path.read_text(encoding="utf-8")
    m_name = VMOD_NAME_RE.search(txt)
    m_ver = VMOD_VER_RE.search(txt)
    if not m_name or not m_ver:
        raise RuntimeError(f"Malformed v.mod (missing name or version): {vmod_path}")
    deps = sorted(set(VMOD_DEP_RE.findall(txt)))
    return m_name.group(1), m_ver.group(1), deps


def resolve_module_dir(mod: str, search_dirs: list[Path]) -> Path | None:
    for root in search_dirs:
        cand = root / mod
        if (cand / "v.mod").is_file():
            return cand
    return None


def module_content_identity(mod_dir: Path) -> str:
    if (mod_dir / ".git").exists():
        proc = subprocess.run(
            ["git", "-C", str(mod_dir), "status", "--porcelain"],
            text=True,
            capture_output=True,
            check=False,
        )
        head = subprocess.run(
            ["git", "-C", str(mod_dir), "rev-parse", "HEAD"],
            text=True,
            capture_output=True,
            check=False,
        )
        if head.returncode == 0 and proc.returncode == 0 and not proc.stdout.strip():
            return f"git:{head.stdout.strip()}"

    h = hashlib.sha256()
    files: list[Path] = []
    for dirpath, dirnames, filenames in os.walk(mod_dir):
        dirnames[:] = sorted(d for d in dirnames if d not in IGNORED_DIRS)
        for fn in sorted(filenames):
            if fn.endswith((".v", ".h", ".c")) or fn == "v.mod":
                files.append(Path(dirpath) / fn)
    for fp in sorted(files):
        rel = fp.relative_to(mod_dir).as_posix()
        h.update(rel.encode("utf-8"))
        h.update(b"\0")
        h.update(fp.read_bytes())
        h.update(b"\0")
    return f"tree:{h.hexdigest()}"


def compute_digest_from_records(records: list[tuple[str, str, str]]) -> str:
    canonical = sorted(records, key=lambda r: r[0])
    payload = json.dumps(canonical, separators=(",", ":"), ensure_ascii=True).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def collect_resolved_records(root_vmod: Path, search_dirs: list[Path]) -> list[tuple[str, str, str]]:
    _, _, root_deps = parse_vmod(root_vmod)
    seen: dict[str, tuple[str, str, str]] = {}
    queue = list(root_deps)
    while queue:
        mod = queue.pop(0)
        if mod in seen:
            continue
        mdir = resolve_module_dir(mod, search_dirs)
        if mdir is None:
            raise RuntimeError(f"Unresolved V dependency {mod!r} in search paths {[str(p) for p in search_dirs]}")
        _, ver, sub_deps = parse_vmod(mdir / "v.mod")
        seen[mod] = (mod, ver, module_content_identity(mdir))
        for sd in sub_deps:
            if sd not in seen:
                queue.append(sd)
    return [seen[k] for k in sorted(seen)]


def main() -> int:
    parser = argparse.ArgumentParser(description="Compute canonical SHA-256 of resolved V dependencies.")
    parser.add_argument("--vmod", default="v.mod", help="Path to root v.mod (default: v.mod).")
    parser.add_argument(
        "--vmodules",
        default=os.environ.get("VMODULES", ""),
        help="Path-separated VMODULES directories (defaults to $VMODULES or ~/.vmodules).",
    )
    parser.add_argument("--json", action="store_true", help="Emit JSON including resolved records.")
    args = parser.parse_args()

    raw_paths = [p for p in args.vmodules.split(os.pathsep) if p] if args.vmodules else []
    if not raw_paths:
        raw_paths = [str(Path.home() / ".vmodules")]
    search_dirs = [Path(p).resolve() for p in raw_paths]
    records = collect_resolved_records(Path(args.vmod).resolve(), search_dirs)
    digest = compute_digest_from_records(records)
    if args.json:
        print(json.dumps({"deps_digest": digest, "dependencies": records}, indent=2))
    else:
        print(digest)
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except RuntimeError as err:
        print(f"error: {err}", file=sys.stderr)
        raise SystemExit(1)
