#!/usr/bin/env python3
"""Deterministic documentation, metadata, link, hygiene, snippet, and CHANGELOG gate.

Canonical across radoxv V libraries (stdlib-only, fail-closed):
1. Version parity: v.mod vs root `<mod>.v` `pub const version`, .v-version vs vlint.toml vs README.md.
2. CI vlint parity: valid SHA-256 format, no contradictory or stale hardcoded vlint version in README.
3. DRIFT summary parity: README contract/case count parity against .drift/contracts/*.toml.
4. Module & release doc coverage: root + nested submodules linked in README.md, plus docs/release.md.
5. Internal Markdown link, anchor, and LF line-ending integrity across README/CHANGELOG/docs/.github.
6. README hygiene guardrails: badge image integrity, core sections, examples link, no stale hardcoded
   tool/dependency pins in prose, no internal planning jargon, and readability bounds.
7. Optional README Quick Start V snippet compile check under `-W -gc none -check` (--check-snippets).
8. Optional PR CHANGELOG guard (--check-changelog --base-ref <ref> [--skip-changelog]).
"""

from __future__ import annotations

import argparse
from collections import defaultdict
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]

MD_IMG_RE = re.compile(r'!\[[^\]]*\]\(([^)\s]+)(?:\s+"[^"]*")?\)')
MD_LINK_RE = re.compile(r'(?<!\!)\[[^\]]*\]\(([^)\s]+)(?:\s+"[^"]*")?\)')
FENCE_RE = re.compile(r'^\s*(`{3,}|~{3,})')
VMOD_NAME_RE = re.compile(r"^\s*name:\s*'([^']+)'", re.M)
VMOD_VER_RE = re.compile(r"^\s*version:\s*'([^']+)'", re.M)
ROOT_VER_RE = re.compile(r"^\s*pub\s+const\s+version\s*=\s*'([^']+)'", re.M)
VLINT_VVER_RE = re.compile(r'^\s*v_version\s*=\s*"([^"]+)"', re.M)
DRIFT_CASE_RE = re.compile(r'^\s*\[cases\.[^\]]+\]', re.M)
SHA256_HEX_RE = re.compile(r'^[0-9a-f]{64}$')

CODE_OR_POLICY_PATTERNS = (
    re.compile(r'\.v$'),
    re.compile(r'^v\.mod$'),
    re.compile(r'^\.v-version$'),
    re.compile(r'^tools/v-commit$'),
    re.compile(r'^Makefile$'),
    re.compile(r'^vlint\.toml$'),
    re.compile(r'^\.drift/contracts/.*\.toml$'),
    re.compile(r'^tools/package\.sh$'),
    re.compile(r'^\.github/workflows/'),
)

REQUIRED_README_H2 = (
    'Installation',
    'Quick Start',
    'Modules',
    'Documentation',
    'Verification & Development',
    'Community & Support',
    'License',
)

FORBIDDEN_README_PATTERNS = (
    ('internal catalog jargon "V6"', re.compile(r'\bV6\b')),
    ('internal priority tag "(P1)"/"(P2)"', re.compile(r'\(P[12]\)')),
    ('maintainer hardening command', re.compile(r'harden-github-repo')),
    ('template placeholder "OWNER/REPO"', re.compile(r'\bOWNER/REPO\b')),
    ('template leftover "new_counter"', re.compile(r'\bnew_counter\b')),
    ('template leftover "oss-publishing.md"', re.compile(r'oss-publishing\.md')),
    ('manual-slice Quick Start workaround ".noslices"', re.compile(r'flags\.set\(\.noslices\)')),
    ('manual-array Quick Start workaround "(&array("', re.compile(r'\(&array\(')),
)

SIBLING_REPOS = (
    'ai', 'app', 'base', 'bench', 'check', 'codec', 'collections', 'compute',
    'embedded', 'energy', 'flow', 'geometry', 'inspect', 'iot', 'kernels',
    'linalg', 'memory', 'observations', 'observe', 'quantum', 'query',
    'robotics', 'science', 'search', 'security', 'simulation', 'state',
    'storage', 'syncdata', 'tasks', 'tensor', 'wire',
)
SIBLING_VER_RE = re.compile(
    r'(?:radoxv/)?(' + '|'.join(SIBLING_REPOS) + r')`?\s*\(?`?(?:@?v?)([0-9]+\.[0-9]+\.[0-9]+)\b'
)
HARDCODED_DRIFT_VER_RE = re.compile(r'\bDRIFT`?\s+v?([0-9]+\.[0-9]+(?:\.[0-9]+)?)\b')
HARDCODED_VLINT_VER_RE = re.compile(r'vlint`?\s+v?([0-9]+\.[0-9]+\.[0-9]+)\b', re.I)

MAX_README_INTRO_LINES = 35
MAX_QUICK_START_LINES = 90


def read_text(path: Path) -> str:
    return path.read_text(encoding='utf-8')


def strip_fenced_blocks(text: str) -> list[tuple[int, str]]:
    out: list[tuple[int, str]] = []
    in_fence = False
    fence_char = ''
    for lineno, line in enumerate(text.splitlines(), 1):
        m = FENCE_RE.match(line)
        if m:
            ch = m[1][0]
            if not in_fence:
                in_fence = True
                fence_char = ch
                continue
            if ch == fence_char:
                in_fence = False
                fence_char = ''
                continue
        if not in_fence:
            out.append((lineno, line))
    return out


def github_heading_slug(heading_text: str) -> str:
    t = re.sub(r'\[([^\]]+)\]\([^)]+\)', r'\1', heading_text)
    t = re.sub(r'[`*_~]', '', t)
    t = t.strip().lower()
    t = re.sub(r'[^\w\s-]', '', t)
    t = re.sub(r'\s+', '-', t)
    return t


def extract_heading_slugs(text: str) -> set[str]:
    slugs: set[str] = set()
    counts: dict[str, int] = defaultdict(int)
    for _, line in strip_fenced_blocks(text):
        m = re.match(r'^#{1,6}\s+(.*)$', line)
        if not m:
            continue
        base = github_heading_slug(m[1])
        idx = counts[base]
        slugs.add(base if idx == 0 else f'{base}-{idx}')
        counts[base] += 1
    return slugs


def parse_vmod(root: Path) -> tuple[str | None, str | None]:
    vmod = root / 'v.mod'
    if not vmod.is_file():
        return None, None
    txt = read_text(vmod)
    nm = VMOD_NAME_RE.search(txt)
    vm = VMOD_VER_RE.search(txt)
    return (nm[1] if nm else None), (vm[1] if vm else None)


def check_versions_and_ci(root: Path, errors: list[str]) -> None:
    mod_name, vmod_ver = parse_vmod(root)
    if not mod_name or not vmod_ver:
        errors.append('v.mod: missing name or version')
        return

    root_v = root / f'{mod_name}.v'
    if root_v.is_file():
        m = ROOT_VER_RE.search(read_text(root_v))
        if m and m[1] != vmod_ver:
            errors.append(f'{root_v.name}: pub const version={m[1]!r} != v.mod version={vmod_ver!r}')

    v_ver_file = root / '.v-version'
    v_ver = read_text(v_ver_file).strip() if v_ver_file.is_file() else None

    vlint_toml = root / 'vlint.toml'
    if v_ver and vlint_toml.is_file():
        m = VLINT_VVER_RE.search(read_text(vlint_toml))
        if not m:
            errors.append('vlint.toml: missing v_version')
        elif m[1] != v_ver:
            errors.append(f'vlint.toml: v_version={m[1]!r} != .v-version={v_ver!r}')

    readme = root / 'README.md'
    readme_txt = read_text(readme) if readme.is_file() else ''
    if v_ver and readme_txt:
        if f'V {v_ver}' not in readme_txt:
            errors.append(f'README.md: missing expected pinned V baseline "V {v_ver}"')
        for vm in re.finditer(r'\bV\s+([0-9]+\.[0-9]+\.[0-9]+)\b', readme_txt):
            if vm[1] != v_ver:
                errors.append(
                    f'README.md: mentions V {vm[1]} but .v-version pins V {v_ver}'
                )

    ci_yml = root / '.github/workflows/ci.yml'
    ci_vlint_ver: str | None = None
    if ci_yml.is_file():
        ci_txt = read_text(ci_yml)
        ver_m = re.search(r'(?:vlint_ver=|vlint_version:\s*)["\']?([0-9]+\.[0-9]+\.[0-9]+)["\']?', ci_txt)
        sha_m = re.search(r'(?:vlint_sha=|vlint_sha256:\s*)["\']?([0-9a-fA-F]+)["\']?', ci_txt)
        if sha_m and not SHA256_HEX_RE.match(sha_m[1].lower()):
            errors.append(
                f'.github/workflows/ci.yml: invalid vlint SHA-256 length/format ({len(sha_m[1])} chars): {sha_m[1]}'
            )
        if ver_m:
            ci_vlint_ver = ver_m[1]

    if readme_txt:
        for lineno, line in strip_fenced_blocks(readme_txt):
            for rm in HARDCODED_VLINT_VER_RE.finditer(line):
                if ci_vlint_ver:
                    if rm[1] != ci_vlint_ver:
                        errors.append(
                            f'README.md:{lineno}: mentions vlint {rm[1]} but ci.yml pins vlint {ci_vlint_ver}'
                        )
                else:
                    errors.append(
                        f'README.md:{lineno}: hardcoded vlint version "{rm[0]}"; reference vlint.toml instead'
                    )
            for dm in HARDCODED_DRIFT_VER_RE.finditer(line):
                errors.append(
                    f'README.md:{lineno}: hardcoded DRIFT version "{dm[0]}"; reference tools/drift/cli-version instead'
                )
            for sm in SIBLING_VER_RE.finditer(line):
                errors.append(
                    f'README.md:{lineno}: hardcoded dependency version "{sm[0]}"; reference .github/workflows/ci.yml instead'
                )


def check_drift_counts(root: Path, errors: list[str]) -> None:
    contracts_dir = root / '.drift/contracts'
    readme = root / 'README.md'
    if not contracts_dir.is_dir() or not readme.is_file():
        return
    contract_files = sorted(contracts_dir.glob('*.toml'))
    n_contracts = len(contract_files)
    n_cases = sum(len(DRIFT_CASE_RE.findall(read_text(p))) for p in contract_files)
    if n_contracts == 0:
        return
    readme_txt = read_text(readme)
    m = re.search(r'(\d+)\s+contracts?\s*/\s*(\d+)\s+cases?', readme_txt)
    if not m:
        errors.append(
            f'README.md: missing DRIFT summary count ({n_contracts} contracts / {n_cases} cases)'
        )
    elif int(m[1]) != n_contracts or int(m[2]) != n_cases:
        errors.append(
            f'README.md: states "{m[0]}" but .drift/contracts/ has {n_contracts} contracts / {n_cases} cases'
        )


def check_module_docs(root: Path, errors: list[str]) -> None:
    docs_mod_dir = root / 'docs/modules'
    readme = root / 'README.md'
    if not docs_mod_dir.is_dir() or not readme.is_file():
        return
    readme_txt = read_text(readme)
    excluded = {
        'bridges', 'ci', 'docs', 'drift_tests', 'examples', 'governance',
        'profiles', 'scripts', 'starter', 'tests', 'tools', 'vendor', 'verifier',
    }
    mod_name, _ = parse_vmod(root)
    if mod_name:
        root_doc = f'docs/modules/{mod_name}.md'
        if (root / root_doc).is_file() and root_doc not in readme_txt:
            errors.append(f'README.md: missing link to {root_doc}')

    submod_slugs: set[str] = set()
    for p in root.rglob('*.v'):
        if p.name.endswith('_test.v'):
            continue
        rel_parts = p.parent.relative_to(root).parts
        if not rel_parts:
            continue
        if any(part.startswith('.') or part in excluded for part in rel_parts):
            continue
        submod_slugs.add('-'.join(rel_parts))

    for slug in sorted(submod_slugs):
        doc_rel = f'docs/modules/{slug}.md'
        if not (root / doc_rel).is_file():
            errors.append(f'missing module specification: {doc_rel}')
        elif doc_rel not in readme_txt:
            errors.append(f'README.md: missing link to {doc_rel}')

    if (root / 'docs/release.md').is_file() and 'docs/release.md' not in readme_txt:
        errors.append('README.md: missing link to docs/release.md')


def check_markdown_links(root: Path, errors: list[str]) -> None:
    md_files: list[Path] = []
    for name in ('README.md', 'CHANGELOG.md'):
        p = root / name
        if p.is_file():
            md_files.append(p)
    for subdir in ('docs', '.github'):
        d = root / subdir
        if d.is_dir():
            md_files.extend(sorted(d.rglob('*.md')))

    slug_cache: dict[Path, set[str]] = {}

    def slugs_for(md_path: Path) -> set[str]:
        if md_path not in slug_cache:
            slug_cache[md_path] = extract_heading_slugs(read_text(md_path))
        return slug_cache[md_path]

    for md in md_files:
        rel_md = md.relative_to(root)
        raw = md.read_bytes()
        if rel_md.as_posix() in ('README.md', 'CHANGELOG.md') and b'\r\n' in raw:
            errors.append(f'{rel_md}: contains CRLF line endings (use LF)')
        text = raw.decode('utf-8')
        for lineno, line in strip_fenced_blocks(text):
            clean = re.sub(r'`[^`]*`', '', line)
            for im in MD_IMG_RE.finditer(clean):
                img_target = im[1].strip()
                if img_target.startswith('https://github.com/'):
                    clean_url = img_target.split('?', 1)[0].split('#', 1)[0].lower()
                    if not clean_url.endswith(('.svg', '.png', '.jpg', '.jpeg', '.webp', '.gif')):
                        errors.append(
                            f'{rel_md}:{lineno}: image URL points to a GitHub web page instead of an image asset: "{img_target}"'
                        )
                elif img_target and not img_target.startswith(('http://', 'https://', 'mailto:', '#')):
                    target_path = img_target.split('#', 1)[0].split('?', 1)[0].strip()
                    if target_path and not (md.parent / target_path).resolve().exists():
                        errors.append(f'{rel_md}:{lineno}: broken image target "{img_target}"')
            # Strip inner image markdown before scanning outer links so [![alt](img)](href) parses cleanly.
            clean_links = MD_IMG_RE.sub('IMG', clean)
            for m in MD_LINK_RE.finditer(clean_links):
                raw_target = m[1].strip()
                if not raw_target or raw_target.startswith(('http://', 'https://', 'mailto:')):
                    continue
                if raw_target.startswith('#'):
                    anchor = raw_target[1:]
                    if anchor and anchor not in slugs_for(md.resolve()):
                        errors.append(f'{rel_md}:{lineno}: broken anchor "{raw_target}"')
                    continue
                parts = raw_target.split('#', 1)
                target_path = parts[0].split('?', 1)[0].strip()
                anchor = parts[1].strip() if len(parts) > 1 else ''
                if not target_path:
                    continue
                resolved = (md.parent / target_path).resolve()
                if not resolved.exists():
                    errors.append(f'{rel_md}:{lineno}: broken link target "{raw_target}"')
                elif anchor and resolved.is_file() and resolved.suffix.lower() == '.md':
                    if anchor not in slugs_for(resolved):
                        errors.append(f'{rel_md}:{lineno}: broken anchor "{raw_target}"')


def check_readme_hygiene(root: Path, errors: list[str]) -> None:
    readme = root / 'README.md'
    if not readme.is_file():
        return
    mod_name, _ = parse_vmod(root)
    v_ver_file = root / '.v-version'
    v_ver = read_text(v_ver_file).strip() if v_ver_file.is_file() else None

    txt = read_text(readme)
    lines = txt.splitlines()

    # Standard badge checks in top 15 lines
    top = '\n'.join(lines[:15])
    if mod_name:
        if f'radoxv/{mod_name}/ci.yml' not in top and f'radoxv/{mod_name}/actions/workflows/ci.yml/badge.svg' not in top:
            errors.append(f'README.md: missing CI badge for radoxv/{mod_name}')
        for cm in re.finditer(r'radoxv/([a-z0-9_-]+)/(?:ci\.yml|actions/workflows/ci\.yml)', top):
            if cm[1] != mod_name:
                errors.append(f'README.md: CI badge references radoxv/{cm[1]}, expected radoxv/{mod_name}')
    if v_ver and f'V-{v_ver}' not in top:
        errors.append(f'README.md: missing V {v_ver} badge in header')
    if 'license-MIT' not in top and 'License: MIT' not in top:
        errors.append('README.md: missing MIT license badge in header')
    if 'github.com/sponsors/rad-ox' not in top:
        errors.append('README.md: missing GitHub Sponsors badge in header')

    # Required H2 headings
    h2s = {m[1].strip() for _, line in strip_fenced_blocks(txt) if (m := re.match(r'^##\s+(.+)$', line))}
    for req in REQUIRED_README_H2:
        if req not in h2s:
            errors.append(f'README.md: missing required section "## {req}"')

    # Intro readability bound
    first_h2 = next((i for i, line in enumerate(lines, 1) if line.startswith('## ')), len(lines))
    if first_h2 - 1 > MAX_README_INTRO_LINES:
        errors.append(
            f'README.md: intro before first H2 is {first_h2 - 1} lines (limit {MAX_README_INTRO_LINES})'
        )

    # Examples link check when runnable examples exist
    examples_dir = root / 'examples'
    if examples_dir.is_dir() and any(examples_dir.rglob('*.v')):
        if not re.search(r'\]\(examples/', txt):
            errors.append('README.md: missing Markdown link to examples/')

    # Forbidden internal jargon / leftovers / Quick Start workarounds
    for lineno, line in enumerate(lines, 1):
        for label, pat in FORBIDDEN_README_PATTERNS:
            if pat.search(line):
                errors.append(f'README.md:{lineno}: contains {label}')

    # Quick Start length bound
    fence = '`' * 3
    qm = re.search(r'##\s+Quick Start\b.*?' + fence + r'v\n(.*?)' + fence, txt, re.S)
    if qm:
        qs_lines = len(qm[1].splitlines())
        if qs_lines > MAX_QUICK_START_LINES:
            errors.append(
                f'README.md: Quick Start V snippet is {qs_lines} lines (limit {MAX_QUICK_START_LINES}; move full tour to examples/)'
            )


def check_readme_snippets(root: Path, errors: list[str]) -> None:
    readme = root / 'README.md'
    if not readme.is_file():
        return
    txt = read_text(readme)
    fence = '`' * 3
    m = re.search(r'##\s+Quick Start\b.*?' + fence + r'v\n(.*?)' + fence, txt, re.S)
    if not m:
        errors.append('README.md: missing mandatory `## Quick Start` fenced V snippet')
        return
    v_bin = os.environ.get('V') or shutil.which('v')
    if not v_bin:
        errors.append('cannot run --check-snippets: v compiler not found in PATH')
        return
    mod_name, _ = parse_vmod(root)
    if not mod_name:
        errors.append('cannot run --check-snippets: missing module name in v.mod')
        return
    shim_dir = root / '.build/vmodules'
    shim_dir.mkdir(parents=True, exist_ok=True)
    link = shim_dir / mod_name
    if not link.is_symlink() or link.resolve() != root:
        if link.is_symlink():
            link.unlink()
        link.symlink_to(root)
    vmodules = os.pathsep.join([str(shim_dir), *(p for p in [
        os.environ.get('VMODULES', ''), str(root.parent), str(Path.home() / '.vmodules')
    ] if p)])
    env = dict(os.environ, V_C_ERROR_BUG_REPORT_DISABLED='1', VMODULES=vmodules)
    with tempfile.TemporaryDirectory(prefix='readme_snippet_', dir=root / '.build') as tmp:
        snippet_file = Path(tmp) / 'quick_start.v'
        snippet_file.write_text(m[1], encoding='utf-8')
        proc = subprocess.run(
            [v_bin, '-W', '-gc', 'none', '-check', str(snippet_file)],
            cwd=root,
            env=env,
            capture_output=True,
            text=True,
        )
        if proc.returncode != 0:
            detail = (proc.stderr or proc.stdout).strip()
            errors.append(f'README.md Quick Start V snippet failed `-W -gc none -check`:\n{detail}')


def check_changelog_guard(root: Path, base_ref: str, skip: bool, errors: list[str]) -> None:
    if skip:
        return
    proc = subprocess.run(
        ['git', 'diff', '--name-only', f'{base_ref}...HEAD'],
        cwd=root,
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0:
        errors.append(f'git diff against {base_ref!r} failed: {proc.stderr.strip()}')
        return
    changed = [line.strip() for line in proc.stdout.splitlines() if line.strip()]
    needs_changelog = any(
        any(pat.search(path) for pat in CODE_OR_POLICY_PATTERNS)
        for path in changed
    )
    if not needs_changelog:
        return
    if 'CHANGELOG.md' not in changed:
        errors.append(
            'CHANGELOG.md: PR modifies code/build/contracts without updating CHANGELOG.md '
            '(add a bullet under `## [Unreleased]` or apply the `skip-changelog` PR label)'
        )
        return
    cl = root / 'CHANGELOG.md'
    if not cl.is_file():
        errors.append('CHANGELOG.md: file missing')
        return
    cl_txt = read_text(cl)
    _, vmod_ver = parse_vmod(root)
    unreleased_m = re.search(r'^##\s+\[Unreleased\]\s*\n(.*?)(?:^##\s+|\Z)', cl_txt, re.M | re.S)
    has_unreleased_bullet = bool(unreleased_m and re.search(r'^\s*[-*]\s+\S', unreleased_m[1], re.M))
    has_release_bullet = False
    if vmod_ver:
        rel_pat = r'^##\s+' + re.escape(vmod_ver) + r'\b[^\n]*\n(.*?)(?:^##\s+|\Z)'
        rel_m = re.search(rel_pat, cl_txt, re.M | re.S)
        has_release_bullet = bool(rel_m and re.search(r'^\s*[-*]\s+\S', rel_m[1], re.M))
    if not has_unreleased_bullet and not has_release_bullet:
        errors.append(
            f'CHANGELOG.md: must contain at least one bullet under `## [Unreleased]` or `## {vmod_ver or "<version>"}`'
        )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', type=Path, default=ROOT)
    parser.add_argument('--check-snippets', action='store_true', help='Compile-check README Quick Start V snippet')
    parser.add_argument('--check-changelog', action='store_true', help='Enforce CHANGELOG.md update on code PRs')
    parser.add_argument('--base-ref', default='origin/main', help='Base git ref for --check-changelog')
    parser.add_argument('--skip-changelog', action='store_true', help='Bypass CHANGELOG check (e.g. skip-changelog label)')
    args = parser.parse_args()

    root = args.root.resolve()
    errors: list[str] = []
    check_versions_and_ci(root, errors)
    check_drift_counts(root, errors)
    check_module_docs(root, errors)
    check_markdown_links(root, errors)
    check_readme_hygiene(root, errors)
    if args.check_snippets:
        check_readme_snippets(root, errors)
    if args.check_changelog:
        check_changelog_guard(root, args.base_ref, args.skip_changelog, errors)

    if errors:
        for err in errors:
            print(f'[check_docs] FAIL: {err}')
        return 1
    print('[check_docs] OK')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
