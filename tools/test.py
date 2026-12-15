#!/usr/bin/env python3
"""Discover native test files; DRIFT bridge tests run separately via tools/drift/run-drift.sh."""
import argparse
import os
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
EXCLUDED = {'vendor', 'drift_tests', 'bridges', 'dist', 'build', 'profiles', 'governance', 'verifier', 'scripts', 'tools', '__pycache__'}


def eligible(path, module):
    return not any(
        p.startswith('.') or (p in EXCLUDED and not (i == 0 and p == 'scripts' == module))
        for i, p in enumerate(path.relative_to(ROOT).parts)
    )


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--list', action='store_true')
    p.add_argument('--format', action='store_true')
    p.add_argument('--vet', action='store_true')
    args = p.parse_args()
    module_match = re.search(r"^\s*name:\s*'([^']+)'", (ROOT / 'v.mod').read_text(encoding='utf-8'), re.M)
    module = module_match[1] if module_match else None
    tests = sorted(p for p in ROOT.rglob('*_test.v') if eligible(p, module))
    if not tests:
        raise SystemExit('No native tests discovered')
    if args.list:
        print('\n'.join(str(p.relative_to(ROOT)) for p in tests))
        return
    v = os.environ.get('V') or 'v'
    vmodules_root = ROOT.parent if ROOT.name == module else None
    if vmodules_root is None and module:
        shim = ROOT / '.build' / 'vmodules'
        shim.mkdir(parents=True, exist_ok=True)
        link = shim / module
        if not link.exists():
            link.symlink_to(ROOT)
        vmodules_root = shim
    existing_vm = os.environ.get('VMODULES', '')
    parts = []
    if vmodules_root:
        parts.append(str(vmodules_root))
    if existing_vm:
        parts.append(existing_vm)
    default_vm = Path.home() / '.vmodules'
    if default_vm.is_dir() and str(default_vm) not in parts:
        parts.append(str(default_vm))
    vmodules_val = os.pathsep.join(parts)
    env = dict(os.environ, V_C_ERROR_BUG_REPORT_DISABLED='1', VMODULES=vmodules_val)
    if args.format or args.vet:
        sources = sorted(p.relative_to(ROOT) for p in ROOT.rglob('*.v') if eligible(p, module))
        for path in sources:
            if args.format:
                subprocess.run([v, 'fmt', '-verify', str(path)], cwd=ROOT, env=env, check=True)
            result = subprocess.run([v, 'vet', str(path)], cwd=ROOT, env=env, capture_output=True)
            if result.returncode or result.stdout or result.stderr:
                sys.stdout.buffer.write(result.stdout)
                sys.stderr.buffer.write(result.stderr)
                raise SystemExit(f'v vet failed for {path} (status {result.returncode})')
    # Use v test per file to avoid vendor/DRIFT discovery and run every native test.
    for path in tests:
        subprocess.run([v, 'test', str(path.relative_to(ROOT))], cwd=ROOT, env=env, check=True)
    examples = sorted({p.parent for p in (ROOT / 'examples').rglob('main.v') if eligible(p, module)})
    if not examples:
        raise SystemExit('No examples discovered')
    for directory in examples:
        subprocess.run([v, 'run', str(directory.relative_to(ROOT))], cwd=ROOT, env=env, check=True)


if __name__ == '__main__':
    main()
