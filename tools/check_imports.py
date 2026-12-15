#!/usr/bin/env python3
"""Local V import DAG and strict allow-list audit for radoxv/edge_demo."""
import argparse
import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
EXCLUDED = {
    'vendor', 'drift_tests', 'dist', 'build', 'profiles', 'governance',
    'verifier', 'bridges', 'tools', 'tests', '__pycache__',
}
IMPORT = re.compile(r'^\s*import\s+([A-Za-z_]\w*(?:\.[A-Za-z_]\w*)*)(?:\s|$|\{)', re.M)
MODULE = re.compile(r'^\s*module\s+([A-Za-z_]\w*)', re.M)
VMOD_NAME = re.compile(r"^\s*name:\s*'([^']+)'", re.M)

# Strictly acyclic layered DAG:
# Layer 0: edge_demo
# Layer 1: edge_demo.outbox, edge_demo.peers
# Layer 2: edge_demo.relay -> edge_demo.outbox
# Layer 3: edge_demo.pipeline -> edge_demo, edge_demo.outbox, edge_demo.relay
ALLOWED_RUNTIME_IMPORTS = {
    'edge_demo': {
        'base.errors',
    },
    'edge_demo.outbox': {
        'base.context',
        'base.errors',
        'kernels.bytes',
        'storage',
        'storage.pages',
    },
    'edge_demo.relay': {
        'base.context',
        'base.errors',
        'check.fault',
        'edge_demo.outbox',
        'observe',
        'security.identity',
        'security.primitives',
        'storage',
        'storage.pages',
        'sync',
        'sync.stdatomic',
        'tasks.resilience',
        'time',
        'wire',
        'wire.mqtt',
    },
    'edge_demo.peers': {
        'base.context',
        'base.errors',
        'kernels.bytes',
        'storage',
        'storage.pages',
        'syncdata',
        'syncdata.clock',
        'syncdata.merkle',
    },
    'edge_demo.pipeline': {
        'base.clock',
        'base.context',
        'base.errors',
        'bench.analysis',
        'check.fault',
        'edge_demo',
        'edge_demo.outbox',
        'edge_demo.relay',
        'energy',
        'flow.window',
        'kernels.bytes',
        'kernels.units',
        'math',
        'observations',
        'observations.provenance',
        'observations.quality',
        'observe',
        'observe.logs',
        'observe.traces',
        'os',
        'otlphttp',
        'storage',
        'storage.pages',
        'strconv',
        'strings',
        'time',
        'wire.mqtt',
    },
}


def root_module_name(root: Path) -> str:
    vmod = root / 'v.mod'
    if vmod.is_file():
        m = VMOD_NAME.search(vmod.read_text(encoding='utf-8'))
        if m:
            return m[1]
    return root.name


def module_key_for_path(root: Path, root_mod: str, path: Path, mod_decl: str) -> str:
    rel_parts = path.parent.relative_to(root).parts
    if not rel_parts:
        return root_mod
    if rel_parts[0] == root_mod:
        return '.'.join(rel_parts)
    return '.'.join((root_mod, *rel_parts))


def scan(root: Path):
    root_mod = root_module_name(root)
    paths = [
        p for p in root.rglob('*.v')
        if not any(x.startswith('.') or x in EXCLUDED for x in p.relative_to(root).parts)
    ]
    modules = {}
    file_mod = {}
    for p in paths:
        m = MODULE.search(p.read_text(encoding='utf-8'))
        if m and m[1] != 'main' and not p.name.endswith('_test.v'):
            key = module_key_for_path(root, root_mod, p, m[1])
            modules.setdefault(key, set()).add(m[1])
            file_mod[p] = key

    edges, entrypoints, external, violations = set(), set(), set(), []
    for p in paths:
        if p.name.endswith('_test.v'):
            continue
        src = file_mod.get(p, '')
        rel = str(p.relative_to(root))
        for dst in IMPORT.findall(p.read_text(encoding='utf-8')):
            if dst == 'drift_v' or dst.startswith('drift_v.'):
                violations.append(f'{rel} imports DRIFT in production')
            if src in modules:
                allowed = ALLOWED_RUNTIME_IMPORTS.get(src)
                if allowed is None:
                    violations.append(f'{rel}: undeclared production module {src}')
                elif dst not in allowed:
                    violations.append(f'{rel}: disallowed runtime import {dst} from {src}')
                if dst in modules:
                    edges.add((src, dst))
                else:
                    external.add((rel, dst))
            elif dst in modules:
                entrypoints.add((rel, dst))
            else:
                external.add((rel, dst))

    adj = {n: [] for n in modules}
    for a, b in edges:
        adj[a].append(b)
    visiting, done = set(), set()

    def visit(n):
        if n in visiting:
            violations.append(f'local import cycle through {n}')
            return
        if n in done:
            return
        visiting.add(n)
        for x in adj[n]:
            visit(x)
        visiting.remove(n)
        done.add(n)

    for n in sorted(adj):
        visit(n)

    return {
        'scope': 'direct local source imports with strict layer and vlib allow-list enforcement',
        'modules': sorted(modules),
        'runtime_import_candidates': sorted(edges),
        'entrypoint_import_candidates': sorted(entrypoints),
        'allowed_vlib_imports': sorted(external),
        'violations': sorted(violations),
    }


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--root', type=Path, default=ROOT)
    a = p.parse_args()
    report = scan(a.root.resolve())
    print(json.dumps(report, indent=2))
    raise SystemExit(1 if report['violations'] else 0)


if __name__ == '__main__':
    main()
