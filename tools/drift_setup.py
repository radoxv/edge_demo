#!/usr/bin/env python3
"""Explicit owner-controlled DRIFT bootstrap; never auto-approve."""
import argparse
import shutil
import subprocess
from verify_drift import verified_cli
from pathlib import Path
ROOT = Path(__file__).resolve().parents[1]
UP = ROOT / '.vendor/drift'
REV = (ROOT / 'tools/drift/revision').read_text().strip()
def run(*args, cwd=ROOT):
    subprocess.run(args, cwd=cwd, check=True)
def verify():
    got = subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=UP, text=True).strip()
    if got != REV:
        raise SystemExit('DRIFT checkout revision mismatch')
    if subprocess.check_output(['git','status','--porcelain'],cwd=UP,text=True).strip():
        raise SystemExit('DRIFT checkout is modified')
p = argparse.ArgumentParser(description=__doc__)
p.add_argument('action', choices=['fetch','init','governance'])
p.add_argument('owner', nargs='?')
a = p.parse_args()
if a.action == 'fetch':
    if UP.exists():
        verify()
    else:
        UP.parent.mkdir(exist_ok=True)
        run('git','clone','--no-checkout','https://github.com/rad-ox/drift.git',str(UP))
        run('git','checkout','--detach',REV,cwd=UP)
        verify()
elif a.action == 'init':
    if not a.owner or a.owner.startswith('-'):
        p.error('supply the real owner name')
    verify()
    if (ROOT/'.drift').exists() or (ROOT/'tools/drift/tests').exists():
        raise SystemExit('Existing area/tests; no overwrite. Use upstream guide.')
    cli = verified_cli()
    run(cli,'init',a.owner,'.')
    profile = ROOT/'.drift/profiles/library-api@1.toml'
    profile.parent.mkdir(parents=True,exist_ok=True)
    if not profile.exists():
        run(cli,'new',str(profile.relative_to(ROOT)),'--from','library-api@1')
    dest=ROOT/'.drift/contracts/counter.toml'
    dest.parent.mkdir(parents=True,exist_ok=True)
    if dest.exists():
        raise SystemExit('Contract exists; no overwrite')
    shutil.copyfile(ROOT/'tools/drift/counter.toml',dest)
    (ROOT/'tools/drift/tests').mkdir()
    shutil.copyfile(ROOT/'tools/drift/counter_drift_test.v.in',ROOT/'tools/drift/tests/counter_drift_test.v')
    print('Draft created. Owner must review, validate and approve; no approvals generated.')
else:
    verify()
    target=ROOT/'governance'
    if target.exists():
        raise SystemExit('governance already exists; no overwrite')
    target.mkdir()
    for sub in ['workflows/drift-protected-gate.yml','workflows/drift-blackbox-acceptance.yml','governance/ruleset-anti-false-green.json','governance/CODEOWNERS.drift']:
        shutil.copyfile(UP/'templates'/sub,target/Path(sub).name)
    shutil.copyfile(UP/'LICENSE',target/'LICENSE.upstream')
    print('Inactive templates copied. Follow docs/governance.md before activation.')
