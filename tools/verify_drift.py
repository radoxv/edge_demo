#!/usr/bin/env python3
"""Check owner-pinned executable SHA-256, then check reported CLI version."""
import hashlib
import re
import shutil
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

def verified_cli():
    lock = ROOT / 'tools/drift/cli.sha256'
    expected = lock.read_text().strip().lower() if lock.is_file() else ''
    if not re.fullmatch(r'[0-9a-f]{64}', expected):
        raise SystemExit('Owner must create tools/drift/cli.sha256 from independently authenticated release binary (one hex digest).')
    path = shutil.which('drift')
    if not path:
        raise SystemExit('DRIFT CLI not installed')
    binary = Path(path).resolve()
    with binary.open('rb') as handle:
        actual = hashlib.file_digest(handle, 'sha256').hexdigest()
    if actual != expected:
        raise SystemExit('DRIFT binary digest mismatch')
    version = subprocess.check_output([str(binary), 'version'], text=True, timeout=15)
    wanted = (ROOT / 'tools/drift/cli-version').read_text().strip()
    if not re.search(r'(?<![0-9.])' + re.escape(wanted) + r'(?![0-9.])', version):
        raise SystemExit('DRIFT CLI version mismatch: ' + version)
    return str(binary)

if __name__ == '__main__':
    print(verified_cli())
