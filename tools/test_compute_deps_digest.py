#!/usr/bin/env python3
"""Unit tests for tools/compute_deps_digest.py."""

from __future__ import annotations

from pathlib import Path
import sys
import tempfile
import unittest

TOOLS_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(TOOLS_DIR))
import compute_deps_digest as cdd  # noqa: E402


def _write_mod(root: Path, name: str, version: str, deps: list[str], body: str = "") -> None:
    d = root / name
    d.mkdir(parents=True, exist_ok=True)
    dep_lines = ",\n".join(f"\t\t'https://github.com/radoxv/{dep}'" for dep in deps)
    (d / "v.mod").write_text(
        f"Module {{\n\tname: '{name}'\n\tversion: '{version}'\n\tdependencies: [\n{dep_lines}\n\t]\n}}\n",
        encoding="utf-8",
    )
    (d / f"{name}.v").write_text(f"module {name}\npub const ver = '{version}'\n{body}\n", encoding="utf-8")


class TestComputeDepsDigest(unittest.TestCase):
    def test_order_independent_and_reproducible(self) -> None:
        r1 = [
            ("storage", "0.2.1", "git:1111"),
            ("bench", "0.4.1", "git:2222"),
            ("inspect", "0.3.1", "git:3333"),
            ("observations", "0.3.1", "git:4444"),
        ]
        r2 = list(reversed(r1))
        self.assertEqual(cdd.compute_digest_from_records(r1), cdd.compute_digest_from_records(r2))
        self.assertEqual(len(cdd.compute_digest_from_records(r1)), 64)

    def test_four_dep_delta_produces_distinct_digest(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            vm_a = tdp / "vmod_a"
            vm_b = tdp / "vmod_b"
            for vm, vers in (
                (vm_a, {"storage": "0.2.1", "bench": "0.4.1", "inspect": "0.3.1", "observations": "0.3.1"}),
                (vm_b, {"storage": "0.2.2", "bench": "0.4.2", "inspect": "0.4.0", "observations": "0.3.2"}),
            ):
                _write_mod(vm, "base", "0.3.1", [])
                for k, v in vers.items():
                    _write_mod(vm, k, v, ["base"])
            root_vmod = tdp / "v.mod"
            root_vmod.write_text(
                "Module {\n\tname: 'edge_demo'\n\tversion: '0.1.2'\n\tdependencies: [\n"
                "\t\t'https://github.com/radoxv/storage',\n"
                "\t\t'https://github.com/radoxv/bench',\n"
                "\t\t'https://github.com/radoxv/inspect',\n"
                "\t\t'https://github.com/radoxv/observations',\n"
                "\t]\n}\n",
                encoding="utf-8",
            )
            dig_a = cdd.compute_digest_from_records(cdd.collect_resolved_records(root_vmod, [vm_a]))
            dig_a2 = cdd.compute_digest_from_records(cdd.collect_resolved_records(root_vmod, [vm_a]))
            dig_b = cdd.compute_digest_from_records(cdd.collect_resolved_records(root_vmod, [vm_b]))
            self.assertEqual(dig_a, dig_a2)
            self.assertNotEqual(dig_a, dig_b)

    def test_missing_dependency_fails_closed(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            root_vmod = tdp / "v.mod"
            root_vmod.write_text(
                "Module {\n\tname: 'edge_demo'\n\tversion: '0.1.2'\n\tdependencies: [\n"
                "\t\t'https://github.com/radoxv/nonexistent_mod',\n"
                "\t]\n}\n",
                encoding="utf-8",
            )
            with self.assertRaises(RuntimeError):
                cdd.collect_resolved_records(root_vmod, [tdp])


if __name__ == "__main__":
    unittest.main()
