#!/usr/bin/env python3
"""Multi-process crash/restart verification matrix for radoxv/edge_demo.

Exercises all 6 forced-stop cuts + full-receiver max_receipts redelivery (Adv-C3)
across all 4 GC combinations (default/none x sender/receiver) over real loopback
MQTT 5.0 TCP using system mosquitto when available or an embedded Python MQTT 5.0
loopback broker otherwise.
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import selectors
import shutil
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time

ROOT = Path(__file__).resolve().parents[1]


def require(cond: bool, msg: str) -> None:
    """Enforce trial invariants even when Python runs with -O."""
    if not cond:
        raise RuntimeError(msg)


def decode_vbi(buf: bytes, start: int) -> tuple[int, int] | None:
    val = 0
    for i in range(4):
        idx = start + i
        if idx >= len(buf):
            return None
        b = buf[idx]
        val |= (b & 0x7F) << (7 * i)
        if (b & 0x80) == 0:
            return val, i + 1
    raise ValueError("vbi exceeds 4 bytes")


def encode_vbi(val: int) -> bytes:
    out = bytearray()
    while True:
        b = val & 0x7F
        val >>= 7
        if val > 0:
            b |= 0x80
        out.append(b)
        if val == 0:
            break
    return bytes(out)


def topic_matches(flt: str, topic: str) -> bool:
    if topic.startswith("$") and (flt.startswith("#") or flt.startswith("+")):
        return False
    fp = flt.split("/")
    tp = topic.split("/")
    for i, f in enumerate(fp):
        if f == "#":
            return True
        if i >= len(tp):
            return False
        if f != "+" and f != tp[i]:
            return False
    if len(tp) == len(fp):
        return True
    return len(fp) == len(tp) + 1 and fp[-1] == "#"


class PythonMqtt5Broker:
    """Minimal OASIS MQTT 5.0 loopback TCP broker for self-contained multi-process tests."""

    def __init__(self) -> None:
        self._srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._srv.bind(("127.0.0.1", 0))
        self._srv.listen(16)
        self._srv.setblocking(False)
        self.port: int = self._srv.getsockname()[1]
        self._stop = threading.Event()
        self._sub_cond = threading.Condition()
        self._sub_seq = 0
        self._filter_seq: dict[str, int] = {}
        self._clients: dict[socket.socket, dict] = {}
        self._sel = selectors.DefaultSelector()
        self._sel.register(self._srv, selectors.EVENT_READ)
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def filter_seq(self, topic_filter: str) -> int:
        with self._sub_cond:
            return self._filter_seq.get(topic_filter, 0)

    def wait_for_subscriber(
        self,
        topic_filter: str,
        min_seq: int,
        proc: subprocess.Popen,
        timeout: float = 5.0,
    ) -> None:
        deadline = time.monotonic() + timeout
        with self._sub_cond:
            while True:
                if proc.poll() is not None:
                    raise RuntimeError(
                        f"consumer exited early (rc={proc.returncode}) before subscribing to {topic_filter}"
                    )
                if any(
                    st["subs"].get(topic_filter, (0, 0))[1] > min_seq
                    for st in self._clients.values()
                ):
                    if proc.poll() is None:
                        return
                    raise RuntimeError(
                        f"consumer exited early (rc={proc.returncode}) right after subscribing to {topic_filter}"
                    )
                rem = deadline - time.monotonic()
                if rem <= 0:
                    raise TimeoutError(
                        f"timed out waiting for subscriber {topic_filter} on loopback broker"
                    )
                self._sub_cond.wait(timeout=min(rem, 0.05))

    def _drop(self, sock: socket.socket) -> None:
        try:
            self._sel.unregister(sock)
        except Exception:
            pass
        with self._sub_cond:
            self._clients.pop(sock, None)
        try:
            sock.close()
        except Exception:
            pass

    def _send(self, sock: socket.socket, data: bytes) -> None:
        try:
            sock.sendall(data)
        except Exception:
            self._drop(sock)

    def _fanout(self, topic: str, qos: int, retain: bool, resp_topic: str, payload: bytes) -> None:
        with self._sub_cond:
            clients_snapshot = list(self._clients.items())
        for csock, st in clients_snapshot:
            matched_qos = None
            with self._sub_cond:
                subs_snapshot = list(st["subs"].items())
            for flt, (sub_qos, _) in subs_snapshot:
                if topic_matches(flt, topic):
                    cand = min(qos, sub_qos)
                    matched_qos = cand if matched_qos is None else max(matched_qos, cand)
            if matched_qos is None:
                continue
            var = bytearray()
            tb = topic.encode("utf-8")
            var.extend(struct.pack("!H", len(tb)))
            var.extend(tb)
            if matched_qos > 0:
                pid = st["next_pid"]
                st["next_pid"] = 1 if pid == 65535 else pid + 1
                var.extend(struct.pack("!H", pid))
            props = bytearray()
            if resp_topic:
                rb = resp_topic.encode("utf-8")
                props.append(0x08)
                props.extend(struct.pack("!H", len(rb)))
                props.extend(rb)
            var.extend(encode_vbi(len(props)))
            var.extend(props)
            var.extend(payload)
            hdr_b = 0x30 | ((matched_qos & 0x03) << 1) | (1 if retain else 0)
            pkt = bytes([hdr_b]) + encode_vbi(len(var)) + bytes(var)
            self._send(csock, pkt)

    def _handle_packet(self, sock: socket.socket, st: dict, hdr_b: int, body: bytes) -> None:
        ptype = hdr_b >> 4
        flags = hdr_b & 0x0F
        if ptype == 1:  # CONNECT -> MQTT 5.0 CONNACK
            self._send(sock, b"\x20\x03\x00\x00\x00")
        elif ptype == 8:  # SUBSCRIBE -> SUBACK
            pid = struct.unpack("!H", body[:2])[0]
            res = decode_vbi(body, 2)
            assert res is not None
            plen, vn = res
            pos = 2 + vn + plen
            flen = struct.unpack("!H", body[pos:pos + 2])[0]
            pos += 2
            flt = body[pos:pos + flen].decode("utf-8")
            qos = body[pos + flen] & 0x03
            with self._sub_cond:
                self._sub_seq += 1
                st["subs"][flt] = (min(qos, 1), self._sub_seq)
                self._filter_seq[flt] = self._sub_seq
                self._sub_cond.notify_all()
            self._send(sock, struct.pack("!BBHBB", 0x90, 4, pid, 0, min(qos, 1)))
        elif ptype == 10:  # UNSUBSCRIBE -> UNSUBACK
            pid = struct.unpack("!H", body[:2])[0]
            res = decode_vbi(body, 2)
            assert res is not None
            plen, vn = res
            pos = 2 + vn + plen
            flen = struct.unpack("!H", body[pos:pos + 2])[0]
            pos += 2
            flt = body[pos:pos + flen].decode("utf-8")
            with self._sub_cond:
                st["subs"].pop(flt, None)
            self._send(sock, struct.pack("!BBHBB", 0xB0, 4, pid, 0, 0))
        elif ptype == 3:  # PUBLISH
            qos = (flags >> 1) & 0x03
            retain = bool(flags & 0x01)
            tlen = struct.unpack("!H", body[:2])[0]
            pos = 2
            topic = body[pos:pos + tlen].decode("utf-8")
            pos += tlen
            pid = 0
            if qos > 0:
                pid = struct.unpack("!H", body[pos:pos + 2])[0]
                pos += 2
            res = decode_vbi(body, pos)
            assert res is not None
            plen, vn = res
            pos += vn
            pend = pos + plen
            resp_topic = ""
            while pos < pend:
                prop_id = body[pos]
                pos += 1
                if prop_id == 0x01:
                    pos += 1
                elif prop_id == 0x02:
                    pos += 4
                elif prop_id == 0x23:
                    pos += 2
                elif prop_id == 0x08:
                    rlen = struct.unpack("!H", body[pos:pos + 2])[0]
                    pos += 2
                    resp_topic = body[pos:pos + rlen].decode("utf-8")
                    pos += rlen
                elif prop_id in (0x03, 0x09):
                    blen = struct.unpack("!H", body[pos:pos + 2])[0]
                    pos += 2 + blen
                elif prop_id == 0x26:
                    klen = struct.unpack("!H", body[pos:pos + 2])[0]
                    pos += 2 + klen
                    vlen = struct.unpack("!H", body[pos:pos + 2])[0]
                    pos += 2 + vlen
                else:
                    pos = pend
            payload = body[pos:]
            if qos == 1:
                self._send(sock, struct.pack("!BBH", 0x40, 2, pid))
            self._fanout(topic, qos, retain, resp_topic, payload)
        elif ptype == 4:  # PUBACK
            pass
        elif ptype == 12:  # PINGREQ -> PINGRESP
            self._send(sock, b"\xD0\x00")
        elif ptype == 14:  # DISCONNECT
            self._drop(sock)

    def _run(self) -> None:
        while not self._stop.is_set():
            events = self._sel.select(timeout=0.02)
            for key, _ in events:
                sock = key.fileobj
                if sock is self._srv:
                    try:
                        csock, _ = self._srv.accept()
                        csock.setblocking(False)
                        csock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                        with self._sub_cond:
                            self._clients[csock] = {"buf": bytearray(), "subs": {}, "next_pid": 1}
                        self._sel.register(csock, selectors.EVENT_READ)
                    except Exception:
                        pass
                else:
                    st = self._clients.get(sock)
                    if st is None:
                        continue
                    try:
                        chunk = sock.recv(65536)
                    except BlockingIOError:
                        continue
                    except Exception:
                        self._drop(sock)
                        continue
                    if not chunk:
                        self._drop(sock)
                        continue
                    st["buf"].extend(chunk)
                    while len(st["buf"]) >= 2:
                        res = decode_vbi(st["buf"], 1)
                        if res is None:
                            break
                        rem, vn = res
                        total = 1 + vn + rem
                        if len(st["buf"]) < total:
                            break
                        hdr_b = st["buf"][0]
                        body = bytes(st["buf"][1 + vn:total])
                        del st["buf"][:total]
                        self._handle_packet(sock, st, hdr_b, body)
        for csock in list(self._clients):
            self._drop(csock)
        try:
            self._sel.unregister(self._srv)
        except Exception:
            pass
        self._srv.close()
        self._sel.close()

    def stop(self) -> None:
        self._stop.set()
        self._thread.join(timeout=3.0)


def start_broker(work_dir: Path, mode: str) -> tuple[str, int, object]:
    if mode == "mosquitto":
        mosq = shutil.which("mosquitto")
        require(mosq is not None, "requested --broker mosquitto, but 'mosquitto' binary was not found in PATH")
        assert mosq is not None
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
        sock.close()
        conf = work_dir / "mosquitto.conf"
        log_path = work_dir / "mosquitto.log"
        conf.write_text(
            f"listener {port} 127.0.0.1\n"
            "allow_anonymous true\n"
            f"log_dest file {log_path}\n"
            "log_type subscribe\n",
            encoding="utf-8",
        )
        proc = subprocess.Popen(
            [mosq, "-c", str(conf)],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        for _ in range(50):
            try:
                with socket.create_connection(("127.0.0.1", port), timeout=0.1):
                    return "mosquitto", port, (proc, log_path)
            except OSError:
                time.sleep(0.05)
        proc.terminate()
        try:
            proc.wait(timeout=3)
        except Exception:
            proc.kill()
            proc.wait(timeout=3)
        raise RuntimeError(f"mosquitto failed to accept loopback connections on port {port}")
    if mode == "embedded":
        broker = PythonMqtt5Broker()
        return "embedded-python-mqtt5", broker.port, broker
    raise RuntimeError(f"unsupported broker mode: {mode!r} (expected 'embedded' or 'mosquitto')")


def stop_broker(kind: str, handle: object) -> None:
    if kind == "mosquitto":
        proc, _ = handle
        proc.terminate()
        proc.wait(timeout=3)
    else:
        handle.stop()


def build_binaries(out_dir: Path, vmodules_override: str | None = None) -> dict[str, Path]:
    v_bin = os.environ.get("V") or "v"
    shim = ROOT / ".build" / "vmodules"
    shim.mkdir(parents=True, exist_ok=True)
    link = shim / "edge_demo"
    if not link.exists():
        link.symlink_to(ROOT)
    if vmodules_override:
        vmodules = os.pathsep.join([str(shim), vmodules_override])
    else:
        vmodules = os.pathsep.join([str(shim), str(ROOT.parent), str(Path.home() / ".vmodules")])
    env = dict(os.environ, V_C_ERROR_BUG_REPORT_DISABLED="1", VMODULES=vmodules)

    bins: dict[str, Path] = {}
    for mode, extra in (("default", []), ("none", ["-gc", "none"])):
        target = out_dir / f"edge_gc_{mode}"
        cmd = [v_bin, *extra, "-o", str(target), str(ROOT / "cmd" / "edge")]
        subprocess.run(cmd, cwd=ROOT, env=env, check=True, timeout=120)
        bins[mode] = target
    return bins


def run_verify(
    edge_bin: Path,
    sender_dir: Path,
    receiver_dir: Path,
    profile: Path,
    allow_unconsumed: bool = True,
) -> dict:
    extra = ["--allow-unconsumed"] if allow_unconsumed else []
    proc = subprocess.run(
        [
            str(edge_bin),
            "verify",
            "--sender",
            str(sender_dir),
            "--receiver",
            str(receiver_dir),
            "--profile",
            str(profile),
            "--json",
            *extra,
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=True,
        timeout=30,
    )
    return json.loads(proc.stdout)


def terminate_proc(proc: subprocess.Popen | None) -> None:
    if proc is None:
        return
    if proc.poll() is None:
        proc.kill()
    try:
        proc.wait(timeout=5)
    except Exception:
        pass


def current_sub_seq(broker_kind: str, broker_handle: object, topic_filter: str) -> int:
    if broker_kind == "embedded-python-mqtt5" and isinstance(broker_handle, PythonMqtt5Broker):
        return broker_handle.filter_seq(topic_filter)
    if broker_kind == "mosquitto":
        _, log_path = broker_handle
        if log_path.exists():
            return log_path.read_text(encoding="utf-8", errors="replace").count(topic_filter)
    return 0


def wait_consumer_ready(
    broker_kind: str,
    broker_handle: object,
    rx_proc: subprocess.Popen,
    prev_sub_seq: int,
) -> None:
    topic_filter = "edge/events/+"
    if broker_kind == "embedded-python-mqtt5" and isinstance(broker_handle, PythonMqtt5Broker):
        broker_handle.wait_for_subscriber(topic_filter, prev_sub_seq, rx_proc, timeout=5.0)
        return
    if broker_kind == "mosquitto":
        _, log_path = broker_handle
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            if rx_proc.poll() is not None:
                raise RuntimeError(
                    f"consumer exited early (rc={rx_proc.returncode}) before subscribing to {topic_filter}"
                )
            if log_path.exists():
                cur = log_path.read_text(encoding="utf-8", errors="replace").count(topic_filter)
                if cur > prev_sub_seq and rx_proc.poll() is None:
                    return
            time.sleep(0.02)
        raise TimeoutError(f"timed out waiting for mosquitto subscription to {topic_filter}")
    raise RuntimeError(f"unsupported broker kind: {broker_kind}")


def run_trial(
    sender_bin: Path,
    recv_bin: Path,
    profile: Path,
    broker_kind: str,
    broker_port: int,
    broker_handle: object,
    work_dir: Path,
    cut: int,
    max_receipts: int = 0,
) -> None:
    s_dir = work_dir / "sender"
    r_dir = work_dir / "receiver"
    broker_arg = f"127.0.0.1:{broker_port}"
    mr_flags = ["--max-receipts", str(max_receipts)] if max_receipts > 0 else []

    if cut == 1:
        # Forced stop BEFORE producer commit -> 0 effects!
        p = subprocess.run(
            [str(sender_bin), "produce", "--seed", "41", "--count", "1", "--store", str(s_dir),
             "--profile", str(profile), "--cut", "1"],
            cwd=ROOT, capture_output=True, text=True, timeout=30,
        )
        require(p.returncode == 99, f"cut 1 expected exit 99, got {p.returncode}: {p.stderr}")
        # Exercise recv_bin on the receiver/verify side so all 4 GC pairs cover both binaries.
        subprocess.run(
            [str(recv_bin), "relay", "--store", str(s_dir), "--receiver", str(r_dir),
             "--profile", str(profile)],
            cwd=ROOT, check=True, capture_output=True, text=True, timeout=30,
        )
        man = run_verify(recv_bin, s_dir, r_dir, profile)
        require(
            man["counts"]["applied"] == 0 and man["counts"]["confirmed"] == 0 and man["counts"]["pending"] == 0,
            f"cut 1 expected 0 effects, got {man}",
        )
        require(man["run_meta_present"] is False, f"cut 1 should have run_meta_present=False, got {man}")
        return

    if cut == 2:
        p = subprocess.run(
            [str(sender_bin), "produce", "--seed", "41", "--count", "1", "--store", str(s_dir),
             "--profile", str(profile), "--cut", "2"],
            cwd=ROOT, capture_output=True, text=True, timeout=30,
        )
        require(p.returncode == 99, f"cut 2 expected exit 99, got {p.returncode}")
    else:
        subprocess.run(
            [str(sender_bin), "produce", "--seed", "41", "--count", "1", "--store", str(s_dir),
             "--profile", str(profile)],
            cwd=ROOT, check=True, capture_output=True, text=True, timeout=30,
        )

    if cut == 3:
        # Forced stop AFTER claim, BEFORE network send!
        p = subprocess.run(
            [str(sender_bin), "relay", "--store", str(s_dir), "--broker", broker_arg,
             "--profile", str(profile), "--cut", "3"],
            cwd=ROOT, capture_output=True, text=True, timeout=30,
        )
        require(p.returncode == 99, f"cut 3 expected exit 99, got {p.returncode}")

    elif cut in (4, 5):
        # Start receiver with --cut 4 or --cut 5, wait for SUBSCRIBE readiness, then sender relay.
        prev_seq = current_sub_seq(broker_kind, broker_handle, "edge/events/+")
        rx_proc = subprocess.Popen(
            [str(recv_bin), "consume", "--store", str(r_dir), "--broker", broker_arg,
             "--profile", str(profile), "--expect", "1", "--cut", str(cut), *mr_flags],
            cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        )
        tx_proc: subprocess.Popen | None = None
        try:
            wait_consumer_ready(broker_kind, broker_handle, rx_proc, prev_seq)
            tx_proc = subprocess.Popen(
                [str(sender_bin), "relay", "--store", str(s_dir), "--broker", broker_arg,
                 "--profile", str(profile)],
                cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            )
            rx_rc = rx_proc.wait(timeout=10)
            require(rx_rc == 99, f"cut {cut} consumer expected exit 99, got {rx_rc}: {rx_proc.stderr.read()}")
        finally:
            terminate_proc(tx_proc)
            terminate_proc(rx_proc)

    elif cut == 6:
        # Normal receive, relay crashes AFTER local confirm!
        prev_seq = current_sub_seq(broker_kind, broker_handle, "edge/events/+")
        rx_proc = subprocess.Popen(
            [str(recv_bin), "consume", "--store", str(r_dir), "--broker", broker_arg,
             "--profile", str(profile), "--expect", "1", *mr_flags],
            cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        )
        try:
            wait_consumer_ready(broker_kind, broker_handle, rx_proc, prev_seq)
            p = subprocess.run(
                [str(sender_bin), "relay", "--store", str(s_dir), "--broker", broker_arg,
                 "--profile", str(profile), "--cut", "6"],
                cwd=ROOT, capture_output=True, text=True, timeout=30,
            )
            require(p.returncode == 99, f"cut 6 expected exit 99, got {p.returncode}")
            require(rx_proc.wait(timeout=10) == 0, "cut 6 receiver exited non-zero")
        finally:
            terminate_proc(rx_proc)

        # Restart relay after cut 6 -> MUST report delivered=0 (0 re-sends)!
        p2 = subprocess.run(
            [str(sender_bin), "relay", "--store", str(s_dir), "--broker", broker_arg,
             "--profile", str(profile)],
            cwd=ROOT, check=True, capture_output=True, text=True, timeout=30,
        )
        require("delivered=0" in p2.stdout, f"cut 6 restart re-sent event: {p2.stdout}")
        man = run_verify(sender_bin, s_dir, r_dir, profile)
        require(man["counts"]["applied"] == 1 and man["counts"]["confirmed"] == 1, f"cut 6 counts: {man}")
        require(man["counts"]["pending"] == 0 and man["counts"]["reconciling"] == 0, f"cut 6 pending: {man}")
        require(man["digest_matched"] is True, f"cut 6 digest mismatch: {man}")
        require(man["run_meta_present"] is True, f"cut 6 expected run_meta_present=True: {man}")
        require(man["provenance"]["profile_matched"] is True, f"cut 6 profile_matched: {man}")
        return

    # Recovery phase for cuts 2, 3, 4, 5 (including full-receiver max_receipts=1)!
    prev_seq = current_sub_seq(broker_kind, broker_handle, "edge/events/+")
    rx_rec = subprocess.Popen(
        [str(recv_bin), "consume", "--store", str(r_dir), "--broker", broker_arg,
         "--profile", str(profile), "--expect", "1", *mr_flags],
        cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )
    try:
        wait_consumer_ready(broker_kind, broker_handle, rx_rec, prev_seq)
        tx_rec = subprocess.run(
            [str(sender_bin), "relay", "--store", str(s_dir), "--broker", broker_arg,
             "--profile", str(profile)],
            cwd=ROOT, check=True, capture_output=True, text=True, timeout=15,
        )
        require(rx_rec.wait(timeout=10) == 0, f"recovery consumer failed: {rx_rec.stderr.read()}")
        require("confirmed=1" in tx_rec.stdout, f"expected confirmed=1 on recovery: {tx_rec.stdout}")
    finally:
        terminate_proc(rx_rec)

    man = run_verify(sender_bin, s_dir, r_dir, profile)
    require(man["counts"]["applied"] == 1, f"cut {cut} expected applied=1, got {man}")
    require(man["counts"]["confirmed"] == 1, f"cut {cut} expected confirmed=1, got {man}")
    require(man["counts"]["pending"] == 0, f"cut {cut} expected pending=0, got {man}")
    require(man["counts"]["reconciling"] == 0, f"cut {cut} expected reconciling=0, got {man}")
    require(man["digest_matched"] is True, f"cut {cut} digest mismatch: {man}")
    if cut == 2:
        require(man["run_meta_present"] is False, f"cut 2 crashed before RUN1 commit, expected run_meta_present=False: {man}")
    else:
        require(man["run_meta_present"] is True, f"cut {cut} expected run_meta_present=True: {man}")
        require(man["provenance"]["profile_matched"] is True, f"cut {cut} expected profile_matched=True: {man}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Multi-process crash/restart verification matrix for radoxv/edge_demo.")
    parser.add_argument(
        "--broker",
        choices=("embedded", "mosquitto"),
        default="embedded",
        help="Explicit loopback MQTT 5.0 broker backend (fail-closed if unavailable; default: embedded).",
    )
    parser.add_argument(
        "--vmodules",
        default=None,
        help="Optional explicit isolated VMODULES search path (avoids implicit ROOT.parent sibling checkouts).",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=300.0,
        help="Global wall-clock budget in seconds for the full 30-trial matrix (default: 300).",
    )
    args = parser.parse_args()

    t_suite_start = time.monotonic()
    deadline = t_suite_start + args.timeout
    profile = ROOT / "profiles" / "lab.toml"
    with tempfile.TemporaryDirectory(prefix="edge_restart_driver_") as td:
        tmp = Path(td)
        bins = build_binaries(tmp / "bin", vmodules_override=args.vmodules)
        broker_kind, broker_port, broker_handle = start_broker(tmp, args.broker)
        print(f"[restart_driver] broker={broker_kind} port={broker_port} timeout={args.timeout:.0f}s")
        try:
            combos = [
                ("default", "default"),
                ("default", "none"),
                ("none", "default"),
                ("none", "none"),
            ]
            scenarios = [
                ("cut1_before_producer_commit", 1, 0),
                ("cut2_after_producer_before_claim", 2, 0),
                ("cut3_after_claim_before_send", 3, 0),
                ("cut4_after_send_before_remote_commit", 4, 0),
                ("cut5_after_remote_commit_before_ack", 5, 0),
                ("cut5_full_receiver_max_receipts_1", 5, 1),
                ("cut6_after_local_confirm", 6, 0),
            ]
            total = 0
            for s_gc, r_gc in combos:
                for label, cut, mr in scenarios:
                    require(time.monotonic() < deadline, f"global restart_driver timeout ({args.timeout}s) exceeded before {label}")
                    t0 = time.monotonic()
                    trial_dir = tmp / f"{s_gc}_{r_gc}_{label}"
                    trial_dir.mkdir(parents=True, exist_ok=True)
                    run_trial(
                        bins[s_gc],
                        bins[r_gc],
                        profile,
                        broker_kind,
                        broker_port,
                        broker_handle,
                        trial_dir,
                        cut,
                        mr,
                    )
                    total += 1
                    print(
                        f"  PASS [{total:02d}/30] sender={s_gc:<7} recv={r_gc:<7} "
                        f"broker={broker_kind} dt={time.monotonic() - t0:.2f}s {label}"
                    )

            # Regression test for Rev-C1 / Adv-M17: external-broker multi-process consume
            # exceeding max_versions_per_key (128) MUST vacuum/checkpoint cleanly + full consume/verify!
            require(time.monotonic() < deadline, "global restart_driver timeout exceeded before bulk_140")
            t_bulk = time.monotonic()
            bulk_dir = tmp / "bulk_140_broker"
            bulk_s = bulk_dir / "sender"
            bulk_r = bulk_dir / "receiver"
            bulk_dir.mkdir(parents=True, exist_ok=True)
            broker_arg = f"127.0.0.1:{broker_port}"
            subprocess.run(
                [str(bins["none"]), "produce", "--seed", "41", "--count", "140",
                 "--store", str(bulk_s), "--profile", str(profile)],
                cwd=ROOT, check=True, capture_output=True, text=True, timeout=60,
            )
            prev_seq = current_sub_seq(broker_kind, broker_handle, "edge/events/+")
            rx_bulk = subprocess.Popen(
                [str(bins["none"]), "consume", "--store", str(bulk_r), "--broker", broker_arg,
                 "--profile", str(profile), "--expect", "140"],
                cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            )
            try:
                wait_consumer_ready(broker_kind, broker_handle, rx_bulk, prev_seq)
                subprocess.run(
                    [str(bins["none"]), "relay", "--store", str(bulk_s), "--broker", broker_arg,
                     "--profile", str(profile)],
                    cwd=ROOT, check=True, capture_output=True, text=True, timeout=60,
                )
                require(rx_bulk.wait(timeout=30) == 0, f"bulk consumer failed: {rx_bulk.stderr.read()}")
            finally:
                terminate_proc(rx_bulk)
            # Run offline window consume + strict verify (without --allow-unconsumed)!
            c_bulk = subprocess.run(
                [str(bins["none"]), "consume", "--store", str(bulk_r), "--profile", str(profile)],
                cwd=ROOT, check=True, capture_output=True, text=True, timeout=60,
            )
            require(
                "reconstructed=not_checked" in c_bulk.stdout,
                f"external-broker offline consume must report reconstructed=not_checked, got: {c_bulk.stdout}",
            )
            bulk_man = run_verify(bins["none"], bulk_s, bulk_r, profile, allow_unconsumed=False)
            require(bulk_man["counts"]["applied"] == 140, f"bulk applied: {bulk_man}")
            require(bulk_man["counts"]["confirmed"] == 140, f"bulk confirmed: {bulk_man}")
            require(bulk_man["counts"]["pending"] == 0, f"bulk pending: {bulk_man}")
            require(bulk_man["oracle_matched"] is True, f"bulk oracle: {bulk_man}")
            require(bulk_man["digest_matched"] is True, f"bulk digest: {bulk_man}")
            require(bulk_man["run_meta_present"] is True, f"bulk run_meta_present: {bulk_man}")
            require(bulk_man["provenance"]["profile_matched"] is True, f"bulk profile_matched: {bulk_man}")
            print(
                f"  PASS [29/30] sender=none    recv=none    broker={broker_kind} "
                f"dt={time.monotonic() - t_bulk:.2f}s external_broker_140_events_vacuum_and_strict_verify"
            )

            # Verify fail-closed CLI validation rejects non-loopback broker hosts (even on live port!)
            # and out-of-range --cut with exact diagnostics and zero side effects.
            t_neg = time.monotonic()
            bad_host = subprocess.run(
                [str(bins["none"]), "relay", "--store", str(bulk_s),
                 "--broker", f"10.0.0.1:{broker_port}", "--profile", str(profile)],
                cwd=ROOT, capture_output=True, text=True, timeout=30,
            )
            require(bad_host.returncode == 1, f"expected rc=1 for non-loopback host, got {bad_host.returncode}")
            require("broker host must be 127.0.0.1" in bad_host.stderr, f"unexpected stderr: {bad_host.stderr}")
            bad_cut_store = tmp / "bad_cut_store"
            bad_cut = subprocess.run(
                [str(bins["none"]), "produce", "--seed", "41", "--count", "1",
                 "--store", str(bad_cut_store), "--profile", str(profile), "--cut", "7"],
                cwd=ROOT, capture_output=True, text=True, timeout=30,
            )
            require(bad_cut.returncode == 1, f"expected rc=1 for --cut 7, got {bad_cut.returncode}")
            require("cut must be in range 0..6" in bad_cut.stderr, f"unexpected stderr: {bad_cut.stderr}")
            require(not bad_cut_store.exists(), "invalid --cut must not create store directory")
            print(
                f"  PASS [30/30] cli            fail-closed  broker={broker_kind} "
                f"dt={time.monotonic() - t_neg:.2f}s reject_non_loopback_broker_and_invalid_cut"
            )
            print(
                f"[restart_driver] ALL 30 multi-process trials PASSED "
                f"(broker={broker_kind}, elapsed={time.monotonic() - t_suite_start:.2f}s)"
            )
        finally:
            stop_broker(broker_kind, broker_handle)


if __name__ == "__main__":
    main()
