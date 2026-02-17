#!/usr/bin/env python3
"""
Pipe a Discord-style activity JSON payload to OpenCom Desktop RPC Bridge.

Usage examples:
  # 1) Pipe JSON from stdin
  cat activity.json | python pipe_opencom_presence.py

  # 2) Provide a file once
  python pipe_opencom_presence.py --file activity.json

  # 3) Live sync from a file that is updated by another process
  python pipe_opencom_presence.py --file activity.json --listen --interval 1

  # 4) Clear activity then exit
  python pipe_opencom_presence.py --clear

Expected JSON format:
{
  "activity": { ... }
}
(or a raw activity object; the script will wrap it)
"""

import argparse
import json
import os
import signal
import socket
import sys
import time
import uuid
from pathlib import Path
from typing import Any, Dict, Optional, Tuple

import requests

DEFAULT_BRIDGE = "http://127.0.0.1:6483"
DEFAULT_DISCORD_CLIENT_ID = "1456003959826153687"


def normalize_payload(data: Any) -> Dict[str, Any]:
    # Accept either {"activity": {...}} or {...activity fields...}
    if isinstance(data, dict) and "activity" not in data:
        data = {"activity": data}
    if "activity" not in data or not isinstance(data["activity"], dict):
        raise SystemExit("Invalid payload. Must be {'activity': {...}} or a raw activity object.")
    return data


def load_payload(path: Optional[str]) -> Dict[str, Any]:
    if path:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
        return normalize_payload(data)

    raw = sys.stdin.read().strip()
    if not raw:
        raise SystemExit("No input provided. Pipe JSON via stdin or use --file.")
    return normalize_payload(json.loads(raw))


def wait_until_ready(base_url: str, timeout_s: int, poll_s: float) -> Dict[str, Any]:
    url = f"{base_url}/rpc/health"
    deadline = time.time() + timeout_s
    last_err = None

    while time.time() < deadline:
        try:
            r = requests.get(url, timeout=3)
            r.raise_for_status()
            health = r.json()
            if health.get("ready") is True:
                return health
            # ready=false means auth isn't registered yet in desktop runtime
        except Exception as e:
            last_err = str(e)
        time.sleep(poll_s)

    msg = f"Timed out waiting for bridge ready=true at {url}."
    if last_err:
        msg += f" Last error: {last_err}"
    raise SystemExit(msg)


def post_activity(base_url: str, payload: Dict[str, Any]) -> Dict[str, Any]:
    url = f"{base_url}/rpc/activity"
    r = requests.post(url, json=payload, timeout=10)
    # Bridge may surface proxied HTTP status errors; show body for debugging.
    if not r.ok:
        raise SystemExit(f"POST {url} failed ({r.status_code}): {r.text}")
    try:
        return r.json()
    except Exception:
        return {"ok": True, "raw": r.text}


def clear_activity(base_url: str) -> None:
    url = f"{base_url}/rpc/activity"
    r = requests.delete(url, timeout=10)
    if not r.ok:
        raise SystemExit(f"DELETE {url} failed ({r.status_code}): {r.text}")


def find_discord_ipc_socket(explicit_path: Optional[str]) -> Path:
    if explicit_path:
        path = Path(explicit_path)
        if path.exists():
            return path
        raise SystemExit(f"Discord IPC socket not found: {explicit_path}")

    uid = os.getuid()
    runtime_dir = os.environ.get("XDG_RUNTIME_DIR", f"/run/user/{uid}")
    candidates = [
        Path(runtime_dir),
        Path(f"/run/user/{uid}/app/com.discordapp.Discord"),
        Path(f"/run/user/{uid}/snap.discord"),
        Path("/tmp"),
    ]
    for base in candidates:
        for i in range(10):
            path = base / f"discord-ipc-{i}"
            if path.exists():
                return path
    raise SystemExit(
        "Could not find Discord IPC socket. Make sure Discord is running, "
        "or pass --discord-socket /path/to/discord-ipc-0."
    )


class DiscordIPC:
    def __init__(self, socket_path: Path, client_id: str) -> None:
        self.socket_path = socket_path
        self.client_id = client_id
        self.sock: Optional[socket.socket] = None

    def connect(self) -> None:
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(3.0)
        self.sock.connect(str(self.socket_path))
        self._send_frame(0, {"v": 1, "client_id": self.client_id})
        op, payload = self._read_frame(timeout=3.0)
        if op != 1 or payload.get("evt") != "READY":
            raise RuntimeError(f"Discord IPC handshake failed: {payload}")

    def close(self) -> None:
        if self.sock is not None:
            try:
                self.sock.close()
            finally:
                self.sock = None

    def _recv_exact(self, size: int) -> bytes:
        if self.sock is None:
            raise RuntimeError("IPC socket is not connected.")
        data = b""
        while len(data) < size:
            chunk = self.sock.recv(size - len(data))
            if not chunk:
                raise ConnectionError("Discord IPC socket closed.")
            data += chunk
        return data

    def _send_frame(self, op: int, payload: Dict[str, Any]) -> None:
        if self.sock is None:
            raise RuntimeError("IPC socket is not connected.")
        body = json.dumps(payload).encode("utf-8")
        header = op.to_bytes(4, "little") + len(body).to_bytes(4, "little")
        self.sock.sendall(header + body)

    def _read_frame(self, timeout: Optional[float] = None) -> Tuple[int, Dict[str, Any]]:
        if self.sock is None:
            raise RuntimeError("IPC socket is not connected.")
        if timeout is not None:
            self.sock.settimeout(timeout)
        try:
            header = self._recv_exact(8)
            op = int.from_bytes(header[:4], "little")
            size = int.from_bytes(header[4:], "little")
            body = self._recv_exact(size).decode("utf-8")
            payload = json.loads(body)
            return op, payload
        except socket.timeout:
            raise TimeoutError("Timed out waiting for Discord IPC frame.")

    def request(
        self,
        cmd: str,
        args: Optional[Dict[str, Any]] = None,
        evt: Optional[str] = None,
        timeout: float = 3.0,
    ) -> Dict[str, Any]:
        nonce = uuid.uuid4().hex
        payload: Dict[str, Any] = {"cmd": cmd, "nonce": nonce}
        if args is not None:
            payload["args"] = args
        if evt is not None:
            payload["evt"] = evt
        self._send_frame(1, payload)
        while True:
            _, frame = self._read_frame(timeout=timeout)
            if frame.get("nonce") == nonce:
                if frame.get("evt") == "ERROR":
                    raise RuntimeError(f"Discord IPC {cmd} failed: {frame}")
                return frame

    def subscribe_local_activity(self, pid: int) -> None:
        attempts = [
            {"cmd": "SUBSCRIBE", "evt": "LOCAL_ACTIVITY_UPDATE", "args": {"pid": pid}},
            {"cmd": "SUBSCRIBE", "evt": "LOCAL_ACTIVITY_UPDATE"},
            {"cmd": "SUBSCRIBE", "args": {"evt": "LOCAL_ACTIVITY_UPDATE", "pid": pid}},
            {"cmd": "SUBSCRIBE", "args": {"event": "LOCAL_ACTIVITY_UPDATE", "pid": pid}},
            {"cmd": "SUBSCRIBE", "args": {"evt": "LOCAL_ACTIVITY_UPDATE"}},
        ]
        last_error: Optional[Exception] = None
        for base_payload in attempts:
            try:
                nonce = uuid.uuid4().hex
                payload = dict(base_payload)
                payload["nonce"] = nonce
                self._send_frame(1, payload)
                while True:
                    _, frame = self._read_frame(timeout=3.0)
                    if frame.get("nonce") == nonce:
                        if frame.get("evt") == "ERROR":
                            raise RuntimeError(f"Discord IPC SUBSCRIBE failed: {frame}")
                        return
            except Exception as e:
                last_error = e
        raise RuntimeError(str(last_error) if last_error else "Discord IPC SUBSCRIBE failed.")

    def get_local_activity(self, pid: int) -> Optional[Dict[str, Any]]:
        frame = self.request("GET_ACTIVITY", args={"pid": pid}, timeout=5.0)
        data = frame.get("data", {})
        if isinstance(data, dict):
            activity = data.get("activity")
            if isinstance(activity, dict):
                return activity
        return None

    def wait_for_event(self, timeout: float) -> Optional[Dict[str, Any]]:
        try:
            _, frame = self._read_frame(timeout=timeout)
            return frame
        except TimeoutError:
            return None


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--bridge", default=DEFAULT_BRIDGE, help="Bridge base URL (default: 127.0.0.1:6483)")
    ap.add_argument("--file", help="Path to JSON payload file. If omitted, reads JSON from stdin.")
    ap.add_argument("--interval", type=float, default=1.0, help="Listen/poll interval in seconds.")
    ap.add_argument(
        "--listen",
        action="store_true",
        help="Continuously watch --file for changes and sync to OpenCom.",
    )
    ap.add_argument("--timeout", type=int, default=60, help="Seconds to wait for /rpc/health ready=true.")
    ap.add_argument("--poll", type=float, default=1.0, help="Poll interval for /rpc/health.")
    ap.add_argument("--clear", action="store_true", help="Clear activity (DELETE) and exit.")
    ap.add_argument("--clear-on-exit", action="store_true", help="Clear activity when the script exits.")
    ap.add_argument(
        "--discord-listen",
        action="store_true",
        help="Listen to local Discord IPC (no JSON file needed) and mirror to OpenCom.",
    )
    ap.add_argument(
        "--discord-socket",
        help="Path to Discord IPC socket (e.g. /run/user/$UID/discord-ipc-0). Auto-detected if omitted.",
    )
    ap.add_argument(
        "--discord-client-id",
        default=DEFAULT_DISCORD_CLIENT_ID,
        help="Client ID used for Discord IPC handshake.",
    )
    args = ap.parse_args()

    if args.clear:
        clear_activity(args.bridge)
        print("Cleared activity.")
        return

    should_discord_listen = args.discord_listen or (not args.file and sys.stdin.isatty())
    if args.listen and not args.file:
        raise SystemExit("--listen requires --file.")
    if args.interval <= 0:
        raise SystemExit("--interval must be > 0.")

    health = wait_until_ready(args.bridge, timeout_s=args.timeout, poll_s=args.poll)
    print(f"Bridge ready. Service={health.get('service')} CoreAPI={health.get('coreApi')}")

    stop = False

    def _stop(*_):
        nonlocal stop
        stop = True

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    def do_clear_on_exit():
        if args.clear_on_exit:
            try:
                clear_activity(args.bridge)
                print("\nCleared activity on exit.")
            except SystemExit as e:
                print(f"\nFailed to clear on exit: {e}")

    try:
        if should_discord_listen:
            socket_path = find_discord_ipc_socket(args.discord_socket)
            last_signature = None
            cleared = False
            pid = os.getpid()

            while not stop:
                ipc = DiscordIPC(socket_path=socket_path, client_id=args.discord_client_id)
                try:
                    ipc.connect()
                    subscribed = True
                    try:
                        ipc.subscribe_local_activity(pid=pid)
                        print(f"Listening to Discord IPC events at {socket_path}")
                    except Exception as sub_err:
                        subscribed = False
                        print(
                            f"Discord IPC subscribe unsupported ({sub_err}). "
                            "Falling back to polling GET_ACTIVITY."
                        )

                    while not stop:
                        activity: Optional[Dict[str, Any]]
                        if subscribed:
                            frame = ipc.wait_for_event(timeout=args.interval)
                            if not frame:
                                continue
                            if frame.get("evt") != "LOCAL_ACTIVITY_UPDATE":
                                continue
                            payload_data = frame.get("data", {})
                            if isinstance(payload_data, dict) and isinstance(payload_data.get("activity"), dict):
                                activity = payload_data["activity"]
                            else:
                                activity = None
                        else:
                            activity = ipc.get_local_activity(pid=pid)
                            end = time.time() + args.interval
                            while time.time() < end and not stop:
                                time.sleep(0.1)

                        if isinstance(activity, dict):
                            payload = normalize_payload({"activity": activity})
                            signature = json.dumps(payload, sort_keys=True, separators=(",", ":"))
                            if signature != last_signature:
                                resp = post_activity(args.bridge, payload)
                                print(f"Posted activity. Response: {resp}")
                                last_signature = signature
                                cleared = False
                        elif not cleared:
                            clear_activity(args.bridge)
                            print("Cleared activity (Discord idle/no activity).")
                            last_signature = None
                            cleared = True
                except Exception as e:
                    print(f"Discord IPC disconnected ({e}). Reconnecting in {args.interval}s...")
                    end = time.time() + args.interval
                    while time.time() < end and not stop:
                        time.sleep(0.1)
                finally:
                    ipc.close()
        elif args.listen:
            watched_path = Path(args.file)
            last_signature = None
            last_mtime_ns = None
            wait_state = None

            while not stop:
                try:
                    stat = watched_path.stat()
                    if stat.st_mtime_ns != last_mtime_ns:
                        payload = load_payload(args.file)
                        signature = json.dumps(payload, sort_keys=True, separators=(",", ":"))
                        if signature != last_signature:
                            resp = post_activity(args.bridge, payload)
                            print(f"Posted activity. Response: {resp}")
                            last_signature = signature
                        last_mtime_ns = stat.st_mtime_ns
                        wait_state = None
                except FileNotFoundError:
                    if wait_state != "missing":
                        print(f"Waiting for file: {args.file}")
                        wait_state = "missing"
                except (json.JSONDecodeError, SystemExit) as e:
                    if wait_state != "invalid":
                        print(f"Waiting for valid payload in {args.file}: {e}")
                        wait_state = "invalid"

                end = time.time() + args.interval
                while time.time() < end and not stop:
                    time.sleep(0.1)
        else:
            payload = load_payload(args.file)
            resp = post_activity(args.bridge, payload)
            print(f"Posted activity. Response: {resp}")
    finally:
        do_clear_on_exit()


if __name__ == "__main__":
    main()
