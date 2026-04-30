"""
PPS/1.0 command-line client: TCP JSON over port 5055, newline-delimited, ACK/retry.
Connects using a socket.socket (non-blocking connect via asyncio); reads/writes with asyncio streams.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import secrets
import shlex
import socket
import sys
import time
from typing import Any

DEFAULT_PORT = 5055
ACK_TIMEOUT = 30.0
CONNECT_TIMEOUT = 30.0
MAX_SEEN_IDS = 4096


def now_ts() -> int:
    return int(time.time())


def new_message_id() -> str:
    return secrets.token_hex(16)


def build_message(msg_type: str, payload: dict[str, Any], message_id: str | None = None) -> dict[str, Any]:
    return {
        "type": msg_type,
        "message_id": message_id or new_message_id(),
        "timestamp": now_ts(),
        "payload": payload,
    }


def build_ack(for_message_id: str) -> dict[str, Any]:
    return build_message("ACK", {"acknowledged_id": for_message_id})


def encode_message(msg: dict[str, Any]) -> bytes:
    return (json.dumps(msg, ensure_ascii=False) + "\n").encode("utf-8")


class ReliableSender:
    def __init__(self, writer: asyncio.StreamWriter, write_lock: asyncio.Lock) -> None:
        self.writer = writer
        self._write_lock = write_lock
        self._pending: dict[str, asyncio.Event] = {}

    def on_ack(self, acknowledged_id: str) -> None:
        ev = self._pending.pop(acknowledged_id, None)
        if ev:
            ev.set()

    async def send_reliable(self, msg: dict[str, Any]) -> None:
        mid = msg["message_id"]
        self._pending[mid] = asyncio.Event()
        data = encode_message(msg)
        while True:
            async with self._write_lock:
                self.writer.write(data)
                await self.writer.drain()
            try:
                await asyncio.wait_for(self._pending[mid].wait(), timeout=ACK_TIMEOUT)
                self._pending.pop(mid, None)
                return
            except asyncio.TimeoutError:
                print("[protocol] No ACK within 30s, retransmitting...", flush=True)


class PPSClient:
    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self.reader = reader
        self.writer = writer
        self.write_lock = asyncio.Lock()
        self.reliable = ReliableSender(writer, self.write_lock)
        self.seen_inbound_ids: set[str] = set()
        self.state = "CONNECTED"
        self.poll_id: str | None = None
        self.question: str | None = None
        self.choices: list[str] = []
        self._closing = asyncio.Event()
        self._last_error_code: str | None = None

    async def send_raw(self, data: bytes) -> None:
        async with self.write_lock:
            self.writer.write(data)
            await self.writer.drain()

    def handle_inbound(self, raw: dict[str, Any]) -> None:
        mtype = raw.get("type")
        payload = raw.get("payload") if isinstance(raw.get("payload"), dict) else {}

        if mtype == "POLL_CREATE_RESPONSE":
            pid = payload.get("poll_id")
            if isinstance(pid, str):
                self.poll_id = pid.strip().upper()
                self.state = "WAITING_FOR_VOTES"
                print(f"\nPoll created. Share Poll ID: {self.poll_id}", flush=True)
                print("Participants: join with that ID, vote, then you can close when done.", flush=True)

        elif mtype == "POLL_DATA":
            pid = payload.get("poll_id")
            q = payload.get("question")
            ch = payload.get("choices")
            if isinstance(pid, str):
                self.poll_id = pid.strip().upper()
            if isinstance(q, str):
                self.question = q
            if isinstance(ch, list):
                self.choices = [str(c) for c in ch]
            self.state = "VOTING"
            print(f"\nJoined poll {self.poll_id}", flush=True)
            print(f"Question: {self.question}", flush=True)
            print(f"Choices: {', '.join(self.choices)}", flush=True)
            print("Use: vote <choice>", flush=True)

        elif mtype == "POLL_RESPONSE":
            pid = payload.get("poll_id")
            choice = payload.get("choice")
            print(f"\n[Vote received] poll={pid} choice={choice}", flush=True)

        elif mtype == "POLL_RESULTS":
            pid = payload.get("poll_id")
            results = payload.get("results")
            print(f"\nPoll {pid} closed. Results:", flush=True)
            if isinstance(results, dict):
                for k, v in results.items():
                    print(f"  {k}: {v}", flush=True)
            self.state = "POLL_CLOSED"
            self.poll_id = None
            self.question = None
            self.choices = []

        elif mtype == "ERROR":
            code = payload.get("code", "")
            msg = payload.get("message", "")
            self._last_error_code = str(code) if code is not None else None
            print(f"\n[ERROR {code}] {msg}", flush=True)
            if self.state == "CREATING_POLL":
                self.state = "CONNECTED"


async def read_loop(client: PPSClient) -> None:
    buf = b""
    try:
        while not client._closing.is_set():
            chunk = await client.reader.read(65536)
            if chunk == b"":
                print("\nServer closed the connection.", flush=True)
                client._closing.set()
                return
            buf += chunk
            while b"\n" in buf:
                line, buf = buf.split(b"\n", 1)
                if not line.strip():
                    continue
                try:
                    raw = json.loads(line.decode("utf-8"))
                except (json.JSONDecodeError, UnicodeDecodeError):
                    print("\n[protocol] Malformed JSON from server (ignored).", flush=True)
                    continue
                if not isinstance(raw, dict):
                    continue

                mtype = raw.get("type")
                mid = raw.get("message_id")

                if mtype == "ACK":
                    ack_id = raw.get("payload", {}).get("acknowledged_id") if isinstance(raw.get("payload"), dict) else None
                    if isinstance(ack_id, str):
                        client.reliable.on_ack(ack_id)
                    continue

                if not isinstance(mid, str):
                    continue

                if mid in client.seen_inbound_ids:
                    ack = build_ack(mid)
                    await client.send_raw(encode_message(ack))
                    continue

                client.seen_inbound_ids.add(mid)
                if len(client.seen_inbound_ids) > MAX_SEEN_IDS:
                    client.seen_inbound_ids.clear()

                ack = build_ack(mid)
                await client.send_raw(encode_message(ack))
                client.handle_inbound(raw)

    except ConnectionResetError:
        print("\nConnection reset.", flush=True)
        client._closing.set()
    except asyncio.CancelledError:
        raise


def print_help() -> None:
    print(
        """
Commands:
  create "Your question?" choice1 choice2 ...   — start a poll (creator)
  create                                        — prompts for question and choices
  join <POLL_ID>                                — join an existing poll
  vote <choice>                                 — submit your vote (exact choice text)
  close                                         — close your poll and show results (creator)
  status                                        — show local state
  help                                          — this text
  quit                                          — disconnect
""".strip()
    )


async def prompt_line(prompt: str) -> str:
    loop = asyncio.get_running_loop()
    return (await loop.run_in_executor(None, input, prompt)).strip()


async def input_loop(client: PPSClient) -> None:
    loop = asyncio.get_running_loop()
    print_help()
    print(f"State: {client.state}. Poll ID: {client.poll_id}\n", flush=True)

    while not client._closing.is_set():
        try:
            line = await loop.run_in_executor(None, input, "> ")
        except (EOFError, KeyboardInterrupt):
            print("\nBye.", flush=True)
            return

        line = line.strip()
        if not line:
            continue

        try:
            parts = shlex.split(line, posix=sys.platform != "win32")
        except ValueError as e:
            print(f"Could not parse line: {e}", flush=True)
            continue

        if not parts:
            continue

        cmd = parts[0].lower()
        args = parts[1:]

        if cmd in ("quit", "exit", "q"):
            return

        if cmd == "help":
            print_help()
            continue

        if cmd == "status":
            print(f"state={client.state} poll_id={client.poll_id!r} choices={client.choices}", flush=True)
            continue

        if cmd == "create":
            if client.state not in ("CONNECTED", "POLL_CLOSED"):
                print("Finish or leave the current poll before creating another.", flush=True)
                continue
            question: str
            choices: list[str]
            if len(args) >= 2:
                question = args[0]
                choices = list(args[1:])
            elif len(args) == 1 and "|" in args[0]:
                segs = [s.strip() for s in args[0].split("|") if s.strip()]
                if len(segs) < 2:
                    print("Use: create 'question|opt1|opt2' or create \"Q?\" a b c", flush=True)
                    continue
                question = segs[0]
                choices = segs[1:]
            else:
                question = await prompt_line("Question: ")
                raw_ch = await prompt_line("Choices (comma-separated): ")
                choices = [c.strip() for c in raw_ch.split(",") if c.strip()]
            if not question or not choices:
                print("Need a question and at least one choice.", flush=True)
                continue
            client.state = "CREATING_POLL"
            msg = build_message("POLL_CREATE", {"question": question, "choices": choices})
            await client.reliable.send_reliable(msg)
            print("POLL_CREATE sent; waiting for server response…", flush=True)
            continue

        if cmd == "join":
            if len(args) != 1:
                print("Usage: join <POLL_ID>", flush=True)
                continue
            if client.state not in ("CONNECTED", "POLL_CLOSED"):
                print("Already in a session; disconnect and reconnect to join another poll.", flush=True)
                continue
            pid = args[0].strip().upper()
            msg = build_message("POLL_JOIN_REQUEST", {"poll_id": pid})
            await client.reliable.send_reliable(msg)
            continue

        if cmd == "vote":
            if len(args) < 1:
                print("Usage: vote <choice>", flush=True)
                continue
            choice = " ".join(args)
            if client.state == "VOTE_SUBMITTED":
                print("You already voted (client-side lock).", flush=True)
                continue
            if client.state != "VOTING":
                print("You must join a poll and receive poll data before voting.", flush=True)
                continue
            if client.poll_id is None:
                print("No poll ID.", flush=True)
                continue
            msg = build_message(
                "POLL_RESPONSE",
                {"poll_id": client.poll_id, "choice": choice},
            )
            client._last_error_code = None
            await client.reliable.send_reliable(msg)
            await asyncio.sleep(0.2)
            if client._last_error_code in (
                "INVALID_VOTE",
                "INVALID_CHOICE",
                "UNKNOWN_POLL",
                "POLL_CLOSED",
            ):
                print("Vote was not accepted (see ERROR above).", flush=True)
                continue
            client.state = "VOTE_SUBMITTED"
            print("Vote sent.", flush=True)
            continue

        if cmd == "close":
            if client.state != "WAITING_FOR_VOTES":
                print("Only the poll creator, while waiting for votes, can close.", flush=True)
                continue
            if client.poll_id is None:
                print("No poll to close.", flush=True)
                continue
            msg = build_message("POLL_CLOSE", {"poll_id": client.poll_id})
            await client.reliable.send_reliable(msg)
            print("POLL_CLOSE sent.", flush=True)
            continue

        print("Unknown command. Type help.", flush=True)


async def run(host: str, port: int) -> None:
    loop = asyncio.get_running_loop()
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.setblocking(False)
    try:
        await asyncio.wait_for(loop.sock_connect(sock, (host, port)), timeout=CONNECT_TIMEOUT)
    except ConnectionRefusedError:
        print("Connection refused. Is the server running on that host and port?")
        sock.close()
        return
    except asyncio.TimeoutError:
        print("Connection timed out.")
        sock.close()
        return
    except OSError as e:
        print(f"Network error: {e}")
        sock.close()
        return

    reader, writer = await asyncio.open_connection(sock=sock)
    client = PPSClient(reader, writer)
    read_task = asyncio.create_task(read_loop(client))

    try:
        await input_loop(client)
    finally:
        client._closing.set()
        read_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await read_task
        writer.close()
        with contextlib.suppress(Exception):
            await writer.wait_closed()
        print("Disconnected.", flush=True)


def main() -> None:
    if len(sys.argv) < 2:
        print(f"Usage: python client.py <server_host> [port]\nDefault port: {DEFAULT_PORT}")
        sys.exit(1)
    host = sys.argv[1]
    port = int(sys.argv[2]) if len(sys.argv) >= 3 else DEFAULT_PORT
    try:
        asyncio.run(run(host, port))
    except KeyboardInterrupt:
        print("\nClient stopped.")


if __name__ == "__main__":
    main()
