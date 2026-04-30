"""
PPS/1.0 polling server: TCP port 5055, JSON over newline, ACK/retry.
Builds a listening socket with the socket module; serves clients with asyncio.
"""

from __future__ import annotations

import asyncio
import json
import logging
import secrets
import socket
import string
import time
from typing import Any

TCP_HOST = "0.0.0.0"
TCP_PORT = 5055
ACK_TIMEOUT = 30.0
READ_IDLE_TIMEOUT = 300.0
MAX_SEEN_IDS = 4096
POLL_ID_ALPHABET = string.ascii_uppercase + string.digits
POLL_ID_LENGTH = 6

logging.basicConfig(
    level=logging.INFO,
    format="[%(asctime)s] %(levelname)s: %(message)s",
    datefmt="%H:%M:%S",
)

polls: dict[str, dict[str, Any]] = {}
polls_lock = asyncio.Lock()


def now_ts() -> int:
    return int(time.time())


def new_message_id() -> str:
    return secrets.token_hex(16)


def generate_poll_id() -> str:
    return "".join(secrets.choice(POLL_ID_ALPHABET) for _ in range(POLL_ID_LENGTH))


def encode_message(msg: dict[str, Any]) -> bytes:
    return (json.dumps(msg, ensure_ascii=False) + "\n").encode("utf-8")


def build_message(msg_type: str, payload: dict[str, Any], message_id: str | None = None) -> dict[str, Any]:
    return {
        "type": msg_type,
        "message_id": message_id or new_message_id(),
        "timestamp": now_ts(),
        "payload": payload,
    }


def build_ack(for_message_id: str) -> dict[str, Any]:
    return build_message(
        "ACK",
        {"acknowledged_id": for_message_id},
    )


class ReliableSender:
    """Track outbound messages until peer ACKs (same connection)."""

    def __init__(self, writer: asyncio.StreamWriter, write_lock: asyncio.Lock) -> None:
        self.writer = writer
        self._write_lock = write_lock
        self._pending: dict[str, asyncio.Event] = {}

    def expect_ack(self, message_id: str) -> None:
        self._pending[message_id] = asyncio.Event()

    def on_ack(self, acknowledged_id: str) -> bool:
        ev = self._pending.pop(acknowledged_id, None)
        if ev:
            ev.set()
            return True
        return False

    async def send_reliable(self, msg: dict[str, Any]) -> None:
        mid = msg["message_id"]
        self.expect_ack(mid)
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
                logging.warning("ACK timeout for message_id=%s, retransmitting", mid)


class ClientSession:
    def __init__(self, writer: asyncio.StreamWriter) -> None:
        self.writer = writer
        self.write_lock = asyncio.Lock()
        self.reliable = ReliableSender(writer, self.write_lock)
        self.seen_inbound_ids: set[str] = set()
        self.created_poll_id: str | None = None
        self.joined_poll_id: str | None = None
        self.voted_poll_ids: set[str] = set()
        self.pending_sends: set[asyncio.Task[None]] = set()

    async def send_raw(self, data: bytes) -> None:
        async with self.write_lock:
            self.writer.write(data)
            await self.writer.drain()


def _schedule_reliable_send(session: ClientSession, msg: dict[str, Any]) -> asyncio.Task[None]:
    # Fire-and-forget reliable send. Must NOT be awaited from process_message:
    # awaiting would block handle_client's read loop and prevent it from ever
    # consuming the peer's ACK -> deadlock.
    task = asyncio.create_task(session.reliable.send_reliable(msg))
    session.pending_sends.add(task)

    def _done(t: asyncio.Task[None]) -> None:
        session.pending_sends.discard(t)
        if t.cancelled():
            return
        exc = t.exception()
        if exc is None:
            return
        if isinstance(exc, (ConnectionResetError, BrokenPipeError, asyncio.CancelledError)):
            return
        logging.warning(
            "Background reliable send failed (type=%s): %r",
            msg.get("type"),
            exc,
        )

    task.add_done_callback(_done)
    return task


async def send_error(
    session: ClientSession,
    code: str,
    text: str,
    reply_to_id: str | None = None,
) -> None:
    mid = reply_to_id or new_message_id()
    err = build_message(
        "ERROR",
        {"code": code, "message": text},
        message_id=mid,
    )
    await session.send_raw(encode_message(err))


async def process_message(
    raw: dict[str, Any],
    session: ClientSession,
    peername: Any,
) -> None:
    mtype = raw.get("type")
    payload = raw.get("payload")
    if not isinstance(payload, dict):
        await send_error(session, "INVALID_PAYLOAD", "payload must be an object", raw.get("message_id"))
        return

    if mtype == "POLL_CREATE":
        question = payload.get("question")
        choices = payload.get("choices")
        if not isinstance(question, str) or not question.strip():
            await send_error(session, "INVALID_POLL", "question must be a non-empty string", raw.get("message_id"))
            return
        if not isinstance(choices, list) or len(choices) < 1:
            await send_error(session, "INVALID_POLL", "choices must be a non-empty array", raw.get("message_id"))
            return
        if not all(isinstance(c, str) and c.strip() for c in choices):
            await send_error(session, "INVALID_POLL", "each choice must be a non-empty string", raw.get("message_id"))
            return

        poll_id = generate_poll_id()
        async with polls_lock:
            while poll_id in polls:
                poll_id = generate_poll_id()
            polls[poll_id] = {
                "creator": session,
                "question": question.strip(),
                "choices": list(choices),
                "participants": [],
                "results": {str(c).strip(): 0 for c in choices},
                "closed": False,
            }

        session.created_poll_id = poll_id
        resp = build_message("POLL_CREATE_RESPONSE", {"poll_id": poll_id})
        _schedule_reliable_send(session, resp)
        logging.info("Poll %s created from %s", poll_id, peername)

    elif mtype == "POLL_JOIN_REQUEST":
        poll_id = payload.get("poll_id")
        if not isinstance(poll_id, str):
            await send_error(session, "INVALID_JOIN", "poll_id required", raw.get("message_id"))
            return
        poll_id = poll_id.strip().upper()
        join_err: tuple[str, str] | None = None
        question_out: str | None = None
        choices_out: list[str] | None = None
        async with polls_lock:
            poll = polls.get(poll_id)
            if not poll:
                join_err = ("UNKNOWN_POLL", f"No poll with id {poll_id}")
            elif poll["closed"]:
                join_err = ("POLL_CLOSED", "Poll is closed")
            else:
                if session not in poll["participants"]:
                    poll["participants"].append(session)
                question_out = poll["question"]
                choices_out = list(poll["choices"])
        if join_err:
            await send_error(session, join_err[0], join_err[1], raw.get("message_id"))
            return

        session.joined_poll_id = poll_id
        data_msg = build_message(
            "POLL_DATA",
            {
                "poll_id": poll_id,
                "question": question_out or "",
                "choices": choices_out or [],
            },
        )
        _schedule_reliable_send(session, data_msg)
        logging.info("Client %s joined poll %s", peername, poll_id)

    elif mtype == "POLL_RESPONSE":
        poll_id = payload.get("poll_id")
        choice = payload.get("choice")
        if not isinstance(poll_id, str) or not isinstance(choice, str):
            await send_error(session, "INVALID_VOTE", "poll_id and choice required", raw.get("message_id"))
            return
        poll_id = poll_id.strip().upper()
        choice = choice.strip()

        vote_err: tuple[str, str] | None = None
        creator_session: ClientSession | None = None
        skip_quiet = False
        async with polls_lock:
            poll = polls.get(poll_id)
            if not poll:
                vote_err = ("UNKNOWN_POLL", f"No poll with id {poll_id}")
            elif poll["closed"]:
                skip_quiet = True
            elif choice not in poll["results"]:
                vote_err = ("INVALID_CHOICE", f"Choice must be one of: {poll['choices']}")
            elif session is poll["creator"]:
                vote_err = ("INVALID_VOTE", "Poll creator receives votes; use close to end")
            elif poll_id in session.voted_poll_ids:
                skip_quiet = True
            else:
                session.voted_poll_ids.add(poll_id)
                poll["results"][choice] = poll["results"].get(choice, 0) + 1
                creator_session = poll["creator"]

        if vote_err:
            await send_error(session, vote_err[0], vote_err[1], raw.get("message_id"))
            return
        if skip_quiet or creator_session is None:
            return

        forward = build_message(
            "POLL_RESPONSE",
            {"poll_id": poll_id, "choice": choice},
        )
        _schedule_reliable_send(creator_session, forward)
        logging.info("Vote %s for poll %s from %s", choice, poll_id, peername)

    elif mtype == "POLL_CLOSE":
        poll_id = payload.get("poll_id")
        if not isinstance(poll_id, str):
            await send_error(session, "INVALID_CLOSE", "poll_id required", raw.get("message_id"))
            return
        poll_id = poll_id.strip().upper()

        close_err: tuple[str, str] | None = None
        results_payload: dict[str, Any] | None = None
        unique_targets: list[ClientSession] = []
        async with polls_lock:
            poll = polls.get(poll_id)
            if not poll:
                close_err = ("UNKNOWN_POLL", f"No poll with id {poll_id}")
            elif poll["creator"] is not session:
                close_err = ("FORBIDDEN", "Only the poll creator may close")
            elif poll["closed"]:
                pass
            else:
                poll["closed"] = True
                results_payload = {
                    "poll_id": poll_id,
                    "results": dict(poll["results"]),
                }
                targets = [poll["creator"]] + [
                    p for p in poll["participants"] if p is not poll["creator"]
                ]
                seen_ids: set[int] = set()
                for p in targets:
                    sid = id(p)
                    if sid not in seen_ids:
                        seen_ids.add(sid)
                        unique_targets.append(p)
                del polls[poll_id]

        if close_err:
            await send_error(session, close_err[0], close_err[1], raw.get("message_id"))
            return
        if results_payload is None:
            return

        results_msg = build_message("POLL_RESULTS", results_payload)
        for target in unique_targets:
            _schedule_reliable_send(target, results_msg)
        logging.info("Poll %s closed, results broadcast", poll_id)

    else:
        await send_error(
            session,
            "UNKNOWN_TYPE",
            f"Unknown message type: {mtype}",
            raw.get("message_id"),
        )


async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    peername = writer.get_extra_info("peername")
    session = ClientSession(writer)
    logging.info("Client connected from %s", peername)

    buf = b""
    try:
        while True:
            try:
                chunk = await asyncio.wait_for(reader.read(65536), timeout=READ_IDLE_TIMEOUT)
            except asyncio.TimeoutError:
                logging.info("Idle timeout %s", peername)
                break
            if chunk == b"":
                logging.info("Client %s disconnected", peername)
                break
            buf += chunk
            while b"\n" in buf:
                line, buf = buf.split(b"\n", 1)
                if not line.strip():
                    continue
                try:
                    raw = json.loads(line.decode("utf-8"))
                except (json.JSONDecodeError, UnicodeDecodeError):
                    await send_error(session, "MALFORMED_JSON", "Invalid JSON line")
                    continue
                if not isinstance(raw, dict):
                    await send_error(session, "MALFORMED_JSON", "Message must be a JSON object")
                    continue

                mtype = raw.get("type")
                mid = raw.get("message_id")
                if mtype == "ACK":
                    ack_id = raw.get("payload", {}).get("acknowledged_id") if isinstance(raw.get("payload"), dict) else None
                    if isinstance(ack_id, str):
                        session.reliable.on_ack(ack_id)
                    continue

                if not isinstance(mid, str):
                    await send_error(session, "INVALID_MESSAGE", "message_id must be a string")
                    continue

                if mid in session.seen_inbound_ids:
                    ack = build_ack(mid)
                    await session.send_raw(encode_message(ack))
                    continue
                session.seen_inbound_ids.add(mid)
                if len(session.seen_inbound_ids) > MAX_SEEN_IDS:
                    session.seen_inbound_ids.clear()

                await process_message(raw, session, peername)
                ack = build_ack(mid)
                await session.send_raw(encode_message(ack))

    except ConnectionResetError:
        logging.warning("Connection reset from %s", peername)
    except Exception:
        logging.exception("Error handling client %s", peername)
    finally:
        for t in list(session.pending_sends):
            t.cancel()
        session.pending_sends.clear()

        async with polls_lock:
            to_remove: list[str] = []
            for pid, poll in list(polls.items()):
                if poll["creator"] is session:
                    to_remove.append(pid)
                else:
                    poll["participants"] = [p for p in poll["participants"] if p is not session]
            for pid in to_remove:
                polls.pop(pid, None)
                logging.info("Removed poll %s (creator disconnected)", pid)

        writer.close()
        try:
            await writer.wait_closed()
        except Exception:
            pass


def make_listen_socket() -> socket.socket:
    listen_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listen_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listen_sock.bind((TCP_HOST, TCP_PORT))
    listen_sock.listen()
    listen_sock.setblocking(False)
    return listen_sock


async def main() -> None:
    listen_sock = make_listen_socket()
    server = await asyncio.start_server(handle_client, sock=listen_sock)
    logging.info("PPS/1.0 server on %s:%s (socket + asyncio)", TCP_HOST, TCP_PORT)
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logging.info("Server stopped")
