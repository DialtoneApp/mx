#!/usr/bin/env python3
"""
Receive one SMTP message and then exit.

Run locally on the SMTP port:

    sudo python3 mx.py --port 25

For a tunnel, the public side must accept TCP port 25 because MX records
do not include ports. A tunnel address like example.tcp.ngrok.io:12345 is
not enough for normal MX delivery; remote mail servers will connect to
example.tcp.ngrok.io:25.
"""

from __future__ import annotations

import argparse
import asyncio
import datetime as dt
import email.policy
import errno
import re
import signal
import socket
import sys
import uuid
from dataclasses import dataclass, field
from email.parser import BytesParser
from pathlib import Path


DEFAULT_MAX_BYTES = 25 * 1024 * 1024


@dataclass
class MessageState:
    outdir: Path
    stop_after_first: bool
    done: bool = False
    saved_path: Path | None = None
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    async def save_first(
        self, peer: str, mail_from: str, recipients: list[str], data: bytes
    ) -> tuple[bool, Path | None]:
        async with self.lock:
            if self.done and self.stop_after_first:
                return False, self.saved_path

            self.outdir.mkdir(parents=True, exist_ok=True)
            stamp = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%d-%H%M%SZ")
            filename = f"{stamp}-{uuid.uuid4().hex[:8]}.eml"
            path = self.outdir / filename
            path.write_bytes(data)

            parsed = BytesParser(policy=email.policy.default).parsebytes(data)
            subject = parsed.get("subject", "")
            header_from = parsed.get("from", "")
            header_to = parsed.get("to", "")

            print()
            print("Received message")
            print(f"  SMTP peer: {peer}")
            print(f"  MAIL FROM: {mail_from}")
            print(f"  RCPT TO: {', '.join(recipients)}")
            if header_from:
                print(f"  From: {header_from}")
            if header_to:
                print(f"  To: {header_to}")
            if subject:
                print(f"  Subject: {subject}")
            print(f"  Size: {len(data)} bytes")
            print(f"  Saved: {path}")
            print()
            sys.stdout.flush()

            self.done = True
            self.saved_path = path
            return True, path


@dataclass
class Session:
    peer: str
    hostname: str
    max_bytes: int
    state: MessageState
    stop_event: asyncio.Event
    mail_from: str = ""
    recipients: list[str] = field(default_factory=list)


def clean_address(value: str) -> str:
    match = re.search(r"<([^>]*)>", value)
    if match:
        return match.group(1).strip()
    return value.strip()


async def send(writer: asyncio.StreamWriter, line: str) -> None:
    writer.write(f"{line}\r\n".encode("utf-8"))
    await writer.drain()


async def read_line(
    reader: asyncio.StreamReader, timeout: float, max_line_bytes: int = 65536
) -> bytes:
    try:
        line = await asyncio.wait_for(reader.readline(), timeout=timeout)
    except asyncio.TimeoutError as exc:
        raise TimeoutError("timed out waiting for SMTP input") from exc

    if not line:
        raise EOFError
    if len(line) > max_line_bytes:
        raise ValueError("SMTP line is too long")
    return line.rstrip(b"\r\n")


async def read_data(
    reader: asyncio.StreamReader, timeout: float, max_bytes: int
) -> bytes:
    chunks: list[bytes] = []
    total = 0

    while True:
        line = await read_line(reader, timeout)
        if line == b".":
            return b"\r\n".join(chunks) + b"\r\n"

        if line.startswith(b".."):
            line = line[1:]

        total += len(line) + 2
        if total > max_bytes:
            raise OverflowError(f"message exceeded {max_bytes} bytes")
        chunks.append(line)


async def handle_data(
    session: Session, reader: asyncio.StreamReader, writer: asyncio.StreamWriter, timeout: float
) -> bool:
    if not session.mail_from:
        await send(writer, "503 MAIL FROM required before DATA")
        return True
    if not session.recipients:
        await send(writer, "503 RCPT TO required before DATA")
        return True

    await send(writer, "354 End data with <CR><LF>.<CR><LF>")
    try:
        data = await read_data(reader, timeout, session.max_bytes)
    except OverflowError as exc:
        await send(writer, f"552 {exc}")
        return True

    accepted, _path = await session.state.save_first(
        session.peer, session.mail_from, session.recipients, data
    )
    if accepted:
        await send(writer, "250 2.0.0 OK: message accepted")
        if session.state.stop_after_first:
            session.stop_event.set()
            await send(writer, "221 2.0.0 Message received; closing")
            return False
    else:
        await send(writer, "452 4.3.2 Server already received its one message")
        return False

    session.mail_from = ""
    session.recipients.clear()
    return True


async def handle_client(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    *,
    hostname: str,
    max_bytes: int,
    state: MessageState,
    stop_event: asyncio.Event,
    timeout: float,
) -> None:
    peer_info = writer.get_extra_info("peername")
    if isinstance(peer_info, tuple) and len(peer_info) >= 2:
        peer = f"{peer_info[0]}:{peer_info[1]}"
    else:
        peer = "unknown"

    if state.done and state.stop_after_first:
        await send(writer, f"421 {hostname} already received one message")
        writer.close()
        await writer.wait_closed()
        return

    session = Session(
        peer=peer,
        hostname=hostname,
        max_bytes=max_bytes,
        state=state,
        stop_event=stop_event,
    )

    try:
        await send(writer, f"220 {hostname} SimpleMX ready")
        while True:
            try:
                raw_line = await read_line(reader, timeout)
            except EOFError:
                break
            except TimeoutError:
                await send(writer, "421 Timeout waiting for command")
                break
            except ValueError as exc:
                await send(writer, f"500 {exc}")
                continue

            line = raw_line.decode("utf-8", errors="replace")
            command, _, argument = line.partition(" ")
            command = command.upper()
            argument = argument.strip()

            if command == "EHLO":
                await send(writer, f"250-{hostname}")
                await send(writer, f"250 SIZE {max_bytes}")
            elif command == "HELO":
                await send(writer, f"250 {hostname}")
            elif command == "MAIL":
                if not argument.upper().startswith("FROM:"):
                    await send(writer, "501 Syntax: MAIL FROM:<address>")
                    continue
                session.mail_from = clean_address(argument[5:])
                session.recipients.clear()
                await send(writer, "250 2.1.0 OK")
            elif command == "RCPT":
                if not argument.upper().startswith("TO:"):
                    await send(writer, "501 Syntax: RCPT TO:<address>")
                    continue
                recipient = clean_address(argument[3:])
                session.recipients.append(recipient)
                await send(writer, "250 2.1.5 OK")
            elif command == "DATA":
                keep_open = await handle_data(session, reader, writer, timeout)
                if not keep_open:
                    break
            elif command == "RSET":
                session.mail_from = ""
                session.recipients.clear()
                await send(writer, "250 2.0.0 OK")
            elif command == "NOOP":
                await send(writer, "250 2.0.0 OK")
            elif command == "QUIT":
                await send(writer, "221 2.0.0 Bye")
                break
            elif command == "VRFY":
                await send(writer, "252 Cannot VRFY user, but will accept message")
            elif command == "STARTTLS":
                await send(writer, "502 STARTTLS is not supported by this one-shot receiver")
            else:
                await send(writer, "502 Command not implemented")
    except (ConnectionError, BrokenPipeError):
        pass
    finally:
        writer.close()
        try:
            await writer.wait_closed()
        except ConnectionError:
            pass


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Listen for SMTP, save one email as an .eml file, then exit."
    )
    parser.add_argument(
        "--host",
        default="0.0.0.0",
        help="interface to bind; default: 0.0.0.0",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=25,
        help="TCP port to listen on; real MX delivery uses public port 25",
    )
    parser.add_argument(
        "--outdir",
        type=Path,
        default=Path("received"),
        help="directory for received .eml files; default: ./received",
    )
    parser.add_argument(
        "--name",
        default=None,
        help="SMTP hostname to announce; default: local machine hostname",
    )
    parser.add_argument(
        "--max-bytes",
        type=int,
        default=DEFAULT_MAX_BYTES,
        help=f"maximum DATA payload size; default: {DEFAULT_MAX_BYTES}",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=300.0,
        help="seconds to wait for each SMTP command or DATA line; default: 300",
    )
    parser.add_argument(
        "--keep-going",
        action="store_true",
        help="receive more than one message instead of exiting after the first",
    )
    return parser.parse_args()


async def main() -> int:
    args = parse_args()
    hostname = args.name or socket.gethostname() or "localhost"
    stop_event = asyncio.Event()
    state = MessageState(outdir=args.outdir, stop_after_first=not args.keep_going)

    loop = asyncio.get_running_loop()
    for signame in ("SIGINT", "SIGTERM"):
        signum = getattr(signal, signame, None)
        if signum is None:
            continue
        try:
            loop.add_signal_handler(signum, stop_event.set)
        except NotImplementedError:
            pass

    try:
        server = await asyncio.start_server(
            lambda r, w: handle_client(
                r,
                w,
                hostname=hostname,
                max_bytes=args.max_bytes,
                state=state,
                stop_event=stop_event,
                timeout=args.timeout,
            ),
            host=args.host,
            port=args.port,
        )
    except PermissionError:
        print(
            f"Permission denied binding {args.host}:{args.port}. "
            "Use sudo for port 25, or bind a high local port and forward public TCP/25 to it.",
            file=sys.stderr,
        )
        return 1
    except OSError as exc:
        if exc.errno == errno.EADDRINUSE:
            print(f"Port already in use: {args.host}:{args.port}", file=sys.stderr)
            return 1
        raise

    sockets = ", ".join(str(sock.getsockname()) for sock in server.sockets or [])
    print(f"Listening for SMTP on {sockets}")
    print(f"Saving messages to {args.outdir.resolve()}")
    if not args.keep_going:
        print("Will exit after the first accepted email.")
    sys.stdout.flush()

    async with server:
        await stop_event.wait()
        server.close()
        await server.wait_closed()

    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
