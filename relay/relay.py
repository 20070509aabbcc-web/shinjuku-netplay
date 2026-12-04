#!/usr/bin/env python3
"""Shinjuku Showdown netplay relay.

Pairs two TCP peers by room code and pipes raw bytes between them.
The game's lockstep protocol runs unchanged on top of the pipe.

Protocol (line-based, only before pairing):
  peer -> relay : "PING\n"                      -> relay replies "PONG\n"
  peer -> relay : "SHINJUKU/1 <CODE> <H|C>\n"   -> waits for the opposite role
                                                   with the same CODE, then the
                                                   relay sends "PAIRED\n" to both
                                                   and splices the connections.
A waiting peer expires after PAIR_TIMEOUT seconds ("ERR timeout").
A second peer with the same code+role replaces the stale waiting one.

Usage: python3 relay.py [port]   (default 42069)
"""
import socket
import sys
import threading
import time

PORT = int(sys.argv[1]) if len(sys.argv) > 1 else 42069
PAIR_TIMEOUT = 240.0

waiting = {}  # code -> (conn, flag, since)
lock = threading.Lock()


def log(msg):
    print("[%s] %s" % (time.strftime("%Y-%m-%d %H:%M:%S"), msg), flush=True)


def read_line(conn, buf):
    """Return (line_bytes_without_newline, rest_buf) or (None, buf) on EOF."""
    while b"\n" not in buf:
        chunk = conn.recv(4096)
        if not chunk:
            return None, buf
        buf += chunk
        if len(buf) > 512:
            raise ValueError("line too long")
    line, rest = buf.split(b"\n", 1)
    return line, rest


def pump(src, dst, tag):
    try:
        while True:
            data = src.recv(65536)
            if not data:
                break
            dst.sendall(data)
    except OSError:
        pass
    finally:
        for s in (src, dst):
            try:
                s.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                s.close()
            except OSError:
                pass


def handle(conn, addr):
    peer = "%s:%d" % addr
    buf = b""
    try:
        conn.settimeout(30)
        code = None
        flag = None
        while True:
            line, buf = read_line(conn, buf)
            if line is None:
                return
            parts = line.decode("utf-8", "replace").strip().split()
            if parts == ["PING"]:
                conn.sendall(b"PONG\n")
                continue
            if (
                len(parts) == 3
                and parts[0] == "SHINJUKU/1"
                and parts[2] in ("H", "C")
                and parts[1].isalnum()
                and 1 <= len(parts[1]) <= 8
            ):
                code, flag = parts[1], parts[2]
                break
            conn.sendall(b"ERR bad-hello\n")
            return
        partner = None
        with lock:
            old = waiting.pop(code, None)
            if old is not None and old[1] != flag:
                partner = old[0]
            else:
                if old is not None:
                    # same role re-registered: drop the stale waiter
                    try:
                        old[0].close()
                    except OSError:
                        pass
                    log("replaced stale waiter code=%s flag=%s" % (code, flag))
                waiting[code] = (conn, flag, time.time())
        if partner is None:
            log("waiting code=%s flag=%s from %s" % (code, flag, peer))
            return  # reaper or the pairing peer's thread takes over from here
        # We are the second peer: pair us with the waiter.
        with lock:
            waiting.pop(code, None)
        log("paired code=%s (%s <-> %s)" % (code, peer, "waiter"))
        try:
            partner.sendall(b"PAIRED\n")
            conn.sendall(b"PAIRED\n")
        except OSError:
            return
        conn.settimeout(None)
        partner.settimeout(None)
        t = threading.Thread(target=pump, args=(partner, conn, "a"), daemon=True)
        t.start()
        pump(conn, partner, "b")
        log("closed code=%s" % code)
    except (OSError, ValueError) as exc:
        log("drop %s (%s)" % (peer, exc))
        try:
            conn.close()
        except OSError:
            pass


def reap():
    while True:
        time.sleep(10)
        now = time.time()
        with lock:
            stale = [c for c, v in waiting.items() if now - v[2] > PAIR_TIMEOUT]
            for c in stale:
                conn = waiting.pop(c)[0]
                try:
                    conn.sendall(b"ERR timeout\n")
                except OSError:
                    pass
                try:
                    conn.close()
                except OSError:
                    pass
                log("expired code=%s" % c)


def main():
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("0.0.0.0", PORT))
    srv.listen(64)
    threading.Thread(target=reap, daemon=True).start()
    log("relay listening on 0.0.0.0:%d" % PORT)
    while True:
        conn, addr = srv.accept()
        conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        threading.Thread(target=handle, args=(conn, addr), daemon=True).start()


if __name__ == "__main__":
    main()
