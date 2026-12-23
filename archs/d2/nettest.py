"""Serverless reachability probe for the D2 path (run by archs/d2/nettest.sh as a serverless job).

For the NCC private-endpoint domain it checks, in order:
  1. DNS resolution,
  2. TCP connect to 1433 (x3, timed),
  3. a TDS PRELOGIN exchange (proves bytes flow both ways through NLB + Mesh + tunnel),
  4. a TLS handshake carried in TDS PRELOGIN packets, as the SQL Server JDBC/ODBC
     drivers do with encrypt=true (proves large packets, e.g. the certificate, get through).
No login is attempted. Prints one line: NETTEST {json}.
"""

import json
import socket
import ssl
import struct
import sys
import time

HOST = sys.argv[1] if len(sys.argv) > 1 else "sqlserver.onprem.sqllb-bench.internal"
PORT = 1433


def tds_packet(ptype: int, payload: bytes) -> bytes:
    return struct.pack(">BBHHBB", ptype, 0x01, 8 + len(payload), 0, 1, 0) + payload


def recv_exact(sock: socket.socket, n: int) -> bytes:
    buf = b""
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise ConnectionError(f"closed after {len(buf)}/{n} bytes")
        buf += chunk
    return buf


def recv_tds(sock: socket.socket) -> tuple[int, bytes]:
    hdr = recv_exact(sock, 8)
    ptype, _status, length = struct.unpack(">BBH", hdr[:4])
    return ptype, recv_exact(sock, length - 8)


def prelogin_payload() -> bytes:
    # Options: VERSION(0), ENCRYPTION(1) = ENCRYPT_ON, terminator.
    version = struct.pack(">IH", 0x0F000000, 0)
    encryption = b"\x01"
    opts_len = 2 * 5 + 1
    header = struct.pack(">BHH", 0, opts_len, len(version))
    header += struct.pack(">BHH", 1, opts_len + len(version), len(encryption)) + b"\xff"
    return header + version + encryption


def tls_over_tds(sock: socket.socket) -> dict:
    ctx = ssl.create_default_context()
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE  # trustServerCertificate=true, as the UC connection
    incoming, outgoing = ssl.MemoryBIO(), ssl.MemoryBIO()
    tls = ctx.wrap_bio(incoming, outgoing, server_hostname=HOST)
    received = 0
    t = time.time()
    while True:
        try:
            tls.do_handshake()
            break
        except ssl.SSLWantReadError:
            out = outgoing.read()
            if out:
                sock.sendall(tds_packet(0x12, out))
            _, payload = recv_tds(sock)
            received += len(payload)
            incoming.write(payload)
    out = outgoing.read()
    if out:
        sock.sendall(tds_packet(0x12, out))
    return {
        "ok": True,
        "ms": round((time.time() - t) * 1000, 1),
        "tls": tls.version(),
        "server_bytes": received,
    }


out = {"host": HOST, "utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
try:
    out["resolved"] = sorted(
        {i[4][0] for i in socket.getaddrinfo(HOST, PORT, proto=socket.IPPROTO_TCP)}
    )
except OSError as exc:
    out["resolve_error"] = repr(exc)
tcp = []
for _ in range(3):
    t = time.time()
    try:
        socket.create_connection((HOST, PORT), timeout=15).close()
        tcp.append({"ok": True, "connect_ms": round((time.time() - t) * 1000, 1)})
    except OSError as exc:
        tcp.append(
            {"ok": False, "err": repr(exc), "ms": round((time.time() - t) * 1000, 1)}
        )
    time.sleep(1)
out["tcp"] = tcp
try:
    with socket.create_connection((HOST, PORT), timeout=20) as s:
        s.settimeout(20)
        t = time.time()
        s.sendall(tds_packet(0x12, prelogin_payload()))
        ptype, payload = recv_tds(s)
        out["prelogin"] = {
            "ok": ptype == 0x04,
            "ms": round((time.time() - t) * 1000, 1),
            "bytes": len(payload),
        }
        try:
            out["tls"] = tls_over_tds(s)
        except (OSError, ssl.SSLError, ConnectionError) as exc:
            out["tls"] = {"ok": False, "err": repr(exc)}
except (OSError, ConnectionError) as exc:
    out["prelogin"] = {"ok": False, "err": repr(exc)}
print("NETTEST " + json.dumps(out))
