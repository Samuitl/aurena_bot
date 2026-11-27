"""Zeigt, welches Zertifikat aurena.at direkt und über den Proxy (CONNECT-Tunnel) ausliefert.
  python certcheck.py [host]"""
import base64, os, socket, ssl, sys, tempfile
from urllib.parse import urlsplit
from aurena_config import load_config
from aurena_http import proxy_password

def beschreibe(der):
    pem = ssl.DER_cert_to_PEM_cert(der)
    with tempfile.NamedTemporaryFile("w", suffix=".pem", delete=False) as f:
        f.write(pem)
    try:
        c = ssl._ssl._test_decode_cert(f.name)
    finally:
        os.unlink(f.name)
    fl = lambda t: ", ".join("=".join(x) for r in t for x in r)
    return f"Aussteller: {fl(c['issuer'])}\n  Subjekt:    {fl(c['subject'])}\n  gültig bis: {c['notAfter']}"

def hole(sock, host):
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    with ctx.wrap_socket(sock, server_hostname=host) as s:
        return s.getpeercert(True)

def main():
    host = sys.argv[1] if len(sys.argv) > 1 else "aurena.at"
    cfg = load_config()
    print(f"direkt zu {host}:\n  " + beschreibe(hole(socket.create_connection((host, 443), 15), host)))
    if not cfg["proxy_enabled"]:
        return
    p = urlsplit(cfg["proxy_url"])
    sock = socket.create_connection((p.hostname, p.port or 8080), 15)
    auth = ""
    if cfg["proxy_user"]:
        tok = base64.b64encode(f"{cfg['proxy_user']}:{proxy_password(cfg)}".encode()).decode()
        auth = f"Proxy-Authorization: Basic {tok}\r\n"
    sock.sendall(f"CONNECT {host}:443 HTTP/1.1\r\nHost: {host}:443\r\n{auth}\r\n".encode())
    antwort = b""
    while b"\r\n\r\n" not in antwort:
        antwort += sock.recv(4096)
    print(f"\nProxy-Antwort auf CONNECT: {antwort.split(b'\\r\\n')[0].decode()}")
    print(f"über Proxy zu {host}:\n  " + beschreibe(hole(sock, host)))

main()
