"""HTTP-Schicht: feste Pausen, Proxy, Wiederholungen, unterbrechbare Wartezeiten.

Alle Anfragen an Aurena laufen durch HttpClient. Jede Anfrage hat eine Art (KINDS), danach
richten sich die Pause und die Frage, ob sie über den Proxy geht.

Verhalten:
  * Pause: je Art eine feste Mindestpause zwischen zwei Anfragen (kein Lernen, kein Tempo-Auto).
  * Netzwerkfehler und HTTP 5xx: bis zu max_retries Wiederholungen mit wachsender Pause (2, 4, 8, 16 s).
  * Proxy-Ausfall (ProxyError/SSLError beim Verbinden zum Proxy): kein Fehler, sondern steigende
    Pausen (proxy_outage_waits), danach neuer Versuch derselben Anfrage. HTTP 407 = falsche
    Zugangsdaten -> sofort Fehler.
  * HTTP 429: erst eine kurze Bestätigungs-Anfrage (bei Proxy bis zu 3-mal, je neuer Tunnel),
    dann Pause bis Retry-After, höchstens rate_limit_max_waits Sperren, danach Fehler.
  * HTTP 403: mit Proxy bis zu 3 Wiederholungen über einen neuen Tunnel, ohne Proxy sofort Fehler.
    Ausnahme Bilder: dort heißt 403/404 "nicht (mehr) abrufbar" und wird dem Aufrufer gemeldet.
  * Alle Wartezeiten sind per SIGTERM unterbrechbar (STOP -> Stopped).
"""
import json
import logging
import os
import signal
import threading
import time
from dataclasses import dataclass
from urllib.parse import quote, urlsplit, urlunsplit

import requests

from aurena_config import KINDS

log = logging.getLogger("aurena")

STOP = threading.Event()


class Stopped(BaseException):
    """Stopp angefordert (SIGTERM). BaseException, damit kein `except Exception` es verschluckt."""


class HttpError(Exception):
    def __init__(self, status, url, msg=None):
        self.status, self.url = status, url
        super().__init__(f"HTTP {status}: {msg or 'Fehler'} ({url})" if status else f"{msg} ({url})")


class TooLarge(ValueError):
    pass


@dataclass
class Resp:
    status: int
    headers: dict
    content: bytes

    @property
    def text(self):
        return self.content.decode("utf-8", "replace")

    def json(self):
        return json.loads(self.content)


# ------------------------------------------------------------ Stopp und Pausen
def sleep(seconds):
    """Unterbrechbares sleep: wirft Stopped, sobald STOP gesetzt wird."""
    if STOP.is_set():
        raise Stopped()
    if seconds > 0 and STOP.wait(seconds):
        raise Stopped()


def install_signal_handlers():
    def handler(signum, frame):
        log.warning("Signal %s: stoppe nach der aktuellen Aktion", signum)
        STOP.set()
    signal.signal(signal.SIGTERM, handler)
    signal.signal(signal.SIGINT, handler)


def start_heartbeat(path, interval=30):
    """Berührt regelmäßig eine Datei; der Docker-Healthcheck prüft ihr Alter."""
    def loop():
        while True:
            try:
                os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
                with open(path, "a"):
                    pass
                os.utime(path, None)
            except OSError:
                pass
            if STOP.wait(interval):
                return
    t = threading.Thread(target=loop, name="heartbeat", daemon=True)
    t.start()
    return t


class RateLimiter:
    """Feste Mindestpause zwischen zwei Anfragen derselben Art."""

    def __init__(self, delay):
        self.delay, self._last, self._lock = delay, None, threading.Lock()

    def wait(self):
        with self._lock:
            if self._last is not None:
                sleep(self._last + self.delay - time.monotonic())
            elif STOP.is_set():
                raise Stopped()
            self._last = time.monotonic()


# ------------------------------------------------------------------- Proxy
def proxy_password(cfg):
    if cfg.get("proxy_password"):
        return cfg["proxy_password"]
    pfad = cfg.get("proxy_password_file")
    if pfad and os.path.exists(pfad):
        try:
            with open(pfad, encoding="utf-8") as f:
                return f.read().strip()
        except PermissionError:
            raise RuntimeError(
                f"{pfad} nicht lesbar (Container läuft als uid 10001). Auf dem Host: "
                "chmod 644 secrets/proxy_password.txt  und  docker compose up -d --force-recreate") from None
    return ""


def _tls_verify(cfg):
    """Wert für requests' verify bei Anfragen über den Proxy: CA-Datei, True oder False."""
    if not cfg.get("proxy_verify_tls", True):
        import urllib3
        urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
        return False
    return cfg.get("proxy_ca_file") or True


def build_proxy_url(cfg):
    """Gibt (volle URL mit Zugangsdaten, URL fürs Log mit ***) zurück."""
    teile = urlsplit(cfg["proxy_url"])
    host = teile.hostname or ""
    if ":" in host:
        host = f"[{host}]"
    hostport = host + (f":{teile.port}" if teile.port else "")
    user = cfg.get("proxy_user") or teile.username
    pw = proxy_password(cfg) if cfg.get("proxy_user") else (teile.password or "")
    if user:
        auth = quote(user, safe="") + (":" + quote(pw, safe="") if pw else "")
        gezeigt = quote(user, safe="") + (":***" if pw else "")
        return (urlunsplit((teile.scheme, f"{auth}@{hostport}", teile.path, "", "")),
                urlunsplit((teile.scheme, f"{gezeigt}@{hostport}", teile.path, "", "")))
    url = urlunsplit((teile.scheme, hostport, teile.path, "", ""))
    return url, url


# ------------------------------------------------------------------ Client
class HttpClient:
    def __init__(self, cfg):
        self.cfg = cfg
        self.timeout = cfg["request_timeout_seconds"]
        verzoegerung = {"overview": cfg["request_delay_seconds"], "list": cfg["request_delay_seconds"],
                        "bids": cfg["request_delay_seconds"],
                        "detail": cfg["head_delay_detail_seconds"],
                        "images": cfg["head_delay_images_seconds"]}
        self._limiter = {k: RateLimiter(verzoegerung[k]) for k in KINDS}
        self._direct = None
        self._proxied = None
        self._proxy_url = self._proxy_log = None
        if cfg["proxy_enabled"]:
            self._proxy_url, self._proxy_log = build_proxy_url(cfg)
            log.info("Proxy aktiv: %s, für: %s, neuer Tunnel je Anfrage: %s", self._proxy_log,
                     ", ".join(cfg["proxy_use_for"]),
                     "ja" if cfg["proxy_new_connection_per_request"] else "nein")

    # --- Verbindungen
    def uses_proxy(self, kind):
        return bool(self._proxy_url) and kind in self.cfg["proxy_use_for"]

    def _session(self, use_proxy):
        """(Session, gehört nur dieser Anfrage). Bei neuem Tunnel je Anfrage eine frische Session."""
        if use_proxy and self.cfg["proxy_new_connection_per_request"]:
            return requests.Session(), True
        if use_proxy:
            if self._proxied is None:
                self._proxied = requests.Session()
            return self._proxied, False
        if self._direct is None:
            self._direct = requests.Session()
        return self._direct, False

    def reconnect(self):
        """Neuen Tunnel (= bei Rotator meist neue IP) für die nächste Anfrage erzwingen."""
        if self._proxied is not None:
            self._proxied.close()
            self._proxied = None

    def close(self):
        for s in (self._direct, self._proxied):
            if s is not None:
                s.close()
        self._direct = self._proxied = None

    # --- einzelne Anfrage (ein Versuch)
    def _send(self, use_proxy, method, url, headers, json_body, max_bytes):
        sess, eigene = self._session(use_proxy)
        try:
            kw = {"headers": dict(headers or {}), "timeout": self.timeout, "stream": True}
            if json_body is not None:
                kw["json"] = json_body
            if use_proxy:
                kw["proxies"] = {"http": self._proxy_url, "https": self._proxy_url}
                kw["verify"] = _tls_verify(self.cfg)
                if self.cfg["proxy_new_connection_per_request"]:
                    kw["headers"]["Connection"] = "close"
            r = sess.request(method, url, **kw)
            try:
                puffer = bytearray()
                for chunk in r.iter_content(65536):
                    puffer += chunk
                    if max_bytes and len(puffer) > max_bytes:
                        raise TooLarge(f"Antwort größer als {max_bytes} Bytes")
                return Resp(r.status_code, dict(r.headers), bytes(puffer))
            finally:
                r.close()
        finally:
            if eigene:
                sess.close()

    # --- Anfrage mit allen Wiederholungsregeln
    def request(self, kind, method, url, *, headers=None, json_body=None, max_bytes=None,
                tolerant=False):
        """tolerant=True: HTTP 4xx (außer 429) wird als Antwort zurückgegeben statt als Fehler."""
        cfg = self.cfg
        use_proxy = self.uses_proxy(kind)
        netz = outage = sperren = bestaetigung = verboten = zertifikat = 0
        while True:
            self._limiter[kind].wait()
            try:
                resp = self._send(use_proxy, method, url, headers, json_body, max_bytes)
            except TooLarge:
                raise
            except requests.exceptions.RequestException as e:
                if use_proxy and isinstance(e, (requests.exceptions.ProxyError,
                                                requests.exceptions.SSLError)):
                    if "407" in str(e):
                        raise HttpError(407, url, "Proxy-Zugangsdaten falsch") from e
                    if cfg["proxy_cert_retries"] and "CERTIFICATE_VERIFY_FAILED" in str(e):
                        # Nur mit proxy_cert_retries > 0 (Standard 0 = wie Willhaben: Proxy-Ausfall mit steigenden
                        # Pausen). Der Proxy (oder ein Upstream) tauscht das Zertifikat aus. Bei einem Rotator
                        # trifft das nur einen Teil der Knoten: ein paar Versuche über neue Tunnel,
                        # danach klarer Fehler statt endlosem Warten.
                        zertifikat += 1
                        if zertifikat > cfg["proxy_cert_retries"]:
                            raise HttpError(0, url, "Zertifikat über den Proxy nicht vertrauenswürdig. "
                                            "proxy_ca_file (CA des Proxys) oder proxy_verify_tls=false setzen; "
                                            "Details: python certcheck.py") from e
                        log.warning("Zertifikatsfehler über den Proxy, neuer Tunnel (Versuch %d/%d)",
                                    zertifikat, cfg["proxy_cert_retries"])
                        self.reconnect()
                        sleep(1)
                        continue
                    outage += 1
                    grenze = cfg["proxy_outage_max_waits"]
                    if grenze and outage > grenze:
                        raise HttpError(0, url, f"Proxy dauerhaft nicht erreichbar ({type(e).__name__})") from e
                    waits = cfg["proxy_outage_waits"] or [60]
                    pause = waits[min(outage - 1, len(waits) - 1)]
                    log.warning("Proxy nicht erreichbar (%s), Pause %s s (Versuch %d)",
                                type(e).__name__, pause, outage)
                    self.reconnect()
                    sleep(pause)
                    continue
                netz += 1
                if netz > cfg["max_retries"]:
                    raise HttpError(0, url, f"Netzwerkfehler: {type(e).__name__}: {e}") from e
                pause = 2 ** netz
                log.warning("Netzwerkfehler (%s), Wiederholung %d/%d in %d s",
                            type(e).__name__, netz, cfg["max_retries"], pause)
                if use_proxy:
                    self.reconnect()
                sleep(pause)
                continue

            outage = 0
            status = resp.status
            if status == 429:
                if bestaetigung < (3 if use_proxy else 1):
                    bestaetigung += 1
                    log.warning("HTTP 429, Bestätigungs-Anfrage %d nach 5 s", bestaetigung)
                    if use_proxy and cfg["proxy_reconnect_on_block"]:
                        self.reconnect()
                    sleep(5)
                    continue
                sperren += 1
                if sperren > cfg["rate_limit_max_waits"]:
                    raise HttpError(429, url, "dauerhaft gesperrt")
                pause = _retry_after(resp, cfg)
                log.warning("HTTP 429 (Sperre %d/%d), Pause %d s", sperren,
                            cfg["rate_limit_max_waits"], pause)
                if use_proxy and cfg["proxy_reconnect_on_block"]:
                    self.reconnect()
                bestaetigung = 0
                sleep(pause)
                continue
            if status == 403 and not tolerant:
                if use_proxy and verboten < 3:
                    verboten += 1
                    log.warning("HTTP 403 über Proxy, Wiederholung %d/3 mit neuem Tunnel", verboten)
                    if cfg["proxy_reconnect_on_block"]:
                        self.reconnect()
                    sleep(2)
                    continue
                raise HttpError(403, url, "abgelehnt (IP blockiert?)")
            if status in (500, 502, 503, 504):
                netz += 1
                if netz > cfg["max_retries"]:
                    raise HttpError(status, url, "Serverfehler")
                pause = 2 ** netz
                log.warning("HTTP %d, Wiederholung %d/%d in %d s", status, netz, cfg["max_retries"], pause)
                sleep(pause)
                continue
            if 200 <= status < 300 or (tolerant and status < 500):
                return resp
            raise HttpError(status, url)

    # --- Kurzformen
    def get_text(self, kind, url, headers=None):
        return self.request(kind, "GET", url, headers=headers).text

    def post_json(self, kind, url, body, headers=None):
        return self.request(kind, "POST", url, headers=headers, json_body=body).json()

    def download(self, kind, url, max_bytes, headers=None):
        """Datei laden. 4xx (außer 429) kommt als Resp zurück, der Aufrufer entscheidet."""
        return self.request(kind, "GET", url, headers=headers, max_bytes=max_bytes, tolerant=True)


def _retry_after(resp, cfg):
    wert = {k.lower(): v for k, v in resp.headers.items()}.get("retry-after", "")
    try:
        sekunden = int(wert)
    except ValueError:
        sekunden = cfg["rate_limit_default_wait_seconds"]
    return max(1, min(sekunden, cfg["rate_limit_max_wait_seconds"]))


def probe(cfg, url, via_proxy):
    """Ein einzelner Versuch ohne Wiederholungen, für `proxytest`. Gibt (Status, Text) zurück."""
    sess = requests.Session()
    try:
        kw = {"timeout": cfg["request_timeout_seconds"]}
        if via_proxy:
            voll, _ = build_proxy_url(cfg)
            kw["proxies"] = {"http": voll, "https": voll}
            kw["verify"] = _tls_verify(cfg)
        r = sess.get(url, **kw)
        return r.status_code, r.text[:120].strip()
    finally:
        sess.close()
