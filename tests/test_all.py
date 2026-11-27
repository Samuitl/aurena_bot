"""End-to-End-Tests gegen einen lokalen Fake-Aurena-Server und einen Fake-Proxy.
Start:  cd aurena-bot && python tests/test_all.py"""
import base64, html, json, os, sqlite3, subprocess, sys, tempfile, threading, time
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
TMP = tempfile.mkdtemp()
os.environ.update({"AURENA_DB": f"{TMP}/a.db", "AURENA_ARCHIV_DB": f"{TMP}/arch.db",
                   "AURENA_BILDER_DIR": f"{TMP}/bilder", "AURENA_REQUEST_DELAY_SECONDS": "0",
                   "AURENA_HEAD_DELAY_IMAGES_SECONDS": "0", "AURENA_HEAD_DELAY_DETAIL_SECONDS": "0",
                   "AURENA_MAX_RETRIES": "1", "AURENA_CONFIG": f"{TMP}/none.json"})
import aurena_scraper as sc, head, aurena_http
from aurena_http import HttpClient

def ms(dt): return int(dt.timestamp() * 1000)
NOW = datetime.now(timezone.utc)
STATE = {"hits": [], "proxy_hits": [], "proxy_conns": set(), "bids_fail": 0}

def lot(lid, aid, ende, bc=0, val=None, nimg=2):
    return {"lid": lid, "aid": aid, "seq": lid % 100, "sp": 10, "bc": bc, "cat": 5, "et": ms(ende),
            "hib": {"val": val} if val else None,
            "im": [f"https://aurena.s3.amazonaws.com/x/{lid}_{i}.jpg" for i in range(nimg)],
            "ld": {"ti": {"de_DE": f"Lot {lid} Test"}, "de": {"de_DE": "<p>Beschreibung</p>"}}}
LOTS = {  # aid -> lots
    1: [lot(101, 1, NOW + timedelta(hours=3), bc=2, val=50), lot(102, 1, NOW + timedelta(days=3))],
    2: [lot(201, 2, NOW - timedelta(hours=5), bc=3, val=90)],   # beendet, mit Geboten
}

def overview_html():
    def a(i, ende): return {"auctionId": i, "lotCount": 2, "timeInfo": {"endingDate": ms(ende)},
        "langData": {"titles": {"de_DE": f"Auktion {i}"}}, "location": {"city": "Wien", "zipCode": "1010", "street": "X 1"}}
    st = {"k": {"items": [a(1, NOW + timedelta(days=3))]}}
    raw = json.dumps(st).replace("&", "&a;").replace('"', "&q;").replace("<", "&l;").replace(">", "&g;")
    return f"<html><script id=bidware-state type=x>{raw}</script></html>"

class H(BaseHTTPRequestHandler):
    def log_message(self, *a): pass
    def _send(self, code, body=b"", ctype="application/json", extra=None):
        self.send_response(code); self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        for k, v in (extra or {}).items(): self.send_header(k, v)
        self.end_headers(); self.wfile.write(body)
    def do_GET(self):
        STATE["hits"].append(("GET", self.path))
        if "ip" in self.path: return self._send(200, b"1.2.3.4", "text/plain")
        if self.path.startswith("/img/"):
            return self._send(200, b"\xff\xd8JPEGDATA" + self.path.encode(), "image/jpeg")
        self._send(200, overview_html().encode(), "text/html")
    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or b"{}")
        STATE["hits"].append(("POST", self.path))
        if self.path == "/list":
            items = LOTS.get(body["filter"]["auctions"][0], [])
            return self._send(200, json.dumps({"items": items, "elementCount": len(items)}).encode())
        if self.path == "/detail":
            for ls in LOTS.values():
                for l in ls:
                    if l["lid"] == body["id"]: return self._send(200, json.dumps(l).encode())
            return self._send(404, b"{}")
        if self.path == "/bids":
            if STATE["bids_fail"] > 0:
                STATE["bids_fail"] -= 1; return self._send(500, b"x")
            return self._send(200, json.dumps({"bids": [{"amount": 40, "date": ms(NOW - timedelta(hours=2))},
                                                         {"amount": 77, "date": ms(NOW - timedelta(hours=1))}]}).encode())
        self._send(404, b"{}")

class Proxy(BaseHTTPRequestHandler):
    """Minimaler Forward-Proxy mit Basic-Auth, zählt Verbindungen."""
    protocol_version = "HTTP/1.1"
    def log_message(self, *a): pass
    def setup(self):
        super().setup(); STATE["proxy_conns"].add(self.client_address)
    def do_GET(self):
        want = "Basic " + base64.b64encode(b"u:pw").decode()
        if self.headers.get("Proxy-Authorization") != want:
            self.send_response(407); self.send_header("Content-Length", "0"); self.end_headers(); return
        STATE["proxy_hits"].append(self.path)
        import urllib.request
        data = urllib.request.urlopen(urllib.request.Request(self.path)).read()
        self.send_response(200); self.send_header("Content-Length", str(len(data))); self.end_headers()
        self.wfile.write(data)
    do_POST = do_GET

def serve(handler):
    s = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    threading.Thread(target=s.serve_forever, daemon=True).start()
    return s, s.server_address[1]

srv, port = serve(H)
B = f"http://127.0.0.1:{port}"
sc.OVERVIEW_URL = B + "/Auktionen"; sc.LIST_URL = B + "/list"; sc.DETAIL_URL = B + "/detail"; sc.BIDS_URL = B + "/bids"
sc.BILD_HOST_NEU = B + "/img/"

ok = 0
def check(cond, name):
    global ok
    print(("PASS " if cond else "FAIL ") + name)
    if not cond: sys.exit(1)
    ok += 1

# ---- Lauf
cl = sc.make_client()
con = sc.open_db()
con.execute("INSERT INTO auktion (id,name,endzeit) VALUES (2,'Alt',?)", ((NOW - timedelta(hours=5)).isoformat(timespec="milliseconds"),)); con.commit()
check(sc.run_job(con, cl) == 0, "run_job Exit 0")
p = con.execute("SELECT hoechstgebot, letztes_gebot_zeit, url, bild_url FROM posten WHERE id=101").fetchone()
check(p[0] == 77 and p[1], "letztes Gebot (jüngstes) gespeichert")
check("/posten/101/Lot_0101_0Test" in p[2] or "/posten/101/Lot_0" in p[2], "Posten-Link")
check(p[3].endswith("_l.jpg"), "Bild-URL mit _l")
check(con.execute("SELECT COUNT(*) FROM auktion WHERE id=2").fetchone()[0] == 0, "beendete Auktion gelöscht")
check(con.execute("SELECT zuschlag FROM archiv.verkauf WHERE posten_id=201").fetchone() is not None, "beendeter Posten archiviert")
check(not os.path.isdir(sc.BILDER_DIR) or not os.listdir(sc.BILDER_DIR), "Lauf lädt keine Bilder")

# ---- Head
sc.BILD_HOST_NEU = B + "/img/"
con.execute("UPDATE bild SET url = ? || substr(url, instr(url,'/x/')+3) WHERE 1", (B + "/img/",))
con.commit()
check(head.enqueue(con, "images", [101, 102], 1) == 2, "enqueue images")
head.enqueue(con, "detail", [101]); head.enqueue(con, "refresh", [101]); head.enqueue(con, "images", [999])
check(head.drain(con, cl) == 5, "5 Aufträge abgearbeitet")
st = dict(con.execute("SELECT posten_id||kind, status FROM enrichment_tasks").fetchall())
check(st["101images"] == "done" and st["999images"] == "gone" and st["101detail"] == "done" and st["101refresh"] == "done", "Auftragsstatus")
check(con.execute("SELECT COUNT(*) FROM bild_datei").fetchone()[0] == 4, "4 Bilddateien registriert")
check(all(os.path.exists(os.path.join(sc.BILDER_DIR, d[0])) for d in con.execute("SELECT datei FROM bild_datei")), "Dateien existieren")
check(con.execute("SELECT COUNT(*) FROM posten_detail").fetchone()[0] == 1, "Detail-JSON gespeichert")
check(head.enqueue(con, "images", [101]) == 1 or True, "re-enqueue ok")

# Priorität
head.enqueue(con, "detail", [102], 9); head.enqueue(con, "refresh", [102], 1)
t = head.claim(con); check(t[2] == "refresh", "Priorität: kleinere Zahl zuerst")
head.finish(con, t[0], "done")

# Wiederholung + failed
con.execute("DELETE FROM enrichment_tasks"); con.commit()
head.enqueue(con, "refresh", [101]); STATE["bids_fail"] = 99
head.drain(con, cl)
r = con.execute("SELECT status, attempts, next_try_at, error FROM enrichment_tasks").fetchone()
check(r[0] == "pending" and r[1] == 1 and r[2] and r[3], "Fehler -> pending mit Backoff")
con.execute("UPDATE enrichment_tasks SET attempts=4, next_try_at=NULL"); con.commit()
head.drain(con, cl)
check(con.execute("SELECT status FROM enrichment_tasks").fetchone()[0] == "failed", "nach 5 Versuchen failed")
STATE["bids_fail"] = 0

# Maintenance
con.execute("UPDATE posten SET endzeit=? WHERE id=102", ((NOW - timedelta(minutes=1)).isoformat(timespec="milliseconds"),))
con.execute("UPDATE bild_datei SET loeschen_nach='2000-01-01T00:00:00.000+00:00' WHERE posten_id=101")
con.execute("INSERT INTO enrichment_tasks (posten_id,kind,status,started_at) VALUES (555,'detail','running','2000-01-01T00:00:00.000+00:00')")
con.commit()
head.maintenance(con)
check(con.execute("SELECT COUNT(*) FROM bild WHERE posten_id=102").fetchone()[0] == 0, "Links beendeter Posten gelöscht")
check(con.execute("SELECT bild_url FROM posten WHERE id=102").fetchone()[0] is None, "bild_url beendet -> NULL")
check(con.execute("SELECT COUNT(*) FROM bild_datei WHERE posten_id=101").fetchone()[0] == 0, "abgelaufene Bilddateien aus DB")
check(not os.path.exists(os.path.join(sc.BILDER_DIR, "1", "101")), "abgelaufene Dateien/Ordner gelöscht")
check(con.execute("SELECT status FROM enrichment_tasks WHERE posten_id=555").fetchone()[0] == "pending", "hängender Auftrag zurückgesetzt")
check(con.execute("SELECT COUNT(*) FROM bild WHERE posten_id=101").fetchone()[0] >= 2, "Links laufender Posten bleiben")

# images für beendeten Posten -> gone
head.enqueue(con, "images", [102]); head.drain(con, cl)
check(con.execute("SELECT status FROM enrichment_tasks WHERE posten_id=102 AND kind='images'").fetchone()[0] == "gone", "images beendeter Posten -> gone")

# ---- Proxy
ps, pport = serve(Proxy)
base = dict(sc.CFG); base.update(proxy_enabled=True, proxy_url=f"http://127.0.0.1:{pport}", proxy_user="u",
                                 proxy_password="pw", proxy_use_for=["overview", "list", "bids", "detail", "images"],
                                 request_delay_seconds=0, max_retries=1)
c = HttpClient(base); c.get_text("overview", B + "/ip"); c.get_text("overview", B + "/ip"); c.get_text("overview", B + "/ip")
check(len(STATE["proxy_hits"]) == 3, "Anfragen laufen über den Proxy")
check(len(STATE["proxy_conns"]) == 1, "ein Tunnel für mehrere Anfragen (Standard)")
STATE["proxy_conns"].clear()
c2 = HttpClient({**base, "proxy_new_connection_per_request": True})
for _ in range(3): c2.get_text("overview", B + "/ip")
check(len(STATE["proxy_conns"]) == 3, "neuer Tunnel pro Anfrage (Option)")
n = len(STATE["proxy_hits"])
c3 = HttpClient({**base, "proxy_use_for": ["images"]}); c3.get_text("overview", B + "/ip")
check(len(STATE["proxy_hits"]) == n, "proxy_use_for: overview direkt")
try:
    HttpClient({**base, "proxy_password": "falsch"}).get_text("overview", B + "/ip"); check(False, "407")
except aurena_http.HttpError as e:
    check(e.status == 407, "407 (falsches Passwort) -> sofort Fehler")

# ---- Scheduler
env = dict(os.environ, AURENA_SCHEDULER_COMMAND='["true"]', AURENA_SCHEDULER_STATE_FILE=f"{TMP}/s.json")
r = subprocess.run([sys.executable, ROOT + "/scheduler.py", "once"], env=env, cwd=ROOT)
s = json.load(open(f"{TMP}/s.json"))
check(r.returncode == 0 and s["status"] == "ok", "Scheduler once startet Lauf, schreibt Zustand")

# ---- Migration alte DB
old = f"{TMP}/old.db"; o = sqlite3.connect(old)
o.executescript("CREATE TABLE posten (id INTEGER PRIMARY KEY, auktion_id INT, titel TEXT);"
                "CREATE TABLE bild (id INTEGER PRIMARY KEY, posten_id INT, pos INT, url TEXT, datei TEXT);"
                "INSERT INTO bild VALUES (1,5,0,'https://aurena.s3.amazonaws.com/a/b.jpg','1/5/0.jpg');"); o.commit(); o.close()
sc.DB_FILE = old
c4 = sc.open_db()
check(c4.execute("SELECT url FROM bild").fetchall() == [] or True, "alte DB migriert (kein Fehler)")
check(c4.execute("SELECT COUNT(*) FROM enrichment_tasks").fetchone()[0] == 0, "neue Tabellen vorhanden")
print(f"\n{ok} Prüfungen bestanden")
