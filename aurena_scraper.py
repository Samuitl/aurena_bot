"""Aurena.at Scraper - einmaliger Job (Teil 1 des Systems).

Ein Lauf macht alles und beendet sich danach:
  1. Auktionen von aurena.at/Auktionen laden        (Endpoint 1, HTML mit eingebettetem JSON)
  2. Posten jeder Auktion laden                     (Endpoint 2, Posten-Liste, 96er-Seiten)
  3. Letztes Gebot laden, nur für Posten, die bald enden und neue Gebote haben (Endpoint 4)
  4. Beendete Posten mit Geboten ins Archiv kopieren (eigene Datei, Zuschlagspreise)
  5. Beendete Auktionen samt Posten löschen
Endpoint 3 (Posten-Detail) nutzt der Head (enrichment_tasks) und `refresh`.
Bilder lädt NIE der Lauf, sondern nur der Head (Auftrag `images`) oder `bilder <posten_id>`.

Benutzung:
  python aurena_scraper.py run               # kompletter Job (das ruft der Scheduler auf)
  python aurena_scraper.py refresh 5528959   # Posten + letztes Gebot sofort aktualisieren
  python aurena_scraper.py bilder <posten_id..>   # Bilder herunterladen (Pfade auf stdout)
  python aurena_scraper.py enden             # beendete Auktionen neu abrufen + archivieren
  python aurena_scraper.py archiv            # beendete Posten sofort archivieren
  python aurena_scraper.py cleanup           # nur beendete Auktionen löschen
  python aurena_scraper.py auktionen [datei] # nur Auktionen (live oder aus gespeicherter HTML)
  python aurena_scraper.py posten <id..|alle>
  python aurena_scraper.py gebote <id..|alle>   # letztes Gebot der Posten mit Geboten
  python aurena_scraper.py proxytest         # IP direkt/über Proxy, Aurena erreichbar?

Exit-Codes: 0 = ok, 1 = Abbruch (Übersicht nicht ladbar), 2 = teilweise Fehler,
3 = läuft bereits, 4 = durch SIGTERM unterbrochen.
Konfiguration: config.json und Umgebungsvariablen, siehe aurena_config.py.
"""
import hashlib
import html as htmllib
import json
import logging
import os
import re
import sqlite3
import sys
from datetime import datetime, timedelta, timezone
from urllib.parse import quote

from aurena_config import load_config
from aurena_http import (STOP, HttpClient, HttpError, Stopped, TooLarge,
                         install_signal_handlers, probe)

try:
    import fcntl            # Linux/macOS: verhindert parallele Läufe
except ImportError:
    fcntl = None
try:
    from bs4 import BeautifulSoup
except ImportError:
    BeautifulSoup = None

log = logging.getLogger("aurena")

CFG = load_config()
DB_FILE = CFG["db_file"]
ARCHIV_DB = CFG["archiv_db_file"]
BILDER_DIR = CFG["bilder_dir"]
BILDER_MAX = CFG["bilder_max"]
BILD_MAX_BYTES = CFG["head_image_max_bytes"]
BILD_AUFBEWAHRUNG_TAGE = CFG["head_image_retention_days"]
GRACE_H = CFG["grace_hours"]
GEBOTE_ABRUFEN = CFG["gebote_enabled"]
GEBOTE_FENSTER_H = CFG["gebote_window_hours"]
BILD_ENDUNGEN = {"image/jpeg": ".jpg", "image/png": ".png", "image/webp": ".webp",
                 "image/gif": ".gif"}
PAGE_SIZE = 96

OVERVIEW_URL = "https://aurena.at/Auktionen"
API_BASE = "https://webplatform-facade.cluster.prod.aurena.services/api/v1/package"
LIST_URL = f"{API_BASE}/2485524364"      # Posten-Liste einer Auktion
DETAIL_URL = f"{API_BASE}/1104550721"    # ein einzelner Posten
BIDS_URL = f"{API_BASE}/4171160422"      # Gebote eines Postens

POSTEN_URL = "https://www.aurena.at/posten"
# Bilder: die API liefert Adressen auf dem S3-Host, abrufbar sind sie über den Dokumenten-Host
# (gleicher Pfad, die Aurena-Seite zeigt dasselbe Bild mit beiden Hosts an).
BILD_HOST_ALT = "https://aurena.s3.amazonaws.com/"
BILD_HOST_NEU = "https://documents.bucket.prod.aurena.services/"

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/124.0 Safari/537.36",
    "Accept-Language": "de-AT,de;q=0.9",
}
API_HEADERS = {
    **HEADERS,
    "accept": "application/json, text/plain, */*",
    "content-type": "application/json",
    "aurena-auction-room": "www.aurena.at",
    "origin": "https://www.aurena.at",
    "referer": "https://www.aurena.at/",
}
BILD_HEADERS = {**HEADERS, "Referer": "https://www.aurena.at/"}


class Gone(Exception):
    """Der Auftrag ist nicht mehr ausführbar (Posten weg, beendet, Bilder nicht abrufbar)."""


SCHEMA = """
PRAGMA foreign_keys = ON;
CREATE TABLE IF NOT EXISTS plz     (id INTEGER PRIMARY KEY, plz  TEXT NOT NULL UNIQUE);
CREATE TABLE IF NOT EXISTS ort     (id INTEGER PRIMARY KEY, name TEXT NOT NULL UNIQUE);
CREATE TABLE IF NOT EXISTS strasse (id INTEGER PRIMARY KEY, name TEXT NOT NULL UNIQUE);
CREATE TABLE IF NOT EXISTS auktion (
    id INTEGER PRIMARY KEY,              -- Aurena-Auktions-ID
    name TEXT NOT NULL,                  -- Titel (meist Firmenname/Thema)
    firma TEXT,                          -- Kurzbeschreibung (z.B. Insolvenz)
    kategorien TEXT,
    anzahl_posten INTEGER,
    endzeit TEXT,                        -- ISO 8601 UTC
    strasse_id INTEGER REFERENCES strasse(id),
    ort_id     INTEGER REFERENCES ort(id),
    plz_id     INTEGER REFERENCES plz(id)
);
CREATE TABLE IF NOT EXISTS posten (
    id INTEGER PRIMARY KEY,              -- Aurena-Posten-ID (lid)
    auktion_id INTEGER NOT NULL REFERENCES auktion(id),
    losnummer INTEGER,                   -- Reihenfolge in der Auktion (seq)
    titel TEXT,
    beschreibung TEXT,                   -- Klartext (aus HTML der Liste)
    url TEXT,
    bild_url TEXT,                       -- erstes Bild (Adresse, nach dem Ende wertlos -> NULL)
    startgebot REAL,
    endzeit TEXT,                        -- ISO 8601 UTC
    anzahl_gebote INTEGER,               -- bc aus der Posten-Liste
    hoechstgebot REAL,                   -- hib.val aus der Posten-Liste, ggf. vom letzten Gebot
    letztes_gebot_zeit TEXT,             -- Zeit des letzten Gebots (ISO 8601 UTC)
    gebote_abgerufen INTEGER,            -- anzahl_gebote beim letzten Gebote-Abruf
    kategorie_id INTEGER,                -- cat aus der Posten-Liste
    aktualisiert TEXT                    -- Zeitpunkt des letzten Abrufs der Posten-Liste
);
CREATE INDEX IF NOT EXISTS idx_posten_auktion ON posten(auktion_id);
CREATE INDEX IF NOT EXISTS idx_posten_endzeit ON posten(endzeit);
-- Bild-ADRESSEN (nur solange der Posten läuft; der Head löscht sie nach dem Ende)
CREATE TABLE IF NOT EXISTS bild (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    posten_id INTEGER NOT NULL REFERENCES posten(id),
    pos INTEGER NOT NULL,
    url TEXT NOT NULL,
    UNIQUE (posten_id, url)
);
-- heruntergeladene Bild-DATEIEN (Head); ohne Fremdschlüssel, damit sie das Löschen des Postens
-- überleben und erst nach der Aufbewahrungszeit entfernt werden
CREATE TABLE IF NOT EXISTS bild_datei (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    posten_id INTEGER NOT NULL,
    auktion_id INTEGER,
    pos INTEGER NOT NULL,
    datei TEXT NOT NULL,                 -- relativ zu bilder_dir
    groesse INTEGER,
    sha256 TEXT,
    content_type TEXT,
    heruntergeladen_am TEXT NOT NULL,
    loeschen_nach TEXT NOT NULL,         -- Ende der Aufbewahrung
    UNIQUE (posten_id, pos)
);
CREATE INDEX IF NOT EXISTS idx_bild_datei_loeschen ON bild_datei(loeschen_nach);
-- rohe Detail-Antwort (Auftrag `detail`), wird mit dem Posten gelöscht
CREATE TABLE IF NOT EXISTS posten_detail (
    posten_id INTEGER PRIMARY KEY,
    daten TEXT NOT NULL,                 -- JSON
    abgerufen TEXT NOT NULL
);
-- Warteschlange des Heads. Der Entscheider legt Aufträge einfach per INSERT an.
CREATE TABLE IF NOT EXISTS enrichment_tasks (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    posten_id INTEGER NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('images','detail','refresh')),
    priority INTEGER NOT NULL DEFAULT 5, -- kleiner = zuerst
    status TEXT NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending','running','done','gone','failed')),
    attempts INTEGER NOT NULL DEFAULT 0,
    next_try_at TEXT,
    started_at TEXT,
    finished_at TEXT,
    error TEXT,
    ergebnis TEXT,
    created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%f','now') || '+00:00'),
    UNIQUE (posten_id, kind)
);
CREATE INDEX IF NOT EXISTS idx_tasks_offen ON enrichment_tasks(status, priority, id);
CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT);
"""

# Archiv: eigene Datei (wächst dauerhaft, die Haupt-DB wird laufend aufgeräumt). Komplett
# eigenständig, ohne Verweise auf die Haupt-DB, damit sie einzeln kopiert werden kann
# (z.B. zur Evaluierungs-API auf einem anderen Server).
ARCHIV_SCHEMA = """
CREATE TABLE IF NOT EXISTS archiv.verkauf (
    posten_id INTEGER PRIMARY KEY,       -- Aurena-Posten-ID
    auktion_id INTEGER NOT NULL,
    auktion_name TEXT,
    auktion_kategorien TEXT,
    kategorie_id INTEGER,
    titel TEXT,
    beschreibung TEXT,
    url TEXT,
    bild_url TEXT,
    startgebot REAL,
    zuschlag REAL NOT NULL,              -- letztes Höchstgebot, ohne Auktionsgebühr und MwSt
    anzahl_gebote INTEGER,
    letztes_gebot_zeit TEXT,
    endzeit TEXT NOT NULL,
    endpreis_final INTEGER NOT NULL,     -- 1 = nach Postenende abgerufen, 0 = Stand vor dem Ende
    archiviert_am TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS archiv.idx_verkauf_endzeit ON verkauf(endzeit);
"""

# Fehlt eine dieser Spalten, stammt die Tabelle aus der allerersten Version (Posten-ID war
# dort eine Zählnummer, nicht die Aurena-ID) -> wird neu aufgebaut, die Daten kommen beim
# nächsten Lauf ohnehin wieder von Aurena.
POSTEN_KERNSPALTEN = {"id", "auktion_id", "losnummer", "titel", "url", "bild_url",
                      "startgebot", "endzeit"}
# Spalten, die in Zwischenversionen fehlen können (werden per ALTER TABLE ergänzt)
NEUE_POSTEN_SPALTEN = {"beschreibung": "TEXT", "anzahl_gebote": "INTEGER",
                       "hoechstgebot": "REAL", "letztes_gebot_zeit": "TEXT",
                       "gebote_abgerufen": "INTEGER", "kategorie_id": "INTEGER",
                       "aktualisiert": "TEXT"}


# ------------------------------------------------------------------ Helfer
def iso(ms):
    if not ms:
        return None
    return datetime.fromtimestamp(ms / 1000, timezone.utc).isoformat(timespec="milliseconds")


def now_iso(delta=None):
    t = datetime.now(timezone.utc)
    return (t + delta if delta else t).isoformat(timespec="milliseconds")


def mit_suffix_l(url):
    """Hängt _l vor die Dateiendung: .../Werkbank_VT_WB240.jpg -> .../Werkbank_VT_WB240_l.jpg
    (nur die Variante mit _l ist abrufbar). Nicht idempotent: ein Dateiname, der schon auf _l
    endet (z.B. Titel "Behälter 100 l"), bekommt ein weiteres _l, denn so ist er gemeint."""
    m = re.search(r"\.[A-Za-z0-9]{2,5}$", url or "")
    return url[:m.start()] + "_l" + url[m.start():] if m else url


def bild_adresse(url):
    """Adresse aus der API -> abrufbare Adresse: Host tauschen und _l vor die Endung setzen.
    Nur für frisch aus der API gelesene Adressen verwenden, nie für schon gespeicherte."""
    if not url:
        return url
    if url.startswith(BILD_HOST_ALT):
        url = BILD_HOST_NEU + url[len(BILD_HOST_ALT):]
    return mit_suffix_l(url)


def posten_url(posten_id, titel):
    """Link zur Posten-Seite: /posten/<id>/<Titel>, Leerzeichen werden zu "_0".

    Muster aus zwei echten Links abgeleitet ("Fauteuil  Kare Design Nonna" ->
    "Fauteuil_0_0Kare_0Design_0Nonna"). Sonderzeichen werden prozentkodiert.
    Ohne Titel entsteht /posten/<id>.
    """
    slug = quote((titel or "").strip().replace(" ", "_0"), safe="_")
    return f"{POSTEN_URL}/{posten_id}/{slug}" if slug else f"{POSTEN_URL}/{posten_id}"


def text_aus_html(h):
    if not h:
        return None
    if BeautifulSoup:
        text = BeautifulSoup(h, "html.parser").get_text("\n")
    else:
        text = htmllib.unescape(re.sub(r"<[^>]+>", "\n", h))
    zeilen = [z.strip() for z in text.replace("\xa0", " ").splitlines()]
    return "\n".join(z for z in zeilen if z) or None


def make_client(cfg=None):
    return HttpClient(cfg or CFG)


def set_meta(con, key, value):
    con.execute("INSERT INTO meta (key,value) VALUES (?,?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value", (key, value))
    con.commit()


def open_db():
    for pfad in (DB_FILE, ARCHIV_DB):
        ordner = os.path.dirname(os.path.abspath(pfad))
        os.makedirs(ordner, exist_ok=True)
    con = sqlite3.connect(DB_FILE, timeout=30)
    con.execute("PRAGMA journal_mode=WAL")       # Head und Entscheider dürfen parallel lesen/schreiben
    con.execute("PRAGMA busy_timeout=30000")
    con.execute("DROP TABLE IF EXISTS gebot")    # Einzelgebote werden nicht mehr gespeichert
    vorhanden = {r[1] for r in con.execute("PRAGMA table_info(posten)")}
    if vorhanden and not POSTEN_KERNSPALTEN <= vorhanden:
        log.warning("Alte Tabelle 'posten' (Spalten fehlen: %s) wird neu aufgebaut",
                    ", ".join(sorted(POSTEN_KERNSPALTEN - vorhanden)))
        for tabelle in ("gebot", "bild", "posten"):      # Kinder zuerst
            con.execute(f"DROP TABLE IF EXISTS {tabelle}")
        con.commit()
    con.executescript(SCHEMA)
    vorhanden = {r[1] for r in con.execute("PRAGMA table_info(posten)")}
    for spalte, typ in NEUE_POSTEN_SPALTEN.items():
        if spalte not in vorhanden:
            con.execute(f"ALTER TABLE posten ADD COLUMN {spalte} {typ}")
    con.commit()
    con.execute("ATTACH DATABASE ? AS archiv", (ARCHIV_DB,))
    con.execute("PRAGMA archiv.journal_mode=WAL")
    con.executescript(ARCHIV_SCHEMA)
    _bild_hosts_umstellen(con)
    _bild_suffix_umstellen(con)
    _bild_dateien_migrieren(con)
    return con


def _bild_hosts_umstellen(con):
    """Bestehende Bild-Adressen auf den abrufbaren Host umstellen (läuft bei jedem Start,
    ist nach dem ersten Mal wirkungslos)."""
    alt, neu, muster = BILD_HOST_ALT, BILD_HOST_NEU, BILD_HOST_ALT + "%"
    con.execute("UPDATE OR IGNORE bild SET url = ? || substr(url, ?) WHERE url LIKE ?",
                (neu, len(alt) + 1, muster))
    con.execute("DELETE FROM bild WHERE url LIKE ?", (muster,))   # Dubletten der alten Adresse
    for tabelle in ("posten", "archiv.verkauf"):
        con.execute(f"UPDATE {tabelle} SET bild_url = ? || substr(bild_url, ?) "
                    "WHERE bild_url LIKE ?", (neu, len(alt) + 1, muster))
    con.commit()


def _bild_suffix_umstellen(con):
    """Einmalig: bestehende Bild-Adressen bekommen _l vor der Endung. Läuft nur einmal
    (Markierung in meta), weil das Anhängen nicht wiederholbar ist."""
    if con.execute("SELECT 1 FROM meta WHERE key='bild_suffix_l'").fetchone():
        return
    n = 0
    for tabelle, spalte in (("bild", "url"), ("posten", "bild_url"), ("archiv.verkauf", "bild_url")):
        zeilen = con.execute(f"SELECT rowid, {spalte} FROM {tabelle} WHERE {spalte} IS NOT NULL").fetchall()
        con.executemany(f"UPDATE {tabelle} SET {spalte}=? WHERE rowid=?",
                        [(mit_suffix_l(u), rid) for rid, u in zeilen])
        n += len(zeilen)
    con.execute("INSERT INTO meta (key,value) VALUES ('bild_suffix_l','1')")
    con.commit()
    if n:
        log.info("%d bestehende Bild-Adressen auf _l umgestellt", n)


def _bild_dateien_migrieren(con):
    """Einmalig: Dateien, die die Vorversion in bild.datei vermerkt hat, nach bild_datei übernehmen."""
    if con.execute("SELECT 1 FROM meta WHERE key='bild_datei_migriert'").fetchone():
        return
    if "datei" in {r[1] for r in con.execute("PRAGMA table_info(bild)")}:
        jetzt, bis = now_iso(), now_iso(timedelta(days=BILD_AUFBEWAHRUNG_TAGE))
        con.execute(
            """INSERT OR IGNORE INTO bild_datei
                 (posten_id, auktion_id, pos, datei, heruntergeladen_am, loeschen_nach)
               SELECT b.posten_id, p.auktion_id, b.pos, b.datei, ?, ?
               FROM bild b JOIN posten p ON p.id = b.posten_id WHERE b.datei IS NOT NULL""",
            (jetzt, bis))
    con.execute("INSERT INTO meta (key,value) VALUES ('bild_datei_migriert','1')")
    con.commit()


# ---------------------------------------------------- 1. Auktionen (HTML)
def fetch_html(client, url=None):
    return client.get_text("overview", url or OVERVIEW_URL, headers=HEADERS)


def parse_auktionen(html):
    m = re.search(r"<script id=bidware-state[^>]*>(.*?)</script>", html, re.S)
    if not m:
        raise ValueError("bidware-state nicht gefunden (Seitenaufbau geändert?)")
    raw = (m.group(1).replace("&q;", '"').replace("&a;", "&")
           .replace("&l;", "<").replace("&g;", ">").replace("&s;", "'"))
    state = json.loads(raw)
    result = {}
    for block in state.values():
        for it in block.get("items", []):
            if "auctionId" in it:
                result[it["auctionId"]] = it     # Duplikate fallen weg
    out = []
    for it in result.values():
        loc, lang = it.get("location") or {}, it.get("langData") or {}
        out.append({
            "id": it["auctionId"],
            "name": (lang.get("titles") or {}).get("de_DE"),
            "firma": (lang.get("shortDescriptions") or {}).get("de_DE"),
            "kategorien": (lang.get("categoryDescriptions") or {}).get("de_DE"),
            "anzahl_posten": it.get("lotCount"),
            "endzeit": iso((it.get("timeInfo") or {}).get("endingDate")),
            "strasse": loc.get("street") or None,
            "plz": loc.get("zipCode") or None,
            "ort": loc.get("city") or None,
        })
    return out


def get_or_create(cur, table, column, value):
    if not value:
        return None
    cur.execute(f"INSERT OR IGNORE INTO {table} ({column}) VALUES (?)", (value,))
    cur.execute(f"SELECT id FROM {table} WHERE {column} = ?", (value,))
    return cur.fetchone()[0]


def save_auktionen(con, auktionen):
    cur = con.cursor()
    for a in auktionen:
        cur.execute(
            """INSERT INTO auktion (id,name,firma,kategorien,anzahl_posten,endzeit,
                                    strasse_id,ort_id,plz_id)
               VALUES (?,?,?,?,?,?,?,?,?)
               ON CONFLICT(id) DO UPDATE SET
                 name=excluded.name, firma=excluded.firma, kategorien=excluded.kategorien,
                 anzahl_posten=excluded.anzahl_posten, endzeit=excluded.endzeit,
                 strasse_id=excluded.strasse_id, ort_id=excluded.ort_id, plz_id=excluded.plz_id""",
            (a["id"], a["name"] or "(ohne Titel)", a["firma"], a["kategorien"],
             a["anzahl_posten"], a["endzeit"],
             get_or_create(cur, "strasse", "name", a["strasse"]),
             get_or_create(cur, "ort", "name", a["ort"]),
             get_or_create(cur, "plz", "plz", a["plz"])))
    con.commit()


# ------------------------------------------- 2. Posten-Liste / 3. Detail
def fetch_posten_page(client, auktion_id, offset):
    body = {"offset": offset, "limit": PAGE_SIZE, "languageCode": "de_DE",
            "filter": {"auctions": [auktion_id], "bidCount": None,
                       "brands": [], "categories": [], "provinces": []}}
    return client.post_json("list", LIST_URL, body, headers=API_HEADERS)


def parse_item(it, auktion_id):
    """Ein Posten aus Liste ODER Detail-Antwort (gleiches Format)."""
    bilder = [bild_adresse(u) for u in (it.get("im") or [])]
    lang = it.get("ld") or {}
    losnr = it.get("seq")
    return {
        "id": it["lid"],
        "auktion_id": it.get("aid", auktion_id),
        "losnummer": losnr,
        "titel": (lang.get("ti") or {}).get("de_DE"),
        "beschreibung": text_aus_html((lang.get("de") or {}).get("de_DE")),
        "url": posten_url(it["lid"], (lang.get("ti") or {}).get("de_DE")),
        "bild_url": bilder[0] if bilder else None,
        "bilder": bilder,
        "startgebot": it.get("sp"),
        "endzeit": iso(it.get("et")),
        "anzahl_gebote": it.get("bc"),
        "hoechstgebot": (it.get("hib") or {}).get("val"),
        "kategorie_id": it.get("cat"),
    }


def parse_posten(data, auktion_id):
    return [parse_item(it, auktion_id) for it in data.get("items", [])]


def save_posten(con, posten):
    jetzt = now_iso()
    for p in posten:
        p["aktualisiert"] = jetzt
        if p["endzeit"] and p["endzeit"] < jetzt:    # beendet: Bild-Adressen sind wertlos
            p["bild_url"], p["bilder"] = None, []
    con.executemany(
        """INSERT INTO posten (id,auktion_id,losnummer,titel,beschreibung,url,bild_url,
                               startgebot,endzeit,anzahl_gebote,hoechstgebot,kategorie_id,
                               aktualisiert)
           VALUES (:id,:auktion_id,:losnummer,:titel,:beschreibung,:url,:bild_url,
                   :startgebot,:endzeit,:anzahl_gebote,:hoechstgebot,:kategorie_id,
                   :aktualisiert)
           ON CONFLICT(id) DO UPDATE SET
             losnummer=excluded.losnummer, titel=excluded.titel,
             beschreibung=excluded.beschreibung, url=excluded.url,
             bild_url=excluded.bild_url, startgebot=excluded.startgebot,
             endzeit=excluded.endzeit, anzahl_gebote=excluded.anzahl_gebote,
             hoechstgebot=excluded.hoechstgebot, kategorie_id=excluded.kategorie_id,
             aktualisiert=excluded.aktualisiert""", posten)
    con.executemany(
        "INSERT OR IGNORE INTO bild (posten_id,pos,url) VALUES (?,?,?)",
        [(p["id"], i, u) for p in posten for i, u in enumerate(p["bilder"])])
    con.commit()


def scrape_posten(con, auktion_id, client):
    offset, total = 0, 0
    while True:
        data = fetch_posten_page(client, auktion_id, offset)
        posten = parse_posten(data, auktion_id)
        if not posten:
            break
        save_posten(con, posten)
        total += len(posten)
        offset += PAGE_SIZE
        if offset >= data.get("elementCount", 0):
            break
    return total


def fetch_detail(client, posten_id):
    return client.post_json("detail", DETAIL_URL, {"id": posten_id}, headers=API_HEADERS)


# --------------------------------------------------------- 4. Gebote
def fetch_gebote(client, posten_id):
    return client.post_json("bids", BIDS_URL, {"id": posten_id}, headers=API_HEADERS).get("bids", [])


def save_letztes_gebot(con, posten_id, bids):
    """Von allen Geboten zählt nur das jüngste (Betrag + Zeit); ältere werden verworfen."""
    if not bids:
        return
    letztes = max(bids, key=lambda b: b["date"])
    con.execute("UPDATE posten SET hoechstgebot=?, letztes_gebot_zeit=? WHERE id=?",
                (letztes["amount"], iso(letztes["date"]), posten_id))
    con.commit()


def scrape_gebote(con, client, auktion_ids=None, fenster_h=None):
    """Letztes Gebot nur für Posten mit Geboten, bei denen seit dem letzten Abruf neue dazukamen.

    Der Endpoint liefert immer alle Gebote (eine Begrenzung ist nicht bekannt), gespeichert
    wird nur das jüngste.

    fenster_h: nur Posten, die in den nächsten fenster_h Stunden enden (None = alle)."""
    sql = ("SELECT id, anzahl_gebote FROM posten WHERE anzahl_gebote > 0 "
           "AND (gebote_abgerufen IS NULL OR gebote_abgerufen < anzahl_gebote)")
    args = []
    if auktion_ids:
        sql += " AND auktion_id IN (%s)" % ",".join("?" * len(auktion_ids))
        args = list(auktion_ids)
    if fenster_h is not None:
        sql += " AND endzeit > ? AND endzeit <= ?"
        args += [now_iso(), now_iso(timedelta(hours=fenster_h))]
    todo = con.execute(sql + " ORDER BY auktion_id, losnummer", args).fetchall()
    fehler = 0
    for i, (pid, bc) in enumerate(todo, 1):
        try:
            save_letztes_gebot(con, pid, fetch_gebote(client, pid))
            con.execute("UPDATE posten SET gebote_abgerufen=? WHERE id=?", (bc, pid))
            con.commit()
        except Exception as e:                      # ein Posten darf den Lauf nicht killen
            fehler += 1
            log.warning("Gebote Posten %s fehlgeschlagen: %s", pid, e)
        if i % 100 == 0:
            log.info("  Gebote: %d/%d Posten", i, len(todo))
    return len(todo), fehler


def refresh_posten(con, posten_id, client):
    """Einzelnen Posten + letztes Gebot sofort aktualisieren (z.B. kurz vor der Benachrichtigung)."""
    item = fetch_detail(client, posten_id)
    p = parse_item(item, item.get("aid"))
    if not con.execute("SELECT 1 FROM auktion WHERE id=?", (p["auktion_id"],)).fetchone():
        raise Gone(f"Auktion {p['auktion_id']} nicht in der DB - erst `run` ausführen")
    save_posten(con, [p])
    save_letztes_gebot(con, posten_id, fetch_gebote(client, posten_id))
    con.execute("UPDATE posten SET gebote_abgerufen=anzahl_gebote WHERE id=?", (posten_id,))
    con.commit()
    return p


# --------------------------------------------------------- Aufräumen
def beendete_auktionen(con, grenze_iso):
    """IDs der Auktionen, deren letzter Posten (bzw. Auktionsende) vor grenze_iso liegt."""
    return [r[0] for r in con.execute(
        """SELECT id FROM (
             SELECT a.id,
                    MAX(COALESCE(a.endzeit,''),
                        COALESCE((SELECT MAX(p.endzeit) FROM posten p WHERE p.auktion_id=a.id),''))
                    AS ende
             FROM auktion a)
           WHERE ende != '' AND ende < ?""", (grenze_iso,))]


def cleanup(con, jetzt=None, grace_h=None):
    """Löscht Auktionen, deren letzter Posten (bzw. Auktionsende) > grace_h Stunden her ist.

    Heruntergeladene Bild-Dateien (bild_datei) bleiben liegen, die entfernt der Head nach
    der Aufbewahrungszeit."""
    jetzt = jetzt or datetime.now(timezone.utc)
    grace_h = GRACE_H if grace_h is None else grace_h
    grenze = (jetzt - timedelta(hours=grace_h)).isoformat(timespec="milliseconds")
    ids = beendete_auktionen(con, grenze)
    for aid in ids:
        sub = "(SELECT id FROM posten WHERE auktion_id=?)"
        con.execute(f"DELETE FROM bild WHERE posten_id IN {sub}", (aid,))
        con.execute(f"DELETE FROM posten_detail WHERE posten_id IN {sub}", (aid,))
        con.execute("DELETE FROM posten  WHERE auktion_id=?", (aid,))
        con.execute("DELETE FROM auktion WHERE id=?", (aid,))
    for tabelle, spalte in (("strasse", "strasse_id"), ("ort", "ort_id"), ("plz", "plz_id")):
        con.execute(f"DELETE FROM {tabelle} WHERE id NOT IN "
                    f"(SELECT {spalte} FROM auktion WHERE {spalte} IS NOT NULL)")
    con.commit()
    return len(ids)


# ------------------------------------------------- Bilder (nur auf Anforderung)
def lade_bilder(con, posten_id, client, max_bilder=None):
    """Lädt die Bilder eines Postens herunter (Auftrag `images` des Heads, oder `bilder`).

    Wird von `run` NICHT aufgerufen. Dateien: bilder_dir/<auktion_id>/<posten_id>/<pos>.<endung>,
    Eintrag in bild_datei (mit Aufbewahrungsende). Schon geladene Bilder werden übersprungen.
    Aurena liefert Bilder beendeter Posten nicht mehr aus (AccessDenied):
      * Posten beendet oder nicht in der DB  -> Gone
      * alle Bilder mit 403/404/410 abgelehnt und keins vorhanden -> Gone
    Rückgabe: Liste mit {pos, url, datei, pfad} der verfügbaren Bilder.
    """
    max_bilder = BILDER_MAX if max_bilder is None else max_bilder
    p = con.execute("SELECT auktion_id, endzeit FROM posten WHERE id=?", (posten_id,)).fetchone()
    if not p:
        raise Gone("Posten nicht (mehr) in der Datenbank")
    auktion_id, endzeit = p
    if endzeit and endzeit < now_iso():
        raise Gone("Posten beendet, Bilder nicht mehr abrufbar")
    zeilen = con.execute("SELECT pos, url FROM bild WHERE posten_id=? ORDER BY pos",
                         (posten_id,)).fetchall()
    if max_bilder:
        zeilen = zeilen[:max_bilder]
    vorhanden = dict(con.execute("SELECT pos, datei FROM bild_datei WHERE posten_id=?",
                                 (posten_id,)).fetchall())
    ergebnis, abgelehnt = [], 0
    for pos, url in zeilen:
        datei = vorhanden.get(pos)
        if datei and os.path.exists(os.path.join(BILDER_DIR, datei)):
            ergebnis.append({"pos": pos, "url": url, "datei": datei,
                             "pfad": os.path.join(BILDER_DIR, datei)})
            continue
        try:
            r = client.download("images", url, BILD_MAX_BYTES, headers=BILD_HEADERS)
        except TooLarge as e:
            log.warning("Bild %s von Posten %s übersprungen: %s", pos, posten_id, e)
            continue
        if r.status in (403, 404, 410):
            abgelehnt += 1
            log.warning("Bild %s von Posten %s: HTTP %s (Auktion beendet?)", pos, posten_id, r.status)
            continue
        if r.status != 200:
            raise HttpError(r.status, url)
        typ = (r.headers.get("Content-Type") or r.headers.get("content-type") or "")
        typ = typ.split(";")[0].strip().lower()
        if not typ.startswith("image/"):
            log.warning("Bild %s von Posten %s ist kein Bild (%s)", pos, posten_id, typ or "ohne Typ")
            continue
        endung = BILD_ENDUNGEN.get(typ) or os.path.splitext(url)[1].lower() or ".jpg"
        datei = f"{auktion_id}/{posten_id}/{pos}{endung}"
        pfad = os.path.join(BILDER_DIR, datei)
        os.makedirs(os.path.dirname(pfad), exist_ok=True)
        tmp = pfad + ".part"
        with open(tmp, "wb") as f:
            f.write(r.content)
        os.replace(tmp, pfad)                         # nie eine halbe Datei als fertig stehen lassen
        con.execute(
            """INSERT INTO bild_datei (posten_id, auktion_id, pos, datei, groesse, sha256,
                                       content_type, heruntergeladen_am, loeschen_nach)
               VALUES (?,?,?,?,?,?,?,?,?)
               ON CONFLICT(posten_id, pos) DO UPDATE SET
                 datei=excluded.datei, groesse=excluded.groesse, sha256=excluded.sha256,
                 content_type=excluded.content_type,
                 heruntergeladen_am=excluded.heruntergeladen_am,
                 loeschen_nach=excluded.loeschen_nach""",
            (posten_id, auktion_id, pos, datei, len(r.content),
             hashlib.sha256(r.content).hexdigest(), typ, now_iso(),
             now_iso(timedelta(days=BILD_AUFBEWAHRUNG_TAGE))))
        con.commit()
        ergebnis.append({"pos": pos, "url": url, "datei": datei, "pfad": pfad})
    if abgelehnt and not ergebnis:
        raise Gone("Bilder nicht abrufbar (HTTP 403/404/410)")
    return ergebnis


# ---------------------------------------------------------------- Archiv
def archiviere(con, jetzt=None):
    """Kopiert beendete Posten MIT Geboten (= verkauft) ins Archiv. Posten ohne Gebote
    gelten als unverkauft und sagen nichts über den Preis aus. Idempotent: ein Posten steht
    nur einmal im Archiv; ein vorläufiger Stand (endpreis_final=0) wird durch einen Stand
    nach Postenende (endpreis_final=1) ersetzt."""
    jetzt = (jetzt or datetime.now(timezone.utc)).isoformat(timespec="milliseconds")
    vorher = con.execute("SELECT COUNT(*) FROM archiv.verkauf").fetchone()[0]
    con.execute(
        """INSERT INTO archiv.verkauf
             (posten_id, auktion_id, auktion_name, auktion_kategorien, kategorie_id, titel,
              beschreibung, url, bild_url, startgebot, zuschlag, anzahl_gebote,
              letztes_gebot_zeit, endzeit, endpreis_final, archiviert_am)
           SELECT p.id, p.auktion_id, a.name, a.kategorien, p.kategorie_id, p.titel,
                  p.beschreibung, p.url, p.bild_url, p.startgebot, p.hoechstgebot,
                  p.anzahl_gebote, p.letztes_gebot_zeit, p.endzeit,
                  CASE WHEN p.aktualisiert IS NOT NULL AND p.aktualisiert > p.endzeit
                       THEN 1 ELSE 0 END,
                  ?
           FROM posten p JOIN auktion a ON a.id = p.auktion_id
           WHERE p.endzeit < ? AND p.anzahl_gebote > 0 AND p.hoechstgebot IS NOT NULL
           ON CONFLICT(posten_id) DO UPDATE SET
             zuschlag=excluded.zuschlag, anzahl_gebote=excluded.anzahl_gebote,
             letztes_gebot_zeit=excluded.letztes_gebot_zeit, endzeit=excluded.endzeit,
             endpreis_final=excluded.endpreis_final, archiviert_am=excluded.archiviert_am
           WHERE excluded.endpreis_final > verkauf.endpreis_final""", (jetzt, jetzt))
    con.commit()
    return con.execute("SELECT COUNT(*) FROM archiv.verkauf").fetchone()[0] - vorher


def aktualisiere_beendete(con, client, ausser=()):
    """Beendete Auktionen, die noch in der DB stehen, neu abrufen (Endpreise einholen).
    Fehler sind hier nur Warnungen: Aurena liefert beendete Auktionen evtl. nicht mehr aus."""
    ids = [a for a in beendete_auktionen(con, now_iso()) if a not in set(ausser)]
    for aid in ids:
        try:
            scrape_posten(con, aid, client)
        except Exception as e:
            log.warning("Beendete Auktion %s nicht abrufbar: %s", aid, e)
    return len(ids)


# --------------------------------------------------------------- Job
def run_job(con, client):
    set_meta(con, "letzter_lauf_start", datetime.now(timezone.utc).isoformat(timespec="seconds"))
    fehler = 0

    auktionen = parse_auktionen(fetch_html(client))     # Fehler hier = Abbruch
    save_auktionen(con, auktionen)
    log.info("%d Auktionen in der Übersicht", len(auktionen))

    for i, a in enumerate(auktionen, 1):
        try:
            n = scrape_posten(con, a["id"], client)
            log.info("[%d/%d] Auktion %s: %d Posten", i, len(auktionen), a["id"], n)
        except Exception as e:
            fehler += 1
            log.error("Posten Auktion %s fehlgeschlagen: %s", a["id"], e)

    # Auktionen, die nicht mehr in der Übersicht stehen (meist beendet): letzte Preise holen
    uebersicht = {a["id"] for a in auktionen}
    fehlend = [r[0] for r in con.execute("SELECT id FROM auktion") if r[0] not in uebersicht]
    for aid in fehlend:
        try:
            scrape_posten(con, aid, client)
        except Exception as e:
            log.warning("Auktion %s (nicht mehr in der Übersicht) nicht abrufbar: %s", aid, e)
    log.info("%d Auktionen nicht mehr in der Übersicht", len(fehlend))

    if GEBOTE_ABRUFEN:
        fenster = GEBOTE_FENSTER_H if GEBOTE_FENSTER_H > 0 else None
        n, f = scrape_gebote(con, client, fenster_h=fenster)
        fehler += f
        log.info("Letztes Gebot für %d Posten abgerufen, Fenster %s h (%d Fehler)",
                 n, fenster or "unbegrenzt", f)

    log.info("Archiv: %+d Posten", archiviere(con))      # immer VOR dem Löschen
    geloescht = cleanup(con)
    log.info("%d beendete Auktionen gelöscht", geloescht)

    set_meta(con, "letzter_lauf_ende", datetime.now(timezone.utc).isoformat(timespec="seconds"))
    set_meta(con, "letzter_lauf_status", "ok" if fehler == 0 else f"teilweise ({fehler} Fehler)")
    return 0 if fehler == 0 else 2


def acquire_lock():
    if fcntl is None:
        return True
    f = open(DB_FILE + ".lock", "w")
    try:
        fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        return None
    return f                                         # offen halten = Sperre aktiv


def proxytest(cfg):
    ziele = [("IP-Adresse", "https://api.ipify.org"), ("aurena.at", OVERVIEW_URL)]
    for via in (False, True):
        if via and not cfg["proxy_enabled"]:
            print("Proxy: aus (proxy_enabled=false)")
            continue
        for name, url in ziele:
            try:
                status, text = probe(cfg, url, via)
                zeige = text if name == "IP-Adresse" else "erreichbar"
                print(f"{'über Proxy' if via else 'direkt':<11} {name:<11} HTTP {status}  {zeige}")
            except Exception as e:
                print(f"{'über Proxy' if via else 'direkt':<11} {name:<11} FEHLER {type(e).__name__}: {e}")
    return 0


# Befehle, die in die Haupt-DB schreiben und nicht parallel zu einem Lauf laufen sollen
_MIT_SPERRE = {"run", "posten", "gebote", "enden", "cleanup", "auktionen", "archiv"}


def main(argv):
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    cmd = argv[0] if argv else "run"
    args = argv[1:]
    if cmd == "proxytest":
        return proxytest(CFG)
    install_signal_handlers()
    lock = acquire_lock() if cmd in _MIT_SPERRE else True
    if lock is None:
        log.error("Scraper läuft bereits")
        return 3
    con, client = open_db(), make_client()

    def ids_oder_alle(tabelle):
        if args == ["alle"]:
            return [r[0] for r in con.execute(f"SELECT id FROM {tabelle} ORDER BY id")]
        return [int(x) for x in args]

    try:
        if cmd == "run":
            try:
                return run_job(con, client)
            except Stopped:
                raise
            except Exception:
                log.exception("Lauf abgebrochen")
                set_meta(con, "letzter_lauf_status", "abgebrochen")
                return 1
        if cmd == "refresh":
            for pid in ids_oder_alle("posten"):
                p = refresh_posten(con, pid, client)
                log.info("Posten %s: Höchstgebot %s, %s Gebote", pid, p["hoechstgebot"], p["anzahl_gebote"])
        elif cmd == "bilder":
            for pid in [int(x) for x in args]:
                for b in lade_bilder(con, pid, client):
                    print(b["pfad"])                 # stdout: ein Pfad pro Zeile
        elif cmd == "enden":
            n = aktualisiere_beendete(con, client)
            log.info("%d beendete Auktionen neu abgerufen, %d Posten neu im Archiv", n, archiviere(con))
        elif cmd == "archiv":
            log.info("%d Posten neu im Archiv", archiviere(con))
        elif cmd == "cleanup":
            log.info("%d Auktionen gelöscht", cleanup(con))
        elif cmd == "auktionen":
            html = open(args[0], encoding="utf-8").read() if args else fetch_html(client)
            auktionen = parse_auktionen(html)
            save_auktionen(con, auktionen)
            log.info("%d Auktionen gespeichert", len(auktionen))
        elif cmd == "posten":
            for aid in ids_oder_alle("auktion"):
                log.info("Auktion %s: %d Posten", aid, scrape_posten(con, aid, client))
        elif cmd == "gebote":
            ids = None if args == ["alle"] else [int(x) for x in args]
            n, f = scrape_gebote(con, client, ids)
            log.info("Gebote für %d Posten abgerufen (%d Fehler)", n, f)
        else:
            print(__doc__)
            return 1
    except Stopped:
        log.warning("Durch SIGTERM unterbrochen, bereits gespeicherte Daten bleiben erhalten")
        if cmd == "run":
            set_meta(con, "letzter_lauf_status", "unterbrochen")
        return 4
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
