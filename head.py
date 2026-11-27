"""Head - arbeitet die Aufträge der Tabelle enrichment_tasks ab (und räumt auf).

Aufträge legt später der Entscheider ("Kopf") per SQL an, z.B.:
  INSERT OR IGNORE INTO enrichment_tasks (posten_id, kind, priority) VALUES (5528959,'images',1);
Arten:
  images   Bilder des Postens herunterladen (bild_datei)
  detail   rohe Detail-Antwort in posten_detail speichern (optional, nur für spätere Analysen)
  refresh  Posten + letztes Gebot sofort neu abrufen (z.B. kurz vor dem Ende)

Benutzung:
  python head.py daemon                      # Dauerbetrieb (Container)
  python head.py once                        # Warteschlange abarbeiten, dann beenden
  python head.py enqueue images 5528959 [..] [--priority 1]
  python head.py status
  python head.py maintenance                 # nur Aufräumen

Aufräumen (alle head_maintenance_minutes und beim Start):
  * Bild-ADRESSEN (bild, posten.bild_url) beendeter Posten löschen - sofort nach dem Ende
  * Bild-DATEIEN nach der Aufbewahrungszeit (bild_datei.loeschen_nach) löschen
  * hängengebliebene `running`-Aufträge zurücksetzen, alte erledigte Aufträge löschen
"""
import logging
import os
import sqlite3
import sys
import time
from datetime import timedelta

import aurena_scraper as sc
from aurena_http import (STOP, HttpError, Stopped, install_signal_handlers,
                         sleep, start_heartbeat)

log = logging.getLogger("head")
CFG = sc.CFG
KINDS = ("images", "detail", "refresh")


def now():
    return sc.now_iso()


def backoff(attempts):
    """Wartezeit vor dem nächsten Versuch: 1, 2, 5, 15, 30 Minuten."""
    return timedelta(minutes=[1, 2, 5, 15, 30][min(attempts - 1, 4)])


# ------------------------------------------------------------- Warteschlange
def enqueue(con, kind, posten_ids, priority=5):
    if kind not in KINDS:
        raise ValueError(f"Unbekannte Art {kind!r}, erlaubt: {', '.join(KINDS)}")
    n = 0
    for pid in posten_ids:
        # Ein schon vorhandener Auftrag (egal welcher Status) bleibt; nur erledigte/fehlgeschlagene
        # werden auf Wunsch wieder aufgenommen.
        cur = con.execute(
            "INSERT INTO enrichment_tasks (posten_id, kind, priority) VALUES (?,?,?) "
            "ON CONFLICT(posten_id, kind) DO UPDATE SET status='pending', attempts=0, "
            "priority=excluded.priority, next_try_at=NULL, error=NULL, finished_at=NULL "
            "WHERE status IN ('done','gone','failed')", (pid, kind, priority))
        n += cur.rowcount
    con.commit()
    return n


def claim(con):
    """Holt den nächsten fälligen Auftrag und markiert ihn atomar als running."""
    con.execute("BEGIN IMMEDIATE")
    try:
        row = con.execute(
            "SELECT id, posten_id, kind, attempts FROM enrichment_tasks "
            "WHERE status='pending' AND (next_try_at IS NULL OR next_try_at <= ?) "
            "ORDER BY priority, id LIMIT 1", (now(),)).fetchone()
        if row:
            con.execute("UPDATE enrichment_tasks SET status='running', started_at=?, "
                        "attempts=attempts+1 WHERE id=?", (now(), row[0]))
        con.commit()
    except BaseException:
        con.rollback()
        raise
    return (row[0], row[1], row[2], row[3] + 1) if row else None


def finish(con, task_id, status, ergebnis=None, error=None, next_try=None):
    con.execute("UPDATE enrichment_tasks SET status=?, ergebnis=?, error=?, next_try_at=?, "
                "finished_at=? WHERE id=?",
                (status, ergebnis, (error or "")[:500] or None, next_try,
                 now() if status in ("done", "gone", "failed") else None, task_id))
    con.commit()


# --------------------------------------------------------------- Ausführung
def do_images(con, client, pid):
    bilder = sc.lade_bilder(con, pid, client)
    return f"{len(bilder)} Bilder"


def do_detail(con, client, pid):
    item = sc.fetch_detail(client, pid)
    if not item or "lid" not in item:
        raise sc.Gone("Detail leer (Posten nicht mehr vorhanden)")
    import json
    con.execute("INSERT INTO posten_detail (posten_id, daten, abgerufen) VALUES (?,?,?) "
                "ON CONFLICT(posten_id) DO UPDATE SET daten=excluded.daten, "
                "abgerufen=excluded.abgerufen",
                (pid, json.dumps(item, ensure_ascii=False), now()))
    con.commit()
    return "Detail gespeichert"


def do_refresh(con, client, pid):
    p = sc.refresh_posten(con, pid, client)
    return f"Höchstgebot {p['hoechstgebot']}, {p['anzahl_gebote']} Gebote"


HANDLER = {"images": do_images, "detail": do_detail, "refresh": do_refresh}
DELAY = {"images": CFG["head_delay_images_seconds"], "detail": CFG["head_delay_detail_seconds"],
         "refresh": CFG["head_delay_detail_seconds"]}


def run_task(con, client, task):
    tid, pid, kind, attempts = task
    try:
        ergebnis = HANDLER[kind](con, client, pid)
        finish(con, tid, "done", ergebnis=ergebnis)
        log.info("Auftrag %s %s Posten %s: %s", tid, kind, pid, ergebnis)
    except Stopped:
        finish(con, tid, "pending")               # nicht als Versuch zählen lassen
        con.execute("UPDATE enrichment_tasks SET attempts=attempts-1 WHERE id=?", (tid,))
        con.commit()
        raise
    except sc.Gone as e:
        finish(con, tid, "gone", error=str(e))
        log.info("Auftrag %s %s Posten %s gegenstandslos: %s", tid, kind, pid, e)
    except HttpError as e:
        if e.status in (404, 410):
            finish(con, tid, "gone", error=str(e))
            log.info("Auftrag %s %s Posten %s: HTTP %s -> gone", tid, kind, pid, e.status)
        else:
            retry_or_fail(con, tid, attempts, f"HTTP {e.status}: {e}")
    except Exception as e:
        retry_or_fail(con, tid, attempts, f"{type(e).__name__}: {e}")
    sleep(DELAY[kind])


def retry_or_fail(con, tid, attempts, fehler):
    if attempts >= CFG["head_max_attempts"]:
        finish(con, tid, "failed", error=fehler)
        log.error("Auftrag %s endgültig fehlgeschlagen nach %d Versuchen: %s", tid, attempts, fehler)
    else:
        spaeter = sc.now_iso(backoff(attempts))
        finish(con, tid, "pending", error=fehler, next_try=spaeter)
        log.warning("Auftrag %s Versuch %d fehlgeschlagen (%s), neuer Versuch ab %s",
                    tid, attempts, fehler, spaeter)


# ------------------------------------------------------------------ Aufräumen
def maintenance(con):
    jetzt = now()
    # 1. Bild-Adressen beendeter Posten sofort löschen
    n1 = con.execute("DELETE FROM bild WHERE posten_id IN "
                     "(SELECT id FROM posten WHERE endzeit < ?)", (jetzt,)).rowcount
    n2 = con.execute("UPDATE posten SET bild_url=NULL WHERE endzeit < ? AND bild_url IS NOT NULL",
                     (jetzt,)).rowcount
    # 2. Bild-Dateien nach Aufbewahrungsende
    n3 = 0
    for bid, datei in con.execute("SELECT id, datei FROM bild_datei WHERE loeschen_nach < ?",
                                  (jetzt,)).fetchall():
        pfad = os.path.join(sc.BILDER_DIR, datei)
        try:
            os.remove(pfad)
        except FileNotFoundError:
            pass
        except OSError as e:
            log.warning("Bild %s nicht löschbar: %s", pfad, e)
            continue
        con.execute("DELETE FROM bild_datei WHERE id=?", (bid,))
        n3 += 1
        try:                                       # leere Ordner wegräumen
            for ordner in (os.path.dirname(pfad), os.path.dirname(os.path.dirname(pfad))):
                if os.path.abspath(ordner) != os.path.abspath(sc.BILDER_DIR):
                    os.rmdir(ordner)
        except OSError:
            pass
    # 3. Aufträge
    n4 = con.execute("UPDATE enrichment_tasks SET status='pending', "
                     "error='hing (Neustart?)' WHERE status='running' AND started_at < ?",
                     (sc.now_iso(-timedelta(minutes=CFG["head_stale_minutes"])),)).rowcount
    n5 = con.execute("DELETE FROM enrichment_tasks WHERE status IN ('done','gone','failed') "
                     "AND finished_at < ?",
                     (sc.now_iso(-timedelta(days=CFG["head_task_retention_days"])),)).rowcount
    con.commit()
    if n1 or n2 or n3 or n4 or n5:
        log.info("Aufräumen: %d Bild-Adressen, %d bild_url, %d Bild-Dateien, "
                 "%d Aufträge zurückgesetzt, %d alte Aufträge gelöscht", n1, n2, n3, n4, n5)
    return n1 + n2 + n3 + n4 + n5


# ------------------------------------------------------------------- Schleifen
def drain(con, client):
    """Arbeitet alle fälligen Aufträge ab. Rückgabe: Anzahl."""
    n = 0
    while not STOP.is_set():
        task = claim(con)
        if not task:
            break
        run_task(con, client, task)
        n += 1
    return n


def daemon(con, client):
    hb = CFG["head_heartbeat_file"]
    if hb:
        start_heartbeat(hb)
    maintenance(con)
    letzte = time.monotonic()
    log.info("Head läuft (Abfrage alle %s s)", CFG["head_poll_seconds"])
    while not STOP.is_set():
        if drain(con, client) == 0:
            sleep(CFG["head_poll_seconds"])
        if time.monotonic() - letzte >= CFG["head_maintenance_minutes"] * 60:
            maintenance(con)
            letzte = time.monotonic()


def status(con):
    zeilen = con.execute("SELECT kind, status, COUNT(*) FROM enrichment_tasks "
                         "GROUP BY kind, status ORDER BY kind, status").fetchall()
    if not zeilen:
        print("keine Aufträge")
    for kind, st, n in zeilen:
        print(f"{kind:<8} {st:<8} {n}")
    for tid, pid, kind, fehler in con.execute(
            "SELECT id, posten_id, kind, error FROM enrichment_tasks WHERE status='failed' "
            "ORDER BY id DESC LIMIT 5"):
        print(f"  fehlgeschlagen: #{tid} {kind} Posten {pid}: {fehler}")
    d = con.execute("SELECT COUNT(*), COALESCE(SUM(groesse),0) FROM bild_datei").fetchone()
    print(f"Bild-Dateien: {d[0]} ({d[1] / 1e6:.1f} MB)")


def main(argv):
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s head: %(message)s")
    cmd = argv[0] if argv else "daemon"
    args = argv[1:]
    install_signal_handlers()
    con = sc.open_db()
    client = sc.make_client()
    try:
        if cmd == "daemon":
            daemon(con, client)
        elif cmd == "once":
            maintenance(con)
            log.info("%d Aufträge abgearbeitet", drain(con, client))
        elif cmd == "enqueue":
            prio = 5
            if "--priority" in args:
                i = args.index("--priority")
                prio = int(args[i + 1])
                del args[i:i + 2]
            kind, ids = args[0], [int(x) for x in args[1:]]
            print(f"{enqueue(con, kind, ids, prio)} Aufträge angelegt")
        elif cmd == "status":
            status(con)
        elif cmd == "maintenance":
            maintenance(con)
        else:
            print(__doc__)
            return 1
    except Stopped:
        log.info("Head beendet")
        return 0
    finally:
        client.close()
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
