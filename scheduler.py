"""Scheduler - startet den Scraper-Lauf alle `schedule_hours` Stunden (3 oder 6).

Läuft als eigener Container im Dauerbetrieb. Der Lauf selbst ist ein eigener Prozess
(`python aurena_scraper.py run`), damit ein Absturz den Scheduler nicht mitreißt.
Zustand (Zeit des letzten Starts) steht in scheduler_state_file, daher übersteht ein Neustart
des Containers den Takt: Ist der letzte Start weniger als schedule_hours her, wird gewartet
statt sofort neu gestartet (ohne Vorgeschichte startet schedule_run_on_start=true sofort).
Ein Lauf, der länger dauert als das Intervall, wird nicht doppelt gestartet; der nächste Lauf
beginnt danach zum nächsten Takt.

  python scheduler.py          # Dauerbetrieb
  python scheduler.py once     # sofort ein Lauf, dann beenden
"""
import json
import logging
import os
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone

from aurena_config import load_config
from aurena_http import STOP, Stopped, install_signal_handlers, sleep, start_heartbeat

log = logging.getLogger("scheduler")
CFG = load_config()
HERE = os.path.dirname(os.path.abspath(__file__))


def command():
    return CFG["scheduler_command"] or [sys.executable, os.path.join(HERE, "aurena_scraper.py"), "run"]


def lade_state():
    try:
        with open(CFG["scheduler_state_file"], encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError):
        return {}


def speichere_state(state):
    pfad = CFG["scheduler_state_file"]
    os.makedirs(os.path.dirname(os.path.abspath(pfad)), exist_ok=True)
    tmp = pfad + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(state, f)
    os.replace(tmp, pfad)


def parse(s):
    try:
        return datetime.fromisoformat(s)
    except (TypeError, ValueError):
        return None


def naechster_start(state):
    """Zeitpunkt des nächsten Laufs (UTC).

    Mit bekanntem letztem Start: letzter Start + Intervall (liegt das in der Vergangenheit,
    wird sofort gestartet). Ohne Vorgeschichte: sofort bei schedule_run_on_start=true,
    sonst erst nach einem vollen Intervall."""
    jetzt = datetime.now(timezone.utc)
    letzter = parse(state.get("letzter_start"))
    if letzter is None:
        return jetzt if CFG["schedule_run_on_start"] else jetzt + timedelta(hours=CFG["schedule_hours"])
    return letzter + timedelta(hours=CFG["schedule_hours"])


def lauf(state):
    """Führt einen Lauf aus. Rückgabe: Exit-Code des Prozesses."""
    start = datetime.now(timezone.utc)
    state["letzter_start"] = start.isoformat(timespec="seconds")
    state["status"] = "läuft"
    speichere_state(state)
    log.info("Starte Lauf: %s", " ".join(command()))
    proc = subprocess.Popen(command(), cwd=HERE)
    while True:
        try:
            code = proc.wait(timeout=1)
            break
        except subprocess.TimeoutExpired:
            if STOP.is_set():
                log.warning("Stopp: sende SIGTERM an den Lauf (warte bis %s s)",
                            CFG["scheduler_stop_grace_seconds"])
                proc.terminate()
                try:
                    code = proc.wait(timeout=CFG["scheduler_stop_grace_seconds"])
                except subprocess.TimeoutExpired:
                    log.error("Lauf reagiert nicht, beende hart")
                    proc.kill()
                    code = proc.wait()
                break
    ende = datetime.now(timezone.utc)
    state.update({"letztes_ende": ende.isoformat(timespec="seconds"), "exit_code": code,
                  "dauer_s": int((ende - start).total_seconds()),
                  "status": {0: "ok", 2: "teilweise", 3: "übersprungen (lief bereits)",
                             4: "unterbrochen"}.get(code, "fehler")})
    speichere_state(state)
    (log.info if code in (0, 2) else log.error)("Lauf beendet: Exit-Code %s, %s s", code, state["dauer_s"])
    return code


def main(argv):
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s scheduler: %(message)s")
    install_signal_handlers()
    state = lade_state()
    if argv and argv[0] == "once":
        return lauf(state)
    if CFG["scheduler_heartbeat_file"]:
        start_heartbeat(CFG["scheduler_heartbeat_file"])
    log.info("Scheduler läuft, Intervall %s h", CFG["schedule_hours"])
    try:
        while not STOP.is_set():
            ziel = naechster_start(state)
            warte = (ziel - datetime.now(timezone.utc)).total_seconds()
            if warte > 0:
                log.info("Nächster Lauf um %s UTC (in %d min)",
                         ziel.strftime("%Y-%m-%d %H:%M"), warte // 60)
                while warte > 0:                    # in Stücken warten (Uhr-Sprünge, Stopp)
                    sleep(min(warte, 30))
                    warte = (ziel - datetime.now(timezone.utc)).total_seconds()
            lauf(state)
            state = lade_state()
    except Stopped:
        pass
    log.info("Scheduler beendet")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
