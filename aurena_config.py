"""Konfiguration für Scraper, Head und Scheduler.

Vorrang (niedrig -> hoch): Standardwerte < config.json < Umgebungsvariable AURENA_<SCHLÜSSEL>.
Beispiel: AURENA_REQUEST_DELAY_SECONDS=2 überschreibt request_delay_seconds.
Pfad der Datei: Umgebungsvariable AURENA_CONFIG, sonst ./config.json (fehlt sie, gelten die Standardwerte).
"""
import json
import logging
import os

log = logging.getLogger("aurena")

# Arten von Anfragen. Der Proxy lässt sich je Art ein- und ausschalten (proxy_use_for).
KINDS = ("overview", "list", "bids", "detail", "images")

DEFAULT_CONFIG = {
    # --- Dateien ---
    "db_file": "aurena.db",                  # Haupt-DB (wird laufend aufgeräumt)
    "archiv_db_file": "aurena_archiv.db",    # Archiv der Zuschlagspreise (wächst dauerhaft)
    "bilder_dir": "aurena_bilder",           # heruntergeladene Bilder (macht nur der Head)

    # --- Scraper ---
    "request_delay_seconds": 1.0,            # feste Pause zwischen Anfragen (Übersicht, Liste, Gebote)
    "request_timeout_seconds": 30,
    "max_retries": 4,                        # Wiederholungen bei Netzwerkfehlern und HTTP 5xx
    "grace_hours": 2,                        # Auktion erst so lange nach dem letzten Posten-Ende löschen
    "gebote_enabled": True,                  # letztes Gebot im Lauf abrufen
    "gebote_window_hours": 24,               # nur Posten, die in so vielen Stunden enden (0 = alle)
    "bilder_max": 5,                         # Bilder je Posten beim Herunterladen (0 = alle)

    # --- Proxy (ein einzelner, z. B. lokaler Rotator) ---
    "proxy_enabled": False,
    "proxy_url": "http://proxy-rotator:8080",   # http, https, socks4, socks4a, socks5, socks5h
    "proxy_user": "",
    "proxy_password": "",                    # besser: proxy_password_file
    "proxy_password_file": "/run/secrets/proxy_password",
    "proxy_ca_file": "",                     # eigene CA (PEM) für Proxys, die HTTPS aufbrechen (z. B. /certs/proxy-ca.pem)
    "proxy_cert_retries": 0,                 # 0 = Zertifikatsfehler zählen als Proxy-Ausfall (wie beim Willhaben-Scraper:
                                             # steigende Pausen, neuer Tunnel). >0 = so oft schnell mit neuem Tunnel
                                             # wiederholen, danach Fehler
    "proxy_verify_tls": True,                # False = Zertifikate über den Proxy NICHT prüfen (nur als Notlösung)
    "proxy_use_for": list(KINDS),            # für welche Anfragen der Proxy gilt
    "proxy_new_connection_per_request": False,   # True: jede Anfrage baut einen neuen Tunnel auf
    "proxy_reconnect_on_block": True,        # nach HTTP 429/403 neuen Tunnel aufbauen
    "proxy_outage_waits": [5, 15, 30, 60, 120, 300, 600],   # Pausen bei Proxy-Ausfall (Sekunden)
    "proxy_outage_max_waits": 0,             # 0 = unbegrenzt warten

    # --- HTTP 429 (zu viele Anfragen) ---
    "rate_limit_max_waits": 8,               # so viele Sperren nacheinander abwarten, dann Fehler
    "rate_limit_default_wait_seconds": 600,  # Pause, wenn der Server keinen Retry-After schickt
    "rate_limit_max_wait_seconds": 3600,

    # --- Scheduler ---
    "schedule_hours": 6,                     # alle n Stunden ein Lauf (z. B. 3 oder 6)
    "schedule_run_on_start": True,           # beim Start laufen, wenn der letzte Lauf länger als schedule_hours her ist
    "scheduler_command": [],                 # leer = python aurena_scraper.py run
    "scheduler_state_file": "scheduler.state.json",
    "scheduler_heartbeat_file": "scheduler.heartbeat",
    "scheduler_stop_grace_seconds": 80,

    # --- Head (arbeitet enrichment_tasks ab) ---
    "head_poll_seconds": 5,                  # Pause, wenn kein Auftrag ansteht
    "head_max_attempts": 5,
    "head_stale_minutes": 15,                # hängender Auftrag (running) wird wieder aufgenommen
    "head_maintenance_minutes": 10,          # Aufräumen: Links beendeter Posten, alte Bilder, alte Aufträge
    "head_image_retention_days": 30,         # so lange bleiben heruntergeladene Bilder liegen
    "head_task_retention_days": 14,          # erledigte/gescheiterte Aufträge so lange behalten
    "head_delay_detail_seconds": 1.0,
    "head_delay_images_seconds": 0.3,
    "head_image_max_bytes": 15 * 1024 * 1024,
    "head_heartbeat_file": "head.heartbeat",
}

# frühere Umgebungsvariablen des Einzelskripts bleiben als Überschreibung gültig
LEGACY_ENV = {
    "AURENA_DB": "db_file", "AURENA_ARCHIV_DB": "archiv_db_file",
    "AURENA_PAUSE": "request_delay_seconds", "AURENA_GRACE_H": "grace_hours",
    "AURENA_BILDER_DIR": "bilder_dir", "AURENA_BILDER_MAX": "bilder_max",
    "AURENA_GEBOTE": "gebote_enabled", "AURENA_GEBOTE_H": "gebote_window_hours",
}


def _cast(key, default, raw):
    """Wert aus Datei oder Umgebung auf den Typ des Standardwerts bringen."""
    if isinstance(default, bool):
        if isinstance(raw, bool):
            return raw
        return str(raw).strip().lower() not in ("0", "false", "no", "nein", "off", "")
    if isinstance(default, int):
        return int(raw)
    if isinstance(default, float):
        return float(raw)
    if isinstance(default, list):
        if isinstance(raw, list):
            return raw
        s = str(raw).strip()
        if s.startswith("["):
            return json.loads(s)
        teile = [x.strip() for x in s.split(",") if x.strip()]
        if default and isinstance(default[0], int):
            return [int(x) for x in teile]
        return teile
    return str(raw)


def load_config(path=None, env=None):
    env = os.environ if env is None else env
    path = path or env.get("AURENA_CONFIG") or "config.json"
    cfg = dict(DEFAULT_CONFIG)
    if os.path.exists(path):
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
        for key, value in data.items():
            if key not in DEFAULT_CONFIG:
                log.warning("config.json: unbekannter Schlüssel '%s' wird ignoriert", key)
                continue
            cfg[key] = _cast(key, DEFAULT_CONFIG[key], value)
    for alt, key in LEGACY_ENV.items():
        if alt in env:
            cfg[key] = _cast(key, DEFAULT_CONFIG[key], env[alt])
    for key, default in DEFAULT_CONFIG.items():
        name = "AURENA_" + key.upper()
        if name in env:
            cfg[key] = _cast(key, default, env[name])
    _pruefe(cfg)
    return cfg


def _pruefe(cfg):
    falsch = [k for k in cfg["proxy_use_for"] if k not in KINDS]
    if falsch:
        raise ValueError(f"proxy_use_for: unbekannte Art {falsch}, erlaubt: {list(KINDS)}")
    if cfg["schedule_hours"] <= 0:
        raise ValueError("schedule_hours muss größer als 0 sein")
    if cfg["request_delay_seconds"] < 0:
        raise ValueError("request_delay_seconds darf nicht negativ sein")
    if cfg["proxy_enabled"] and not cfg["proxy_url"]:
        raise ValueError("proxy_enabled ist an, aber proxy_url ist leer")
