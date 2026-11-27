# Aurena-Bot (Docker)

Container: `aurena-scheduler` (startet alle `schedule_hours` h den Scraper-Lauf) und `aurena-head`
(arbeitet `enrichment_tasks` ab + räumt auf). Beide teilen das Volume `aurena-data` (SQLite, Bilder).

## Start
1. In `config.json` `proxy_user` eintragen; `proxy_url` passt zum Container `proxy-rotator:8080`.
2. `./make-secrets.sh` (Datei braucht Modus 644, sonst `Permission denied` im Container; ggf. `chmod 644 secrets/proxy_password.txt`)

3. `docker compose up -d --build`   (Netzwerk `proxy_rotator_default` muss existieren)

## Befehle
    docker compose logs -f scheduler head
    docker compose run --rm scheduler python aurena_scraper.py proxytest   # IP direkt/über Proxy
    docker compose exec scheduler python scheduler.py once                 # Lauf jetzt (zusätzlich)
    docker compose exec head python head.py enqueue images 5528959 --priority 1
    docker compose exec head python head.py status
    docker compose exec head python head.py once                           # Warteschlange einmal leeren

## Aufträge per SQL (für den Kopf)
    INSERT OR IGNORE INTO enrichment_tasks (posten_id, kind, priority) VALUES (5528959, 'images', 1);
`kind`: `images` | `detail` | `refresh`. Status: pending, running, done, gone (Posten weg/beendet), failed.
Ergebnisse: `bild_datei` (Pfade relativ zu `bilder_dir`), `posten_detail` (JSON), aktualisierte `posten`.

## Wichtige Config-Schlüssel (config.json, oder Umgebung `AURENA_<SCHLÜSSEL>`)
`schedule_hours` (3 oder 6), `proxy_enabled`, `proxy_use_for`, `proxy_new_connection_per_request`,
`request_delay_seconds`, `head_image_retention_days` (30), `gebote_window_hours`. Alle Schlüssel: `aurena_config.py`.

## Tests
`python tests/test_all.py` (Fake-Server + Fake-Proxy, kein Internet nötig)
