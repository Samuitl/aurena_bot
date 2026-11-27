"""Docker-Healthcheck: prüft das Alter einer Heartbeat-Datei.  python healthcheck.py <datei> [max_alter_s]"""
import os
import sys
import time

pfad = sys.argv[1]
maximal = int(sys.argv[2]) if len(sys.argv) > 2 else 120
try:
    alter = time.time() - os.path.getmtime(pfad)
except OSError:
    print("Heartbeat-Datei fehlt")
    sys.exit(1)
if alter > maximal:
    print(f"Heartbeat zu alt: {alter:.0f}s")
    sys.exit(1)
sys.exit(0)
