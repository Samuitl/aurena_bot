#!/bin/sh
# Legt secrets/proxy_password.txt an (Passwort des Proxy-Rotators, eine Zeile, ohne Zeilenumbruch).
set -e
mkdir -p secrets
if [ -f secrets/proxy_password.txt ]; then echo "secrets/proxy_password.txt existiert bereits"; exit 0; fi
printf "Proxy-Passwort: "; stty -echo; read -r pw; stty echo; echo
printf "%s" "$pw" > secrets/proxy_password.txt
chmod 600 secrets/proxy_password.txt
echo "gespeichert"
