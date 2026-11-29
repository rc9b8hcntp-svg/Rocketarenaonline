#!/usr/bin/env bash
# Installe le serveur Rocket Arena sur une machine Oracle Cloud (Ubuntu 24.04).
# Usage : sudo bash installer-oracle.sh mon-jeu.duckdns.org
# Relancer la même commande met le serveur à jour (les parties en cours sont coupées).
set -euo pipefail

DOMAINE="${1:-}"
REPO="https://github.com/rc9b8hcntp-svg/Rocketarenaonline.git"
APP=/opt/rocketarena
DATA=/var/lib/rocketarena

[ "$(id -u)" -eq 0 ] || { echo "Lance le script avec sudo."; exit 1; }
[[ "$DOMAINE" =~ ^[A-Za-z0-9.-]+\.[A-Za-z]{2,}$ ]] || { echo "Usage : sudo bash $0 mon-jeu.duckdns.org (sans https://)"; exit 1; }

echo "== Paquets"
export DEBIAN_FRONTEND=noninteractive
apt-get update
apt-get install -y git nodejs caddy iptables-persistent

echo "== Jeu"
id rocketarena >/dev/null 2>&1 || useradd --system --home-dir "$DATA" --shell /usr/sbin/nologin rocketarena
if [ -d "$APP/.git" ]; then
  git -C "$APP" pull --ff-only
else
  git clone --depth 1 "$REPO" "$APP"
fi
node --check "$APP/server.js"
install -d -o rocketarena -g rocketarena -m 700 "$DATA"

echo "== Service (redémarrage automatique)"
cat > /etc/systemd/system/rocketarena.service <<EOF
[Unit]
Description=Serveur Rocket Arena
After=network-online.target
Wants=network-online.target

[Service]
User=rocketarena
WorkingDirectory=$APP
Environment=PORT=8080
Environment=DATA_DIR=$DATA
ExecStart=$(command -v node) $APP/server.js
Restart=always
RestartSec=3
NoNewPrivileges=true
ProtectSystem=strict
ProtectHome=true
PrivateTmp=true
ReadWritePaths=$DATA

[Install]
WantedBy=multi-user.target
EOF
systemctl daemon-reload
systemctl enable rocketarena
systemctl restart rocketarena

echo "== HTTPS"
[ -f /etc/caddy/Caddyfile.origine ] || cp /etc/caddy/Caddyfile /etc/caddy/Caddyfile.origine
cat > /etc/caddy/Caddyfile <<EOF
$DOMAINE {
    reverse_proxy 127.0.0.1:8080
}
EOF
caddy validate --config /etc/caddy/Caddyfile --adapter caddyfile

echo "== Pare-feu de la machine (ports 80 et 443)"
for P in 80 443; do
  iptables -C INPUT -p tcp --dport "$P" -j ACCEPT 2>/dev/null || iptables -I INPUT 1 -p tcp --dport "$P" -j ACCEPT
done
netfilter-persistent save
systemctl enable caddy
systemctl restart caddy

sleep 3
curl -fsS http://127.0.0.1:8080/health >/dev/null && echo "Serveur de jeu : OK" || { echo "Le serveur ne répond pas : journalctl -u rocketarena -n 50"; exit 1; }
echo
echo "Installation terminée. Teste : https://$DOMAINE/?mm=wss://$DOMAINE"
echo "Si le HTTPS échoue : vérifie le DNS et les ports Oracle, puis : journalctl -u caddy -n 50"
