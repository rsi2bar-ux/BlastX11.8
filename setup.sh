#!/bin/bash
# BlastX AWS setup. Run once on the EC2 machine:  bash ~/blastx/setup.sh
set -e
cd "$(dirname "$0")"; DIR=$(pwd); ME=$(whoami)
echo "== 1/6 System update + Node 22"
sudo apt-get update -y
sudo apt-get install -y curl ca-certificates gnupg debian-keyring debian-archive-keyring apt-transport-https unzip
if ! node -v 2>/dev/null | grep -q '^v2[2-9]'; then curl -fsSL https://deb.nodesource.com/setup_22.x | sudo -E bash -; sudo apt-get install -y nodejs; fi
echo "Node: $(node -v)"
echo "== 2/6 Caddy (HTTPS)"
if ! command -v caddy >/dev/null; then
 curl -1sLf 'https://dl.cloudsmith.io/public/caddy/stable/gpg.key' | sudo gpg --batch --yes --dearmor -o /usr/share/keyrings/caddy-stable-archive-keyring.gpg
 curl -1sLf 'https://dl.cloudsmith.io/public/caddy/stable/debian.deb.txt' | sudo tee /etc/apt/sources.list.d/caddy-stable.list >/dev/null
 sudo apt-get update -y; sudo apt-get install -y caddy; fi
echo "== 3/6 npm packages"
npm install --omit=dev --no-audit --no-fund
echo "== 4/6 .env"
[ -f .env ] || cp env-example.txt .env
if ! grep -q '^BOT_SECRET=.\+' .env; then S=$(openssl rand -hex 20); sed -i "s/^BOT_SECRET=.*/BOT_SECRET=$S/" .env; fi
chmod 600 .env
echo "== 5/6 Services"
sudo tee /etc/systemd/system/blastx.service >/dev/null <<U
[Unit]
Description=BlastX backend 11.0
After=network-online.target
Wants=network-online.target
[Service]
User=$ME
WorkingDirectory=$DIR
EnvironmentFile=$DIR/.env
ExecStart=/usr/bin/node $DIR/server.js
Restart=always
RestartSec=3
[Install]
WantedBy=multi-user.target
U
sudo tee /etc/systemd/system/blastx-bot.service >/dev/null <<U
[Unit]
Description=BlastX headless engine (bot)
After=blastx.service
Requires=blastx.service
[Service]
User=$ME
WorkingDirectory=$DIR
EnvironmentFile=$DIR/.env
ExecStartPre=/bin/sleep 8
ExecStart=/usr/bin/node $DIR/bot.js
Restart=always
RestartSec=5
[Install]
WantedBy=multi-user.target
U
sudo timedatectl set-timezone Asia/Kolkata || true
IP=$(curl -s https://checkip.amazonaws.com | tr -d '\n')
HOST="$(echo $IP | tr . -).sslip.io"
sudo tee /etc/caddy/Caddyfile >/dev/null <<C
$HOST {
	reverse_proxy 127.0.0.1:3000 {
		flush_interval -1
	}
}
C
sudo systemctl daemon-reload
sudo systemctl enable blastx blastx-bot caddy
echo "== 6/6 Done"
echo "Public IP: $IP"
echo "Backend URL for the app: https://$HOST"
echo "Ab .env bharo:  nano $DIR/.env   phir:  sudo systemctl restart blastx blastx-bot caddy"
