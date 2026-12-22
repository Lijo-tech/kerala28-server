#!/usr/bin/env bash
# Sets up the Kerala 28 game server on a new Ubuntu 24.04 server (DigitalOcean Droplet, Bangalore).
# Run once as root:
#   curl -fsSL https://raw.githubusercontent.com/Lijo-tech/kerala28-server/main/deploy/digitalocean-setup.sh | bash
# What it does: installs Node.js and Caddy (automatic HTTPS), runs the game server as a service that restarts itself,
# saves data in /var/lib/kerala28, updates itself from GitHub every minute, and opens only ports 22, 80 and 443.
# Settings and keys (ADMIN_KEY and others) go in /etc/kerala28.env, which this script never overwrites.
set -euo pipefail
DOMAIN="${DOMAIN:-play.kerala28.in}"
REPO="${REPO:-https://github.com/Lijo-tech/kerala28-server.git}"
APP=/opt/kerala28-server
DATA=/var/lib/kerala28
[ "$(id -u)" = 0 ] || { echo "Run this as root"; exit 1; }
export DEBIAN_FRONTEND=noninteractive

echo "== 1/7 Packages"
apt-get update -q
apt-get install -y -q git caddy ufw curl ca-certificates xz-utils >/dev/null
# Node.js 22 (long-term support) from nodejs.org, checked against its published checksum
if ! /usr/local/bin/node -v 2>/dev/null | grep -q '^v22\.'; then
  T=$(mktemp -d); B=https://nodejs.org/dist/latest-v22.x
  curl -fsSL "$B/SHASUMS256.txt" -o "$T/SUMS"
  F=$(grep -o 'node-v22[.0-9]*-linux-x64.tar.xz' "$T/SUMS" | head -1)
  curl -fsSL "$B/$F" -o "$T/$F"
  (cd "$T" && grep " $F\$" SUMS | sha256sum -c --quiet -)
  tar -xJf "$T/$F" -C /usr/local --strip-components=1 --exclude='*.md' --exclude=LICENSE
  rm -rf "$T"
fi
node -v

echo "== 2/7 Swap (extra memory for a 1 GB server)"
if ! swapon --show | grep -q /swapfile; then
  fallocate -l 1G /swapfile && chmod 600 /swapfile && mkswap /swapfile >/dev/null && swapon /swapfile
  grep -q '^/swapfile' /etc/fstab || echo '/swapfile none swap sw 0 0' >> /etc/fstab
fi

echo "== 3/7 Game server code"
id k28 >/dev/null 2>&1 || useradd --system --home "$DATA" --shell /usr/sbin/nologin k28
mkdir -p "$DATA" && chown k28:k28 "$DATA" && chmod 700 "$DATA"
if [ -d "$APP/.git" ]; then git -C "$APP" fetch -q origin main && git -C "$APP" reset -q --hard origin/main
else git clone -q --depth 50 "$REPO" "$APP"; fi
(cd "$APP" && npm install --omit=dev --no-audit --no-fund --silent)

echo "== 4/7 Settings file /etc/kerala28.env"
if [ ! -f /etc/kerala28.env ]; then
  cat > /etc/kerala28.env <<ENV
# Kerala 28 server settings. Copy every setting you have on Render here (Render > your service > Environment),
# one per line as NAME=value, then run: systemctl restart kerala28
PORT=8080
DATA_DIR=$DATA
KEEP_AWAKE=0
# ADMIN_KEY=
ENV
fi
chmod 600 /etc/kerala28.env

echo "== 5/7 Service"
cat > /etc/systemd/system/kerala28.service <<UNIT
[Unit]
Description=Kerala 28 game server
After=network-online.target
Wants=network-online.target
[Service]
User=k28
WorkingDirectory=$APP
EnvironmentFile=/etc/kerala28.env
ExecStart=/usr/local/bin/node server.js
Restart=always
RestartSec=2
LimitNOFILE=65535
NoNewPrivileges=true
ProtectSystem=strict
ProtectHome=true
PrivateTmp=true
ReadWritePaths=$DATA
[Install]
WantedBy=multi-user.target
UNIT
# Updates: every minute, pull new code from GitHub and restart only when it changed (like Render's auto-deploy)
cat > /usr/local/bin/kerala28-update <<'UPD'
#!/usr/bin/env bash
set -euo pipefail
cd /opt/kerala28-server
git fetch -q origin main
[ "$(git rev-parse HEAD)" = "$(git rev-parse origin/main)" ] && exit 0
old=$(git rev-parse HEAD:package.json)
git reset -q --hard origin/main
[ "$old" = "$(git rev-parse HEAD:package.json)" ] || npm install --omit=dev --no-audit --no-fund --silent
systemctl restart kerala28
echo "Updated to $(git log -1 --format='%h %s')"
UPD
chmod 755 /usr/local/bin/kerala28-update
cat > /etc/systemd/system/kerala28-update.service <<'UNIT'
[Unit]
Description=Update Kerala 28 from GitHub
[Service]
Type=oneshot
ExecStart=/usr/local/bin/kerala28-update
UNIT
cat > /etc/systemd/system/kerala28-update.timer <<'UNIT'
[Unit]
Description=Check GitHub for Kerala 28 updates every minute
[Timer]
OnBootSec=1min
OnUnitActiveSec=1min
[Install]
WantedBy=timers.target
UNIT
systemctl daemon-reload
systemctl enable -q --now kerala28 kerala28-update.timer
systemctl restart kerala28

echo "== 6/7 HTTPS (Caddy gets the certificate by itself once $DOMAIN points here)"
cat > /etc/caddy/Caddyfile <<CADDY
$DOMAIN {
	encode gzip
	reverse_proxy 127.0.0.1:8080
}
CADDY
systemctl enable -q caddy && systemctl reload caddy || systemctl restart caddy

echo "== 7/7 Firewall"
ufw allow OpenSSH >/dev/null && ufw allow 80/tcp >/dev/null && ufw allow 443/tcp >/dev/null && ufw --force enable >/dev/null

sleep 2
if curl -fsS http://127.0.0.1:8080/health >/dev/null; then echo; echo "GAME SERVER IS RUNNING"; else echo; echo "Game server did not answer: run  journalctl -u kerala28 -n 50"; fi
IP=$(curl -fsS -m 3 http://169.254.169.254/metadata/v1/interfaces/public/0/ipv4/address 2>/dev/null || hostname -I | awk '{print $1}')
echo "This server's address: $IP"
echo "Next: 1) nano /etc/kerala28.env  (add ADMIN_KEY and your other Render settings), then  systemctl restart kerala28"
echo "      2) In your domain's DNS, point $DOMAIN to $IP (an A record)."
