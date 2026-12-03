#!/usr/bin/env bash
# Instalador del Radar de memecoins -> Telegram (Ubuntu 24.04)
set -e
[ "$(id -u)" = "0" ] || { echo "Corre con sudo"; exit 1; }

echo "== Radar de memecoins =="
(apt-get update -qq && apt-get install -y -qq python3-venv curl >/dev/null 2>&1) || (dnf install -y -q python3 curl >/dev/null 2>&1) || true
mkdir -p /opt/radar /etc/apexs
curl -fsSL https://raw.githubusercontent.com/flioxxja/memecoin-radar/main/server/radar.py -o /opt/radar/radar.py
[ -d /opt/radar/venv ] || python3 -m venv /opt/radar/venv
/opt/radar/venv/bin/pip install -q --upgrade websockets

if [ ! -s /etc/apexs/radar.env ]; then
  echo ""
  read -r -s -p "Pega el TOKEN de tu bot de Telegram (no se vera al escribir): " TOK
  echo ""
  printf "TELEGRAM_BOT_TOKEN=%s\n" "$TOK" > /etc/apexs/radar.env
  chmod 600 /etc/apexs/radar.env
fi

cat > /etc/systemd/system/radar.service <<'UNIT'
[Unit]
Description=Radar de memecoins -> Telegram
After=network-online.target
Wants=network-online.target

[Service]
WorkingDirectory=/opt/radar
ExecStart=/opt/radar/venv/bin/python /opt/radar/radar.py
Restart=always
RestartSec=3

[Install]
WantedBy=multi-user.target
UNIT

# Auto-actualizacion diaria desde GitHub
cat > /opt/radar/update.sh <<'UPD'
#!/usr/bin/env bash
set -e
curl -fsSL https://raw.githubusercontent.com/flioxxja/memecoin-radar/main/server/radar.py -o /tmp/radar-new.py
if ! cmp -s /tmp/radar-new.py /opt/radar/radar.py; then
  cp /tmp/radar-new.py /opt/radar/radar.py
  systemctl restart radar
  echo "Radar actualizado: $(date)"
fi
UPD
chmod +x /opt/radar/update.sh
cat > /etc/systemd/system/radar-update.service <<'UNIT'
[Unit]
Description=Actualizar radar desde GitHub
[Service]
Type=oneshot
ExecStart=/opt/radar/update.sh
UNIT
cat > /etc/systemd/system/radar-update.timer <<'UNIT'
[Unit]
Description=Revision diaria del radar
[Timer]
OnCalendar=daily
Persistent=true
[Install]
WantedBy=timers.target
UNIT

systemctl daemon-reload
systemctl enable radar >/dev/null 2>&1 || true
systemctl restart radar
systemctl enable --now radar-update.timer
sleep 2
systemctl is-active radar && echo "RADAR ACTIVO" || { journalctl -u radar -n 20 --no-pager; exit 1; }
echo ""
echo "LISTO. Ahora abre Telegram y mandale /start a tu bot."
echo "El radar captura tu chat solo y te confirma por mensaje."
