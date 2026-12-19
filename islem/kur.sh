#!/usr/bin/env bash
# Taker · 1 dk V mumu işlem programı (sürüm 2) — Ubuntu/Debian sunucu kurulumu
# Kullanım (sunucuda root olarak):
#   curl -fsSL https://raw.githubusercontent.com/kagankoruk-collab/taker/main/islem/kur.sh | bash
set -euo pipefail

KAYNAK="https://raw.githubusercontent.com/kagankoruk-collab/taker/main/islem"
KLASOR="/opt/taker-islem"
KULLANICI="takerislem"
SERVIS="taker-islem"

if [ "$(id -u)" -ne 0 ]; then echo "Bu betik root olarak çalışmalı (sudo -i)."; exit 1; fi

IP=$(curl -fsS --max-time 10 https://api.ipify.org || echo "bulunamadı")
echo "==> Bu sunucunun IP adresi: $IP"
echo "    Binance API anahtarında 'güvenilir IP' olarak bu adresi girin."

echo "==> Paketler kuruluyor"
export DEBIAN_FRONTEND=noninteractive
apt-get update -qq
apt-get install -y -qq python3 python3-requests curl ca-certificates >/dev/null
timedatectl set-ntp true 2>/dev/null || true

echo "==> Program indiriliyor"
id -u "$KULLANICI" >/dev/null 2>&1 || useradd --system --home "$KLASOR" --shell /usr/sbin/nologin "$KULLANICI"
mkdir -p "$KLASOR"
curl -fsSL "$KAYNAK/islem.py" -o "$KLASOR/islem.py"
python3 -m py_compile "$KLASOR/islem.py"

if [ ! -f "$KLASOR/ayarlar.json" ] || ! grep -q '"binance_api_secret": *"[A-Za-z0-9]' "$KLASOR/ayarlar.json"; then
  echo "==> Telegram ve Binance bağlantısı"
  ( cd "$KLASOR" && python3 islem.py --kur < /dev/tty )
fi
chown -R "$KULLANICI:$KULLANICI" "$KLASOR"
chmod 700 "$KLASOR"
chmod 600 "$KLASOR/ayarlar.json"

echo "==> Servis kuruluyor"
cat > /etc/systemd/system/$SERVIS.service <<EOF
[Unit]
Description=Taker 1 dk V mumu islem programi
After=network-online.target time-sync.target
Wants=network-online.target

[Service]
User=$KULLANICI
WorkingDirectory=$KLASOR
ExecStart=/usr/bin/python3 $KLASOR/islem.py
Restart=always
RestartSec=10

[Install]
WantedBy=multi-user.target
EOF

systemctl daemon-reload
systemctl enable "$SERVIS" >/dev/null
systemctl restart "$SERVIS"
sleep 4
if systemctl is-active --quiet "$SERVIS"; then
  echo ""
  echo "✅ Kurulum tamam. Program çalışıyor."
  echo "   1) Telegram'da botunuza /start yazın."
  echo "   2) /durum ile bakiyeyi ve ayarları kontrol edin."
  echo "   3) Hazır olunca /baslat yazın (o zamana kadar yeni işlem açmaz)."
  echo ""
  echo "   Kayıtlar:   journalctl -u $SERVIS -f"
  echo "   Durdurmak:  systemctl stop $SERVIS"
else
  echo "⚠️ Program başlamadı. Ayrıntı: journalctl -u $SERVIS -n 50"
fi
