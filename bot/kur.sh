#!/usr/bin/env bash
# Taker · Dönüş alarm botu — Ubuntu/Debian sunucu kurulumu
# Kullanım (sunucuda root olarak):
#   curl -fsSL https://raw.githubusercontent.com/kagankoruk-collab/taker/main/bot/kur.sh | bash
set -euo pipefail

KAYNAK="https://raw.githubusercontent.com/kagankoruk-collab/taker/main/bot"
KLASOR="/opt/donus-bot"
KULLANICI="donusbot"

if [ "$(id -u)" -ne 0 ]; then echo "Bu betik root olarak çalışmalı (sudo -i)."; exit 1; fi

echo "==> Paketler kuruluyor"
export DEBIAN_FRONTEND=noninteractive
apt-get update -qq
apt-get install -y -qq python3 python3-requests curl ca-certificates >/dev/null

echo "==> Bot indiriliyor"
id -u "$KULLANICI" >/dev/null 2>&1 || useradd --system --home "$KLASOR" --shell /usr/sbin/nologin "$KULLANICI"
mkdir -p "$KLASOR"
curl -fsSL "$KAYNAK/bot.py" -o "$KLASOR/bot.py"
python3 -m py_compile "$KLASOR/bot.py"

if [ ! -f "$KLASOR/ayarlar.json" ] || ! grep -q '"telegram_token": *"[0-9]' "$KLASOR/ayarlar.json"; then
  echo "==> Telegram bağlantısı"
  ( cd "$KLASOR" && python3 bot.py --kur < /dev/tty )
fi
chown -R "$KULLANICI:$KULLANICI" "$KLASOR"
chmod 600 "$KLASOR/ayarlar.json"

echo "==> Servis kuruluyor"
cat > /etc/systemd/system/donus-bot.service <<EOF
[Unit]
Description=Taker Donus alarm botu
After=network-online.target
Wants=network-online.target

[Service]
User=$KULLANICI
WorkingDirectory=$KLASOR
ExecStart=/usr/bin/python3 $KLASOR/bot.py
Restart=always
RestartSec=10

[Install]
WantedBy=multi-user.target
EOF

# otomatik güncelleme: GitHub'daki bot.py değişirse indir, kontrol et, botu yeniden başlat
cat > "$KLASOR/guncelle.sh" <<EOF
#!/usr/bin/env bash
set -e
YENI=\$(mktemp)
curl -fsSL "$KAYNAK/bot.py" -o "\$YENI" || exit 0
python3 -m py_compile "\$YENI" || { rm -f "\$YENI"; exit 0; }
if ! cmp -s "\$YENI" "$KLASOR/bot.py"; then
  install -o $KULLANICI -g $KULLANICI -m 644 "\$YENI" "$KLASOR/bot.py"
  systemctl restart donus-bot
  echo "bot güncellendi: \$(date)"
fi
rm -f "\$YENI"
EOF
chmod 755 "$KLASOR/guncelle.sh"

cat > /etc/systemd/system/donus-bot-guncelle.service <<EOF
[Unit]
Description=Donus botu guncelleme kontrolu
[Service]
Type=oneshot
ExecStart=$KLASOR/guncelle.sh
EOF
cat > /etc/systemd/system/donus-bot-guncelle.timer <<EOF
[Unit]
Description=Donus botunu 30 dakikada bir guncelle
[Timer]
OnBootSec=5min
OnUnitActiveSec=30min
[Install]
WantedBy=timers.target
EOF

systemctl daemon-reload
systemctl enable --now donus-bot >/dev/null
systemctl enable --now donus-bot-guncelle.timer >/dev/null
sleep 3
if systemctl is-active --quiet donus-bot; then
  echo ""
  echo "✅ Kurulum tamam. Bot çalışıyor."
  echo "   Şimdi Telegram'da botunuza /start yazın."
  echo "   Kayıtlar:  journalctl -u donus-bot -f"
  echo "   Ayarlar:   nano $KLASOR/ayarlar.json  (sonra: systemctl restart donus-bot)"
else
  echo "⚠️ Bot başlamadı. Ayrıntı: journalctl -u donus-bot -n 50"
fi
