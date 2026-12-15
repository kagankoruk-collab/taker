# Dönüş alarm botu

Sitedeki Dönüş kuralını (sürüm 25) tüm Binance USDT vadeli coinlerde her dakika tarar ve Telegram'a yazar.

| Bildirim | Ne zaman | Ne yapmalı |
|---|---|---|
| 🟡 SİNYAL | Dönüş mumu kapandı | Verilen dip fiyatına limit alış koy |
| 🟢 GİRİŞ | Fiyat dibe değdi | Hedefe limit satış koy |
| ✅ HEDEF | Hedefe ulaşıldı | — |
| ⏱ 4 SAAT DOLDU | Girişten 4 saat sonra hedef gelmedi | Pozisyonu kapat, hedef emrini sil |
| ✕ İPTAL | Giriş gelmeden fiyat tepe + mum boyuna çıktı | Alış emrini sil |
| ⌛ SÜRESİ DOLDU | 24 saatte giriş gelmedi | Alış emrini sil |

Telegram komutları: `/durum`, `/liste`, `/ayarlar`, `/sessiz`, `/ac`, `/yardim`

## 1. Telegram botunu oluştur
1. Telegram'da **@BotFather**'ı aç, `/newbot` yaz.
2. Bir isim ve sonu `bot` ile biten bir kullanıcı adı ver.
3. Verdiği **token**'ı sakla (kimseyle paylaşma).

## 2a. Sunucuya kurulum (önerilen, 7/24)
Ubuntu 22.04/24.04, Almanya gibi bir Avrupa konumu (Binance ABD'yi engelliyor).

Bilgisayarda PowerShell aç:
```
ssh root@SUNUCU_IP
```
Sunucuda tek komut:
```
curl -fsSL https://raw.githubusercontent.com/kagankoruk-collab/taker/main/bot/kur.sh | bash
```
Token sorulunca yapıştır. Bitince Telegram'da botuna `/start` yaz.

- Bot GitHub'daki `bot.py` değişince 30 dakika içinde kendini günceller.
- Kayıtlar: `journalctl -u donus-bot -f`
- Ayar değiştirmek: `nano /opt/donus-bot/ayarlar.json` → `systemctl restart donus-bot`

## 2b. Windows bilgisayarda çalıştırma
1. `windows/baslat.bat` dosyasını boş bir klasöre indir, çift tıkla.
2. Token sorulunca yapıştır, sonra Telegram'da botuna `/start` yaz.
3. Pencere açık kaldığı sürece çalışır. Bilgisayar uyursa bildirim gelmez.
4. Açılışta otomatik başlasın istersen: `Win+R` → `shell:startup` → `baslat.bat`'ın kısayolunu oraya koy.

## Ayarlar (`ayarlar.json`)
`ayarlar.ornek.json` dosyasındaki alanlar. Önemlileri:
- `esik_yuzde`: mum içi hareket eşiği (varsayılan 2)
- `zaman_dilimi`: `1m`, `5m`, `15m`, `1h` …
- `iptal_kurali`, `giris_gecerlilik_saat`, `sure_siniri_saat`
- `en_fazla_hacim_kati`, `en_az_24s_hacim_milyon`: isteğe bağlı filtreler
- `bildirimler`: hangi bildirimlerin geleceği (true/false)
