# V mumu işlem programı

Binance USDT-M vadelilerde 15 dakikalık V mumu kuralıyla **gerçek emir** açan program. Telegram'dan yönetilir.

## Ne yapar
| Adım | Ne olur |
|---|---|
| 🟡 Sinyal | 15 dk mum kapanınca tüm kripto coinlerde V mumu aranır (dip, son 10 mumun en düşüğü olmalı). Bulununca dibe %20'lik limit alış konur. |
| 🟢 Giriş | Alış dolunca V kapanışına hedef satış (sadece azaltma) konur; bir sonraki kademe kurulur. |
| Kademeler | %20 dipte → dolunca %60 dibin %20 altında → dolunca %20 dibin %30 altında. |
| ✅ Hedef | Her kademe V mumunun kapanışında kâr alır. |
| ⏱ Süre | Bir kademe girişinden 7 gün sonra hedefe varmadıysa piyasa fiyatından kapanır. |
| ✕ İptal | Giriş olmadan fiyat V tepesi + mum boyuna çıkarsa alış emri silinir. İlk kademe kapanınca dolmamış derin emirler silinir. |

Program dakikada bir Binance'teki pozisyonlarla karşılaştırma yapar; elle kapattığın pozisyonları fark edip takipten çıkarır ve bildirir.

Binance çoğu coinde fiyatın %15'inden uzak limit emri kabul etmediği için derin alışlar ve hedef satışlar fiyat yaklaşınca konur. Program fiyatları 5 saniyede bir izler.

## Telegram komutları
- `/durum` bakiye, açık pozisyon, sınır kullanımı, bugünün özeti
- `/pozisyonlar` takipteki işlemler
- `/ayarlar` tüm ayarlar
- `/ayar <ad> <değer>` ayar değiştir
  - `/ayar tutar 50` sinyal başına toplam 50 $ · `/ayar tutar oto` bakiye ÷ bölen
  - `/ayar bolen 40`
  - `/ayar kaldirac 10`
  - `/ayar marj cross` ya da `/ayar marj izole`
  - `/ayar sinir 1.5` açık pozisyon + bekleyen alışlar en fazla cüzdan bakiyesinin 1,5 katı
  - `/ayar kademe 0:20,20:60,30:20` seviye:pay
  - `/ayar sure 7` gün
  - `/ayar esik 5` · `/ayar tepe 2` · `/ayar iptal ac`
- `/baslat` yeni sinyallerde işlem açmaya başla (ilk açılışta kapalıdır). Başlarken son 7 günün sinyallerini de kurallara göre oynatır: girişi bekleyenlere dip emri koyar, kurallara göre açık olması gereken ve fiyatı dibin altında olanlara hemen katılır (süreler asıl girişten sayılır). Kârdaki açık işlemlere girmez.
- `/gecmis` aynı geçmiş kontrolünü elle çalıştırır (program kapalı kaldıysa kaçan sinyaller için; açılışta da kendiliğinden çalışır). Elle kapattığın işlemlere tekrar girmez.
- `/gecmis yeniden` aynısı, elle kapattığın (Binance'ten, /kapat ile ya da emri silerek) ve kurala göre hâlâ geçerli olan işlemlere de yeniden girer
- `/durdur` yeni işlem açma; açık işlemler kurallara göre devam eder
- `/kapat EVET` tüm emirleri sil, tüm program pozisyonlarını piyasa fiyatından kapat
- `/sessiz` · `/ac` sinyal ve iptal bildirimlerini kapat / aç
- `/guncelle` programı GitHub'dan güncelle

## Güvenlik
- Binance API anahtarında **para çekme izni kapalı** olmalı (program açıksa kabul etmez), sadece **vadeli işlem izni** açık ve anahtar **sunucunun IP adresine kilitli** olmalı.
- Anahtarlar sadece sunucudaki `ayarlar.json` dosyasında durur (sadece program kullanıcısı okuyabilir). Kimseyle paylaşmayın.
- Backtest'e göre sinyal başına 25 $ ile en kötü anlık toplam zarar yaklaşık 465 $ oldu (23 Mayıs 2021). Önerilen bakiye sinyal tutarının 40 katı.

## Kurulum
Ubuntu 22.04/24.04 sunucu, Avrupa konumu (Binance ABD'yi engelliyor). Sunucuda root olarak:
```
curl -fsSL https://raw.githubusercontent.com/kagankoruk-collab/taker/main/islem/kur.sh | bash
```
Telegram token, Binance API Key ve Secret Key sorulur. Bitince Telegram'da botunuza `/start`, sonra `/durum`, hazır olunca `/baslat` yazın.

- Kayıtlar: `journalctl -u taker-islem -f`
- Durdurmak: `systemctl stop taker-islem` · başlatmak: `systemctl start taker-islem`
