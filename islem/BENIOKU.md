# V mumu işlem programı (sürüm 2.3 · 1 dakika)

Binance USDT-M vadelilerde **1 dakikalık V mumu** kuralıyla **gerçek emir** açan program. Telegram'dan yönetilir. Piyasa verisi Binance websocket'inden anlık gelir; ek paket gerekmez.

## Ne yapar
| Adım | Ne olur |
|---|---|
| 🟡 Sinyal | Her 1 dk mum kapanınca tüm kripto coinlerde V mumu aranır: mum içi hareket ≥ %2, kapanış önceki 2 mumun tepesinin üstünde, dip son 10 mumun en düşüğü. |
| Filtre | V mumu hacmi 1 milyon $'ın altında · coin son 24 saatte %18'den az yükselmiş · Binance'te spot ya da vadeli kaldırma (delist) duyurusu yok. |
| 🔪 Bıçak | Aynı coinde son 3 saatte dibi yeni dipten %3'ten fazla yüksek bir V mumu olduysa girilmez: coin basamak basamak düşüyor demektir (hack, balina satışı, kilit açılımı). |
| 💸 Fonlama | Coinin son ödenmiş fonlama oranı −%0,20 ya da daha düşükse girilmez: açığa satış kalabalık, düşüş genelde sürüyor. |
| 🟢 Giriş | Dibe tek limit alış konur (işlem başı tutar). Dolunca V kapanışına hedef satış (sadece azaltma) konur. |
| ✕ İptal | Giriş olmadan fiyat V tepesi + mum boyuna çıkarsa ya da dibe %0,2 yaklaşıp değmeden hedefe çıkarsa alış emri silinir. |
| ➕ Ekleme | Açık işlem 15 dk mum kapanışında dibin %10 altındaysa ve hacim tükenişi varsa (son 2 saatte bir 15 dk mumun hacmi önceki 20 mumun ortalamasının 3 katına çıkmış, girişten bu yana en düşük fiyat o 2 saatte görülmüş, son mumun hacmi ortalamanın altına inmiş) işlem tutarı kadar piyasa alışı eklenir. Hedef ve stop emirleri yeni miktarla yeniden konur; hedef fiyatı değişmez. İşlem başına bir kez. |
| ✅ Hedef | V mumunun kapanışında kâr alır. |
| ⏱ Süre | Girişten 24 saat sonra hedefe varmadıysa piyasa fiyatından kapanır. |
| 🛑 Stop | Girişle birlikte girişin %60 altına sadece azaltma yönünde stop-piyasa emri konur (Binance koşullu emir servisi). Hedef ya da süre ile kapanınca stop silinir. |
| 🔟 Sınır | Aynı anda en fazla 10 açık işlem. 10 dolunca dolmamış alış emirleri silinir, yer açılınca geri konur. 10 doluyken dibe değen kurulum atlanır. Aynı anda birkaç emir dolup 10 aşılırsa en son açılan fazla işlem hemen kapatılır. |

Kaldırma duyuruları 2 dakikada bir Binance duyurularından ve saatte bir vadeli sözleşme listesinden kontrol edilir. Duyuru gelen coinde bekleyen kurulumlar iptal edilir, yeni işlem açılmaz; açık işlem kurala göre devam eder.

Program Binance'teki pozisyonlarla dakikada bir karşılaştırma yapar; elle kapattığın pozisyonları fark edip takipten çıkarır ve bildirir.

## Telegram komutları
- `/durum` bakiye, açık işlem sayısı, bekleyen kurulumlar, bugünün özeti, piyasa bağlantısı
- `/pozisyonlar` açık işlemler ve bekleyen kurulumlar
- `/ayarlar` tüm ayarlar
- `/ayar <ad> <değer>` ayar değiştir
  - `/ayar tutar 100` işlem başı 100 $ pozisyon · `/ayar tutar oto` bakiye ÷ bölen
  - `/ayar bolen 20`
  - `/ayar kaldirac 10`
  - `/ayar marj cross` ya da `/ayar marj izole`
  - `/ayar maks 10` aynı anda en fazla açık işlem
  - `/ayar stop 60` stop seviyesi (girişin yüzde kaç altı) · `/ayar stop kapali`
  - `/ayar bicak acik` ya da `/ayar bicak kapali`
  - `/ayar fonlama acik` ya da `/ayar fonlama kapali`
  - `/ayar ekleme acik` ya da `/ayar ekleme kapali` (tükeniş eklemesi)
- `/baslat` yeni sinyallerde işlem açmaya başla (ilk açılışta kapalıdır)
- `/durdur` yeni işlem açma, bekleyen alış emirlerini sil; açık işlemler kurala göre devam eder
- `/kapat EVET` tüm emirleri sil, tüm program pozisyonlarını piyasa fiyatından kapat
- `/sessiz` · `/ac` kurulum ve iptal bildirimlerini kapat / aç (bunlar dakikada bir toplu gelir)
- `/guncelle` programı GitHub'dan güncelle

## Güvenlik ve risk
- Binance API anahtarında **para çekme izni kapalı** olmalı (program açıksa kabul etmez), sadece **vadeli işlem izni** açık ve anahtar **sunucunun IP adresine kilitli** olmalı.
- Anahtarlar sadece sunucudaki `ayarlar.json` dosyasında durur (sadece program kullanıcısı okuyabilir). Kimseyle paylaşmayın.
- Backtest (2020 – Aralık 2026, işlem başı 100 $, en fazla 10 işlem, bıçak + fonlama filtresi, %60 stop ve tükeniş eklemesi ile): tek işlemde en büyük zarar ~110 $ (eklemeli işlem stopa giderse), açık pozisyonların anlık en büyük toplam zararı ~360 $, gerçekleşen en derin geri çekilme ~280 $. Aynı anda en fazla 10 ekleme olabilir (+1.000 $ pozisyon). Bekleyen alış emirleri de teminat ayırır (en fazla 40 emir). İşlem başı 100 $ için kasada en az 1.000 $ önerilir; tutarı artırırsanız aynı oranda artırın.

## Sürüm 2.2'den geçiş
Telegram'da `/guncelle` yeterli. Tükeniş eklemesi varsayılan olarak açık gelir; kapatmak için `/ayar ekleme kapali`.

## Sürüm 2.1'den geçiş
Telegram'da `/guncelle` yeterli. Fonlama filtresi varsayılan olarak açık gelir.

## Sürüm 2.0'dan geçiş
Telegram'da `/guncelle` yeterli. Bıçak filtresi ve %60 stop varsayılan olarak açık gelir; açık işlemlere stop, programın ilk döngüsünde eklenir.

## Sürüm 1'den geçiş
Sunucuda 1.x çalışıyorsa Telegram'da `/guncelle` yeterli. API anahtarları ve Telegram bağlantısı korunur; ayarlar yeni sistemin başlangıç değerlerine (100 $ · 10x cross · en fazla 10 işlem) döner. Sonra `/ayarlar` ile kontrol edip `/baslat` yazın.

## Kurulum (yeni sunucu)
Ubuntu 22.04/24.04 sunucu, Avrupa konumu (Binance ABD'yi engelliyor). Sunucuda root olarak:
```
curl -fsSL https://raw.githubusercontent.com/kagankoruk-collab/taker/main/islem/kur.sh | bash
```
Telegram token, Binance API Key ve Secret Key sorulur. Bitince Telegram'da botunuza `/start`, sonra `/durum`, hazır olunca `/baslat` yazın.

- Kayıtlar: `journalctl -u taker-islem -f`
- Durdurmak: `systemctl stop taker-islem` · başlatmak: `systemctl start taker-islem`
