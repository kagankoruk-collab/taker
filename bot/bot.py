#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Taker · Dönüş alarm botu
Sitedeki Dönüş kuralını (sürüm 25) tüm Binance USDT vadeli coinlerde canlı tarar
ve Telegram'a bildirim gönderir:

  SİNYAL   dönüş mumu oluştu → dipte limit alış, hedef, iptal seviyesi
  GİRİŞ    fiyat dibe değdi → hedefe limit satış koy
  HEDEF    hedefe ulaşıldı
  4 SAAT   giriş sonrası süre doldu → pozisyonu kapat
  İPTAL    giriş gelmeden fiyat tepe + mum boyuna çıktı → alış emrini sil
  SÜRE     giriş emri geçerliliği doldu → alış emrini sil

Ayarlar: ayarlar.json (yoksa varsayılanlar). Durum: durum.json.
Çalıştırma: python3 bot.py           (Telegram'a gönderir)
            python3 bot.py --deneme  (Telegram yerine ekrana yazar)
"""
import json, os, sys, time, math, threading, logging, urllib.parse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone, timedelta
from logging.handlers import RotatingFileHandler

import requests

SURUM = "1.0"
KLASOR = os.path.dirname(os.path.abspath(__file__))
AYAR_DOSYA = os.path.join(KLASOR, "ayarlar.json")
DURUM_DOSYA = os.path.join(KLASOR, "durum.json")
TR = timezone(timedelta(hours=3))
DENEME = "--deneme" in sys.argv

VARSAYILAN = {
    "telegram_token": "",
    "telegram_chat_id": "",          # boşsa bota /start yazan ilk kişi kaydedilir
    "zaman_dilimi": "1m",
    "esik_yuzde": 2.0,               # mum içi hareket eşiği
    "iptal_kurali": True,            # giriş öncesi tepe + mum boyu
    "giris_gecerlilik_saat": 24,     # alış emri bu kadar bekler
    "sure_siniri_saat": 4,           # girişten sonra hedef gelmezse kapat uyarısı
    "en_fazla_hacim_kati": None,     # örn. 5 → hacim katı 5'ten büyük sinyaller gönderilmez
    "en_az_24s_hacim_milyon": None,  # örn. 15 → son 24 saat hacmi 15 M USDT altındaki coinler atlanır
    "bildirimler": {"sinyal": True, "giris": True, "hedef": True, "sure": True,
                    "iptal": True, "suresi_doldu": True},
    "api_adresleri": ["https://fapi.binance.com", "https://www.binance.com"],
    "es_zamanli_istek": 12,
}
IV_MS = {"1m": 60_000, "3m": 180_000, "5m": 300_000, "15m": 900_000, "30m": 1_800_000,
         "1h": 3_600_000, "4h": 14_400_000, "1d": 86_400_000}
HACIM_N = 20
GECMIS = 32                          # sembol başına tutulan kapanmış mum

# ------------------------------------------------------------------ yardımcılar
def ayarlari_oku():
    a = json.loads(json.dumps(VARSAYILAN))
    if os.path.exists(AYAR_DOSYA):
        with open(AYAR_DOSYA, encoding="utf-8") as f:
            k = json.load(f)
        for key, val in k.items():
            if key == "bildirimler" and isinstance(val, dict): a["bildirimler"].update(val)
            else: a[key] = val
    if a["zaman_dilimi"] not in IV_MS: a["zaman_dilimi"] = "1m"
    return a

def kaydet_json(yol, veri):
    gecici = yol + ".tmp"
    with open(gecici, "w", encoding="utf-8") as f:
        json.dump(veri, f, ensure_ascii=False, indent=1)
    os.replace(gecici, yol)

def simdi_ms(): return int(time.time() * 1000)
def saat(ms): return datetime.fromtimestamp(ms / 1000, TR).strftime("%H:%M")
def tarih_saat(ms): return datetime.fromtimestamp(ms / 1000, TR).strftime("%d.%m %H:%M")
def yuzde(a, b): return (b / a - 1) * 100 if a else 0.0

def fiyat(x):
    if x == 0: return "0"
    b = max(0, 5 - int(math.floor(math.log10(abs(x)))))
    return f"{x:.{min(b, 10)}f}".rstrip("0").rstrip(".")

def nf(x, d=1): return f"{x:,.{d}f}".replace(",", "X").replace(".", ",").replace("X", ".")

def sure_yaz(dk):
    if dk < 120: return f"{dk:.0f} dk"
    if dk < 2880: return f"{dk/60:.0f} sa"
    return f"{dk/1440:.0f} gün"

def binance_link(sym): return f"https://www.binance.com/tr/futures/{urllib.parse.quote(sym)}"

# ------------------------------------------------------------------ kural (sitedeki referansMi + hacimKat)
def referans_mi(k, i, esik):
    c = k[i]
    if i < 6 or c["l"] <= 0: return False
    if (c["h"] - c["l"]) / c["l"] * 100 < esik: return False
    for j in range(i - 6, i - 1):
        if not (c["o"] < k[j]["c"]): return False
    for j in range(i - 2, i):
        if not (c["c"] > k[j]["h"]): return False
    dip = min(x["l"] for x in k[i - 5:i + 1])
    onceki = k[i - 1]
    if c["l"] == dip: return True
    if onceki["l"] == dip: return onceki["c"] < onceki["o"]
    return False

def hacim_kati(k, i):
    bas = max(0, i - HACIM_N)
    if i - bas < 5: return None
    ort = sum(x["q"] for x in k[bas:i]) / (i - bas)
    return k[i]["q"] / ort if ort > 0 else None

# ------------------------------------------------------------------ bot
class Bot:
    def __init__(self):
        self.a = ayarlari_oku()
        self.tf = self.a["zaman_dilimi"]; self.adim = IV_MS[self.tf]
        self.oturum = threading.local()
        self.kilit = threading.RLock()
        self.mumlar = {}            # sym -> kapanmış mum listesi
        self.hacim24 = {}           # sym -> son 24 saat USDT hacmi
        self.semboller = []
        self.api = self.a["api_adresleri"][0]
        self.son_tarama = 0; self.son_hata_uyari = 0; self.tarama_hata = 0
        self.durum = {"chat_id": str(self.a["telegram_chat_id"] or ""), "islemler": [],
                      "sessiz": False, "tg_offset": 0, "gunluk": {}}
        if os.path.exists(DURUM_DOSYA):
            try:
                with open(DURUM_DOSYA, encoding="utf-8") as f: self.durum.update(json.load(f))
            except Exception as e: log.warning("durum.json okunamadı: %s", e)
        if self.a["telegram_chat_id"]: self.durum["chat_id"] = str(self.a["telegram_chat_id"])

    # ---------------- HTTP
    def ses(self):
        if not hasattr(self.oturum, "s"):
            self.oturum.s = requests.Session()
            self.oturum.s.headers["User-Agent"] = "taker-donus-bot/" + SURUM
        return self.oturum.s

    def binance(self, yol, params, deneme=3):
        son_hata = None
        for n in range(deneme):
            for taban in [self.api] + [x for x in self.a["api_adresleri"] if x != self.api]:
                try:
                    r = self.ses().get(taban + yol, params=params, timeout=15)
                    if r.status_code == 200:
                        if taban != self.api:
                            log.info("API adresi değişti: %s", taban); self.api = taban
                        return r.json()
                    if r.status_code in (418, 429):
                        bekle = int(r.headers.get("Retry-After", "30")); log.warning("Binance limit, %s sn bekleniyor", bekle)
                        time.sleep(bekle); continue
                    if r.status_code == 400: return None      # geçersiz sembol vb.
                    son_hata = f"HTTP {r.status_code}"
                except requests.RequestException as e:
                    son_hata = type(e).__name__
            time.sleep(1 + n)
        raise RuntimeError(f"Binance'e ulaşılamadı ({son_hata})")

    @staticmethod
    def mum(x):
        return {"t": int(x[0]), "o": float(x[1]), "h": float(x[2]), "l": float(x[3]),
                "c": float(x[4]), "q": float(x[7])}

    # ---------------- Telegram
    def gonder(self, metin, sessiz_gec=False):
        if DENEME or not self.a["telegram_token"]:
            print("\n" + "─" * 40 + "\n" + metin.replace("<b>", "").replace("</b>", ""), flush=True); return
        if not self.durum["chat_id"]:
            log.info("chat_id yok, mesaj gönderilmedi (bota /start yazın)"); return
        if self.durum.get("sessiz") and not sessiz_gec: return
        try:
            self.ses().post(f"https://api.telegram.org/bot{self.a['telegram_token']}/sendMessage",
                            json={"chat_id": self.durum["chat_id"], "text": metin, "parse_mode": "HTML",
                                  "disable_web_page_preview": True}, timeout=15)
        except requests.RequestException as e:
            log.warning("Telegram gönderilemedi: %s", e)

    def telegram_dinle(self):
        if DENEME or not self.a["telegram_token"]: return
        url = f"https://api.telegram.org/bot{self.a['telegram_token']}"
        s = requests.Session()
        while True:
            try:
                r = s.get(url + "/getUpdates", params={"timeout": 50, "offset": self.durum.get("tg_offset", 0)}, timeout=60).json()
                for u in r.get("result", []):
                    self.durum["tg_offset"] = u["update_id"] + 1
                    m = u.get("message") or {}
                    chat = str((m.get("chat") or {}).get("id", "")); metin = (m.get("text") or "").strip()
                    if not chat or not metin: continue
                    with self.kilit:
                        if not self.durum["chat_id"] and metin.startswith("/start"):
                            self.durum["chat_id"] = chat; self.kaydet()
                            self.gonder("✅ Bu sohbet kaydedildi. Bildirimler buraya gelecek.\n/yardim ile komutları görebilirsin.", True)
                            continue
                    if chat != self.durum["chat_id"]: continue
                    self.komut(metin.split()[0].split("@")[0].lower())
                with self.kilit: self.kaydet()
            except Exception as e:
                log.warning("Telegram dinleme hatası: %s", e); time.sleep(5)

    def komut(self, k):
        if k in ("/start", "/yardim", "/help"):
            self.gonder("<b>Komutlar</b>\n/durum – bot çalışıyor mu, bugünün özeti\n/liste – bekleyen ve açık işlemler\n"
                        "/ayarlar – kural ve bildirim ayarları\n/sessiz – bildirimleri durdur\n/ac – bildirimleri aç", True)
        elif k == "/durum": self.gonder(self.durum_metni(), True)
        elif k == "/liste": self.gonder(self.liste_metni(), True)
        elif k == "/ayarlar": self.gonder(self.ayar_metni(), True)
        elif k == "/sessiz":
            self.durum["sessiz"] = True; self.gonder("🔕 Bildirimler durduruldu. Tarama devam ediyor. /ac ile açabilirsin.", True)
        elif k == "/ac":
            self.durum["sessiz"] = False; self.gonder("🔔 Bildirimler açık.", True)

    # ---------------- metinler
    def gun_say(self, anahtar):
        g = datetime.now(TR).strftime("%Y-%m-%d")
        gs = self.durum["gunluk"]
        for eski in [x for x in gs if x != g]: gs.pop(eski)
        gs.setdefault(g, {}); gs[g][anahtar] = gs[g].get(anahtar, 0) + 1

    def durum_metni(self):
        with self.kilit:
            isl = self.durum["islemler"]
            bek = sum(1 for x in isl if x["d"] == "bekliyor"); acik = sum(1 for x in isl if x["d"] == "acik")
            g = self.durum["gunluk"].get(datetime.now(TR).strftime("%Y-%m-%d"), {})
        fark = (simdi_ms() - self.son_tarama) / 1000 if self.son_tarama else None
        durum = "✅ çalışıyor" if fark is not None and fark < 3 * self.adim / 1000 + 60 else "⚠️ tarama gecikiyor"
        return (f"<b>Dönüş botu</b> {durum}\nSon tarama: {saat(self.son_tarama) if self.son_tarama else '-'} · {len(self.semboller)} coin · {self.tf}\n"
                f"Bekleyen alış: {bek} · Açık işlem: {acik}\n"
                f"Bugün: {g.get('sinyal',0)} sinyal · {g.get('giris',0)} giriş · {g.get('hedef',0)} hedef · "
                f"{g.get('sure',0)} süre doldu · {g.get('iptal',0)} iptal" + ("\n🔕 Bildirimler kapalı" if self.durum.get("sessiz") else ""))

    def liste_metni(self):
        with self.kilit: isl = list(self.durum["islemler"])
        if not isl: return "Bekleyen ya da açık işlem yok."
        satir = []
        for x in sorted(isl, key=lambda x: x["t"]):
            if x["d"] == "acik":
                satir.append(f"🟢 <b>{x['sym']}</b> açık · giriş {fiyat(x['dip'])} → hedef {fiyat(x['hedef'])} · süre sınırı {saat(x['giris_t'] + self.a['sure_siniri_saat']*3_600_000)}")
            else:
                satir.append(f"🟡 <b>{x['sym']}</b> alış {fiyat(x['dip'])} · hedef {fiyat(x['hedef'])} · sinyal {tarih_saat(x['t'])}")
        return "\n".join(satir[:60]) + (f"\n… ve {len(satir)-60} tane daha" if len(satir) > 60 else "")

    def ayar_metni(self):
        a = self.a; b = a["bildirimler"]
        return (f"<b>Kural</b>: Dönüş · {self.tf} · eşik %{nf(a['esik_yuzde'])}\n"
                f"İptal kuralı: {'açık' if a['iptal_kurali'] else 'kapalı'} · giriş emri {a['giris_gecerlilik_saat']} sa · süre sınırı {a['sure_siniri_saat']} sa\n"
                f"Hacim katı en fazla: {a['en_fazla_hacim_kati'] or '-'} · 24 sa hacim en az: {a['en_az_24s_hacim_milyon'] or '-'} M\n"
                f"Bildirimler: " + ", ".join(k for k, v in b.items() if v))

    # ---------------- veri
    def sembolleri_yukle(self):
        ex = self.binance("/fapi/v1/exchangeInfo", {})
        s = sorted(x["symbol"] for x in ex["symbols"]
                   if x.get("quoteAsset") == "USDT" and x.get("contractType") == "PERPETUAL" and x.get("status") == "TRADING")
        if s: self.semboller = s
        try:
            t = self.binance("/fapi/v1/ticker/24hr", {})
            self.hacim24 = {x["symbol"]: float(x.get("quoteVolume", 0)) for x in t}
        except Exception as e:
            log.warning("24 saatlik hacim alınamadı: %s", e)
        log.info("%d sembol", len(self.semboller))

    def mumlari_cek(self, sym, limit):
        d = self.binance("/fapi/v1/klines", {"symbol": sym, "interval": self.tf, "limit": limit})
        return [self.mum(x) for x in d] if d else []

    # ---------------- işlem durumu
    def kaydet(self): kaydet_json(DURUM_DOSYA, self.durum)

    def bildir(self, tur, metin):
        with self.kilit:
            self.gun_say(tur)
            if self.a["bildirimler"].get(tur, True): self.gonder(metin)

    def yeni_sinyal(self, sym, k, i):
        c, onc = k[i], k[i - 1]
        dip = min(c["l"], onc["l"]); hedef = c["c"]
        if dip <= 0 or hedef <= dip: return
        hk = hacim_kati(k, i)
        if self.a["en_fazla_hacim_kati"] and hk and hk > float(self.a["en_fazla_hacim_kati"]): return
        if self.a["en_az_24s_hacim_milyon"] and self.hacim24.get(sym, 0) < float(self.a["en_az_24s_hacim_milyon"]) * 1e6: return
        with self.kilit:
            if any(x["sym"] == sym and x["t"] == c["t"] for x in self.durum["islemler"]): return
            isl = {"sym": sym, "t": c["t"], "d": "bekliyor", "dip": dip, "hedef": hedef,
                   "iptal": c["h"] + (c["h"] - c["l"]), "son": c["t"], "hk": hk,
                   "bitis": c["t"] + self.adim + int(self.a["giris_gecerlilik_saat"] * 3_600_000)}
            self.durum["islemler"].append(isl)
        kar = yuzde(dip, hedef); mum = (c["h"] - c["l"]) / c["l"] * 100
        self.bildir("sinyal",
            f"🟡 <b>SİNYAL · {sym}</b> · {self.tf} · {saat(c['t'])} mumu\n"
            f"Alış limit: <b>{fiyat(dip)}</b>\nHedef: <b>{fiyat(hedef)}</b> (+%{nf(kar)})\n"
            + (f"İptal seviyesi: {fiyat(isl['iptal'])}\n" if self.a["iptal_kurali"] else "")
            + f"Mum %{nf(mum)} · hacim {nf(hk) + '×' if hk else '-'}\n"
            f"Alış emri geçerliliği: {tarih_saat(isl['bitis'])}\n{binance_link(sym)}")

    def islemi_ilerlet(self, isl, m, kapanmis):
        """Bir mumu işleme uygula. kapanmis=False ise mum henüz oluşuyor (hızlı kontrol)."""
        sym = isl["sym"]
        if isl["d"] == "bekliyor":
            dipe = m["l"] <= isl["dip"]
            iptale = self.a["iptal_kurali"] and m["h"] >= isl["iptal"]
            if iptale and (not dipe or (kapanmis and m["c"] < m["o"])):
                isl["d"] = "iptal"
                self.bildir("iptal", f"✕ <b>İPTAL · {sym}</b>\nFiyat {fiyat(isl['iptal'])} seviyesine çıktı, giriş gelmedi.\n"
                                     f"Alış emrini ({fiyat(isl['dip'])}) sil.")
                return
            if dipe:
                isl["d"] = "acik"; isl["giris_t"] = max(m["t"], simdi_ms() - 1000 if not kapanmis else m["t"]); isl["giris_mum"] = m["t"]
                bit = isl["giris_t"] + int(self.a["sure_siniri_saat"] * 3_600_000)
                self.bildir("giris", f"🟢 <b>GİRİŞ · {sym}</b>\nFiyat dibe değdi: <b>{fiyat(isl['dip'])}</b>\n"
                                     f"Hedefe limit satış koy: <b>{fiyat(isl['hedef'])}</b> (+%{nf(yuzde(isl['dip'], isl['hedef']))})\n"
                                     f"Süre sınırı: {saat(bit)}\n{binance_link(sym)}")
        if isl["d"] == "acik" and kapanmis:
            if m["t"] >= isl["giris_mum"] and m["h"] >= isl["hedef"]:
                isl["d"] = "hedef"
                dk = (m["t"] + self.adim - isl["giris_t"]) / 60_000
                self.bildir("hedef", f"✅ <b>HEDEF · {sym}</b> +%{nf(yuzde(isl['dip'], isl['hedef']))}\n"
                                     f"Giriş {saat(isl['giris_t'])} → hedef {saat(m['t'] + self.adim)} ({sure_yaz(max(1, dk))})")

    def sure_kontrol(self):
        sinir = int(self.a["sure_siniri_saat"] * 3_600_000); su = simdi_ms()
        for isl in self.durum["islemler"]:
            if isl["d"] == "acik" and su >= isl["giris_t"] + sinir:
                isl["d"] = "sure"
                k = self.mumlar.get(isl["sym"]); son = k[-1]["c"] if k else None
                try:
                    son = float(self.binance("/fapi/v1/ticker/price", {"symbol": isl["sym"]})["price"])
                except Exception: pass
                kz = f" · şu an {fiyat(son)} ({'+' if son >= isl['dip'] else ''}%{nf(yuzde(isl['dip'], son))})" if son else ""
                self.bildir("sure", f"⏱ <b>{self.a['sure_siniri_saat']} SAAT DOLDU · {isl['sym']}</b>\nHedef ({fiyat(isl['hedef'])}) gelmedi{kz}\n"
                                    f"Pozisyonu kapat, hedef emrini sil.\n{binance_link(isl['sym'])}")
            elif isl["d"] == "bekliyor" and su >= isl["bitis"]:
                isl["d"] = "suresi_doldu"
                self.bildir("suresi_doldu", f"⌛ <b>SÜRESİ DOLDU · {isl['sym']}</b>\n{self.a['giris_gecerlilik_saat']} saatte giriş gelmedi. "
                                            f"Alış emrini ({fiyat(isl['dip'])}) sil.")
        self.durum["islemler"] = [x for x in self.durum["islemler"] if x["d"] in ("bekliyor", "acik")]

    # ---------------- tarama döngüsü
    def ilk_yukleme(self):
        log.info("Geçmiş mumlar yükleniyor…")
        def f(sym):
            try:
                k = self.mumlari_cek(sym, GECMIS + 1)
                if k: self.mumlar[sym] = [x for x in k if x["t"] + self.adim <= simdi_ms()][-GECMIS:]
            except Exception as e: log.warning("%s: %s", sym, e)
        with ThreadPoolExecutor(self.a["es_zamanli_istek"]) as p: list(p.map(f, self.semboller))
        # bot kapalıyken kaçan mumları bekleyen/açık işlemlere uygula
        with self.kilit:
            for isl in self.durum["islemler"]:
                for m in self.mumlar.get(isl["sym"], []):
                    if m["t"] > isl["son"] and isl["d"] in ("bekliyor", "acik"):
                        self.islemi_ilerlet(isl, m, True); isl["son"] = m["t"]
            self.sure_kontrol(); self.kaydet()

    def tara(self):
        su = simdi_ms()
        def f(sym):
            try:
                k = self.mumlari_cek(sym, 3)
                return sym, [x for x in k if x["t"] + self.adim <= su]
            except Exception as e:
                return sym, None
        with ThreadPoolExecutor(self.a["es_zamanli_istek"]) as p: sonuc = list(p.map(f, self.semboller))
        basarili = 0
        for sym, yeni in sonuc:
            if yeni is None: continue
            basarili += 1
            k = self.mumlar.setdefault(sym, [])
            son_t = k[-1]["t"] if k else 0
            eklenen = [m for m in yeni if m["t"] > son_t]
            if k and eklenen and eklenen[0]["t"] != son_t + self.adim:
                # arada kaçan mum var: geçmişi yeniden çek ki kural bitişik mumlarla çalışsın
                try:
                    tam = [x for x in self.mumlari_cek(sym, GECMIS + 1) if x["t"] + self.adim <= su]
                    eklenen = [m for m in tam if m["t"] > son_t]
                    k[:] = [m for m in tam if m["t"] <= son_t] or k
                except Exception: pass
            for m in eklenen:
                k.append(m)
                if len(k) > GECMIS: del k[0]
                # önce bu coindeki bekleyen/açık işlemler, sonra yeni sinyal
                with self.kilit:
                    for isl in self.durum["islemler"]:
                        if isl["sym"] == sym and isl["d"] in ("bekliyor", "acik") and m["t"] > isl["son"]:
                            self.islemi_ilerlet(isl, m, True); isl["son"] = m["t"]
                i = len(k) - 1
                if referans_mi(k, i, float(self.a["esik_yuzde"])): self.yeni_sinyal(sym, k, i)
        with self.kilit:
            self.sure_kontrol(); self.kaydet()
        if basarili >= 0.8 * max(1, len(self.semboller)):
            self.son_tarama = su
            if self.tarama_hata and self.son_hata_uyari:
                self.gonder("✅ Tarama yeniden çalışıyor.", True); self.son_hata_uyari = 0
            self.tarama_hata = 0
        else:
            self.tarama_hata += 1
            log.warning("Tarama eksik: %d/%d", basarili, len(self.semboller))
        return basarili

    def hizli_kontrol(self):
        """Bekleyen işlemlerin oluşmakta olan mumunu kontrol et (giriş / iptal erken haber)."""
        with self.kilit: bek = [x for x in self.durum["islemler"] if x["d"] == "bekliyor"]
        if not bek: return
        semb = sorted({x["sym"] for x in bek})
        def f(sym):
            try: return sym, self.mumlari_cek(sym, 1)
            except Exception: return sym, None
        with ThreadPoolExecutor(self.a["es_zamanli_istek"]) as p: sonuc = dict(p.map(f, semb))
        with self.kilit:
            for isl in self.durum["islemler"]:
                k = sonuc.get(isl["sym"])
                if isl["d"] == "bekliyor" and k and k[-1]["t"] > isl["son"]:
                    self.islemi_ilerlet(isl, k[-1], False)
            self.durum["islemler"] = [x for x in self.durum["islemler"] if x["d"] in ("bekliyor", "acik")]
            self.kaydet()

    def calis(self):
        log.info("Dönüş botu %s başlıyor (%s, eşik %%%s)%s", SURUM, self.tf, self.a["esik_yuzde"], " [deneme]" if DENEME else "")
        self.sembolleri_yukle(); self.ilk_yukleme()
        threading.Thread(target=self.telegram_dinle, daemon=True).start()
        self.gonder(f"🤖 Dönüş botu başladı · {len(self.semboller)} coin · {self.tf} · eşik %{nf(self.a['esik_yuzde'])}"
                    + (f" · {len(self.durum['islemler'])} işlem takipte" if self.durum["islemler"] else ""), True)
        son_sembol = time.time()
        while True:
            try:
                # bir sonraki mum kapanışını 3 sn payla bekle, arada bekleyenleri hızlı kontrol et
                hedef_an = (simdi_ms() // self.adim + 1) * self.adim + 3000
                while simdi_ms() < hedef_an - 15_000:
                    time.sleep(15)
                    try: self.hizli_kontrol()
                    except Exception as e: log.warning("hızlı kontrol: %s", e)
                time.sleep(max(0, (hedef_an - simdi_ms()) / 1000))
                if time.time() - son_sembol > 6 * 3600:
                    self.sembolleri_yukle(); son_sembol = time.time()
                    for s in self.semboller:
                        if s not in self.mumlar:
                            try: self.mumlar[s] = self.mumlari_cek(s, GECMIS + 1)[:-1]
                            except Exception: pass
                t0 = time.time(); n = self.tara()
                log.info("tarama: %d coin, %.1f sn, takipte %d", n, time.time() - t0, len(self.durum["islemler"]))
                if self.tarama_hata >= 5 and not self.son_hata_uyari:
                    self.gonder("⚠️ Binance'ten veri alınamıyor, tarama aksıyor. Bot denemeye devam ediyor.", True)
                    self.son_hata_uyari = time.time()
            except KeyboardInterrupt:
                raise
            except Exception as e:
                log.exception("döngü hatası: %s", e); time.sleep(10)

# ------------------------------------------------------------------ kurulum yardımcısı
def kur():
    print("Telegram'da @BotFather'ın verdiği bot anahtarını (token) yapıştırın.")
    while True:
        try: tok = input("Token: ").strip()
        except (EOFError, KeyboardInterrupt): print("\nKurulum iptal edildi."); sys.exit(1)
        try:
            r = requests.get(f"https://api.telegram.org/bot{tok}/getMe", timeout=15).json()
        except requests.RequestException as e:
            print("Telegram'a ulaşılamadı:", e); continue
        if r.get("ok"):
            print("Bot bulundu: @" + r["result"]["username"]); break
        print("Bu anahtar geçersiz görünüyor, tekrar deneyin.")
    a = {}
    if os.path.exists(AYAR_DOSYA):
        with open(AYAR_DOSYA, encoding="utf-8") as f: a = json.load(f)
    a["telegram_token"] = tok
    kaydet_json(AYAR_DOSYA, a)
    print("Kaydedildi. Bot çalışınca Telegram'da botunuza /start yazın.")

# ------------------------------------------------------------------ giriş
log = logging.getLogger("donus")
if __name__ == "__main__" and "--kur" in sys.argv:
    kur(); sys.exit(0)
if __name__ == "__main__":
    log.setLevel(logging.INFO)
    fmt = logging.Formatter("%(asctime)s %(levelname)s %(message)s", "%Y-%m-%d %H:%M:%S")
    for h in (logging.StreamHandler(), RotatingFileHandler(os.path.join(KLASOR, "bot.log"), maxBytes=2_000_000, backupCount=3, encoding="utf-8")):
        h.setFormatter(fmt); log.addHandler(h)
    try:
        Bot().calis()
    except KeyboardInterrupt:
        log.info("durduruldu")
