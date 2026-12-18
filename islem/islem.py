#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Taker · V mumu işlem botu (Binance USDT-M vadeli)

Kural (15 dk, backtest ile aynı):
  V mumu  : mum içi hareket ≥ eşik (%5), kapanış önceki 2 mumun tepesinin üstünde,
            mumun ya da bir önceki mumun iğnesi son 10 mumun en düşüğü (önceki mumsa kırmızı olmalı)
  Dip     : min(V mumu dibi, önceki mumun dibi)        Hedef: V mumunun kapanışı
  İptal   : giriş olmadan fiyat V tepesi + mum boyuna çıkarsa alış emri silinir
  Kademe  : %20 dipte · dolunca %60 dibin %20 altında · dolunca %20 dibin %30 altında (ayarlanabilir)
  Çıkış   : her kademe hedefte (limit, sadece azaltma) ya da kendi girişinden 7 gün sonra piyasa fiyatından
  Pencere : ilk kademe kapanınca dolmamış derin emirler silinir

Binance limit emirleri anlık fiyatın belli bir bandı dışında kabul etmiyor (çoğu coinde %15).
Bu yüzden derin alışlar ve hedef satışları fiyat banda girince konur; program 5 saniyede bir fiyatları izler.

Çalıştırma : python3 islem.py          (gerçek emir)
Kurulum    : python3 islem.py --kur    (Telegram ve Binance anahtarlarını sorar, ayarlar.json'a yazar)
"""
import json, os, sys, time, hmac, hashlib, math, threading, logging, urllib.parse, getpass, random, string, traceback
from decimal import Decimal, ROUND_DOWN, ROUND_UP
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone, timedelta
from logging.handlers import RotatingFileHandler

import requests

SURUM = "1.4"
KLASOR = os.path.dirname(os.path.abspath(__file__))
AYAR_DOSYA = os.path.join(KLASOR, "ayarlar.json")
DURUM_DOSYA = os.path.join(KLASOR, "durum.json")
KAYNAK = "https://raw.githubusercontent.com/kagankoruk-collab/taker/main/islem/islem.py"
TR = timezone(timedelta(hours=3))
P15 = 900_000
DIP_MUM = 10            # dip, son 10 mumun (V mumu dahil) en düşüğü olmalı
GUN = 86_400_000
log = logging.getLogger("islem")

VARSAYILAN = {
    "telegram_token": "",
    "telegram_chat_id": "",
    "binance_api_key": "",
    "binance_api_secret": "",
    "api_adresi": "https://fapi.binance.com",
    # para ve risk
    "sinyal_tutari": 25.0,           # sinyal başına toplam USDT (tüm kademeler)
    "tutar_oto": False,              # True: sinyal tutarı = cüzdan bakiyesi ÷ bakiye_bolen
    "bakiye_bolen": 40,
    "kademeler": [[0, 20], [20, 60], [30, 20]],   # [dipten % aşağı, tutardan % pay]
    "kaldirac": 10,
    "marj_tipi": "CROSSED",          # CROSSED ya da ISOLATED
    "pozisyon_siniri_kat": 1.5,      # açık pozisyon + bekleyen alışlar ≤ kat × cüzdan bakiyesi
    "sure_gun": 7,
    # kural
    "esik_yuzde": 5.0,
    "tepe_sayisi": 2,
    "iptal_kurali": True,
    "en_az_gecmis_saat": 50,         # yeni listelenen coinlerde ilk 50 saat sinyal alınmaz (backtest: 200 mum)
    "haric": [],
}
AYAR_ACIKLAMA = {
    "tutar": "sinyal başına toplam USDT, ya da 'oto' (bakiye ÷ bölen)",
    "bolen": "oto tutarda bakiyenin bölüneceği sayı",
    "kaldirac": "1–50",
    "marj": "cross ya da izole",
    "sinir": "açık pozisyon sınırı, cüzdan bakiyesinin katı (örn. 1.5)",
    "kademe": "seviye:pay listesi, örn. 0:20,20:60,30:20",
    "sure": "kademe başına en uzun süre (gün)",
    "esik": "V mumu en az hareket yüzdesi",
    "tepe": "kapanışın üstünde olacağı önceki mum sayısı",
    "iptal": "ac ya da kapa",
}

# ------------------------------------------------------------------ yardımcılar
def simdi_ms(): return int(time.time() * 1000)
def tarih_saat(ms): return datetime.fromtimestamp(ms / 1000, TR).strftime("%d.%m %H:%M")
def nf(x, d=2): return f"{x:,.{d}f}".replace(",", "X").replace(".", ",").replace("X", ".")
def fiyat_yaz(x):
    if x == 0: return "0"
    b = max(2, min(10, 4 - int(math.floor(math.log10(abs(x))))))
    return f"{x:.{b}f}".rstrip("0").rstrip(".").replace(".", ",")

def kaydet_json(yol, veri):
    gecici = yol + ".tmp"
    with open(gecici, "w", encoding="utf-8") as f: json.dump(veri, f, ensure_ascii=False, indent=1)
    os.replace(gecici, yol)

def ayarlari_oku():
    a = json.loads(json.dumps(VARSAYILAN))
    if os.path.exists(AYAR_DOSYA):
        with open(AYAR_DOSYA, encoding="utf-8") as f: a.update(json.load(f))
    return a

def asagi(x, adim):
    a = Decimal(adim); return (Decimal(repr(float(x))) / a).to_integral_value(ROUND_DOWN) * a
def yukari(x, adim):
    a = Decimal(adim); return (Decimal(repr(float(x))) / a).to_integral_value(ROUND_UP) * a
def dstr(d): return format(d.normalize(), "f")

class BinanceHata(Exception):
    def __init__(self, kod, mesaj): super().__init__(f"{kod}: {mesaj}"); self.kod = kod; self.mesaj = mesaj
class BaglantiHata(Exception): pass

# ------------------------------------------------------------------ Binance
class Borsa:
    """Binance USDT-M vadeli REST istemcisi."""
    def __init__(self, anahtar, gizli, taban):
        self.anahtar, self.gizli, self.taban = anahtar, gizli.encode(), taban.rstrip("/")
        self.oturum = threading.local(); self.fark = 0

    def ses(self):
        if not hasattr(self.oturum, "s"):
            s = requests.Session(); s.headers["X-MBX-APIKEY"] = self.anahtar
            s.headers["User-Agent"] = "taker-islem/" + SURUM; self.oturum.s = s
        return self.oturum.s

    def zaman_esitle(self):
        try:
            r = self.ses().get(self.taban + "/fapi/v1/time", timeout=10).json()
            self.fark = int(r["serverTime"]) - simdi_ms()
        except Exception as e: log.warning("saat eşitlenemedi: %s", e)

    def istek(self, yontem, yol, params=None, imzali=False, tekrar=True):
        son = None
        for n in range(3 if tekrar else 1):
            p = {k: v for k, v in (params or {}).items() if v is not None}
            if imzali:
                p["timestamp"] = simdi_ms() + self.fark; p["recvWindow"] = 6000
            q = urllib.parse.urlencode(p)
            if imzali: q += "&signature=" + hmac.new(self.gizli, q.encode(), hashlib.sha256).hexdigest()
            try:
                r = self.ses().request(yontem, self.taban + yol + ("?" + q if q else ""), timeout=15)
            except requests.RequestException as e:
                son = type(e).__name__; time.sleep(1 + n); continue
            try: j = r.json()
            except ValueError: j = None
            if r.status_code == 200: return j
            if r.status_code in (418, 429):
                bekle = int(r.headers.get("Retry-After", "20")); log.warning("Binance limit, %s sn", bekle)
                time.sleep(bekle); son = "limit"; continue
            kod = j.get("code") if isinstance(j, dict) else None
            msg = j.get("msg") if isinstance(j, dict) else (r.text or "")[:200]
            if kod == -1021: self.zaman_esitle(); son = msg; continue
            if r.status_code >= 500: son = f"HTTP {r.status_code}"; time.sleep(1 + n); continue
            raise BinanceHata(kod, msg)
        raise BaglantiHata(son or "bağlantı yok")

    # ---- herkese açık
    def semboller(self):
        ex = self.istek("GET", "/fapi/v1/exchangeInfo"); out = {}
        for s in ex["symbols"]:
            if s.get("contractType") != "PERPETUAL" or s.get("quoteAsset") != "USDT" or s.get("status") != "TRADING": continue
            if s.get("underlyingType") not in ("COIN", "PREMARKET"): continue
            f = {x["filterType"]: x for x in s["filters"]}
            pp = f.get("PERCENT_PRICE", {})
            out[s["symbol"]] = dict(
                tick=f["PRICE_FILTER"]["tickSize"], step=f["LOT_SIZE"]["stepSize"], minqty=float(f["LOT_SIZE"]["minQty"]),
                mstep=f.get("MARKET_LOT_SIZE", f["LOT_SIZE"])["stepSize"],
                mmax=float(f.get("MARKET_LOT_SIZE", f["LOT_SIZE"])["maxQty"]),
                minnot=float(f.get("MIN_NOTIONAL", {}).get("notional", 5)),
                alt=float(pp.get("multiplierDown", 0.85)), ust=float(pp.get("multiplierUp", 1.15)),
                listeleme=int(s.get("onboardDate") or 0))
        return out

    def mumlar(self, sym, limit=30):
        d = self.istek("GET", "/fapi/v1/klines", {"symbol": sym, "interval": "15m", "limit": limit})
        return [(int(x[0]), float(x[1]), float(x[2]), float(x[3]), float(x[4]), float(x[7])) for x in d or []]

    def fiyatlar(self):
        return {x["symbol"]: float(x["markPrice"]) for x in self.istek("GET", "/fapi/v1/premiumIndex") if float(x.get("markPrice") or 0) > 0}

    def sunucu_ms(self): return simdi_ms() + self.fark

    # ---- hesap
    def hesap(self):
        try:
            a = self.istek("GET", "/fapi/v3/account", imzali=True)
            pr = self.istek("GET", "/fapi/v3/positionRisk", imzali=True)
        except BinanceHata as e:
            if e.kod in (-2014, -2015, -1022): raise
            a = self.istek("GET", "/fapi/v2/account", imzali=True)
            pr = self.istek("GET", "/fapi/v2/positionRisk", imzali=True)
        poz = {p["symbol"]: float(p["positionAmt"]) for p in pr if float(p["positionAmt"]) != 0}
        nom = sum(abs(float(p.get("notional") or 0)) for p in pr)
        return dict(cuzdan=float(a["totalWalletBalance"]), kullanilabilir=float(a["availableBalance"]),
                    pnl=float(a["totalUnrealizedProfit"]), nominal=nom, pozisyonlar=poz)

    def emir(self, sym, yon, tip, miktar, fiyat=None, azalt=False, cid=None):
        p = {"symbol": sym, "side": yon, "type": tip, "quantity": miktar, "newClientOrderId": cid, "newOrderRespType": "RESULT"}
        if tip == "LIMIT": p.update(price=fiyat, timeInForce="GTC")
        if azalt: p["reduceOnly"] = "true"
        return self.istek("POST", "/fapi/v1/order", p, imzali=True, tekrar=False)

    def sorgu(self, sym, cid):
        return self.istek("GET", "/fapi/v1/order", {"symbol": sym, "origClientOrderId": cid}, imzali=True)

    def iptal(self, sym, cid):
        try: return self.istek("DELETE", "/fapi/v1/order", {"symbol": sym, "origClientOrderId": cid}, imzali=True)
        except BinanceHata as e:
            if e.kod in (-2011, -2013): return self.sorgu(sym, cid)
            raise

    def acik_emirler(self):
        return {o["clientOrderId"]: o for o in self.istek("GET", "/fapi/v1/openOrders", imzali=True) if o["clientOrderId"].startswith("tk")}

    def ayarla(self, sym, kaldirac, marj):
        try: self.istek("POST", "/fapi/v1/marginType", {"symbol": sym, "marginType": marj}, imzali=True)
        except BinanceHata as e:
            if e.kod != -4046: log.warning("%s marj tipi değişmedi: %s", sym, e.mesaj)
        self.istek("POST", "/fapi/v1/leverage", {"symbol": sym, "leverage": int(kaldirac)}, imzali=True)

    def tek_yon(self):
        r = self.istek("GET", "/fapi/v1/positionSide/dual", imzali=True)
        if r.get("dualSidePosition"):
            self.istek("POST", "/fapi/v1/positionSide/dual", {"dualSidePosition": "false"}, imzali=True)
        return True

# ------------------------------------------------------------------ strateji motoru
SONUC = {"hedef": "✅ HEDEF", "sure": "⏱ SÜRE DOLDU", "elle": "✋ ELLE KAPANDI", "kapat": "⛔ KAPATILDI"}

def v_mumu(k, esik, tepe):
    """k: kapanmış mumlar (t,o,h,l,c,q). Son mum V mumuysa (dip, hedef, iptal) döner."""
    if len(k) < 22: return None
    t, o, h, l, c, q = k[-1]
    if l <= 0 or (h - l) / l * 100 < esik: return None
    if any(c <= k[-1 - j][2] for j in range(1, tepe + 1)): return None
    po, pc, pl = k[-2][1], k[-2][4], k[-2][3]
    if not (l <= pl or pc < po): return None
    d = min(l, pl)
    if d <= 0 or c <= d: return None
    if min(x[3] for x in k[-DIP_MUM:]) < d: return None
    if not sum(x[5] for x in k[-21:-1]) > 0: return None
    return dict(t=t, dip=d, hedef=c, iptal=h + (h - l), hareket=(h - l) / l * 100)

class Motor:
    def __init__(self, borsa, ayar, durum, bildir, saat=None):
        self.b, self.a, self.d, self.bildir = borsa, ayar, durum, bildir
        self.saat = saat or borsa.sunucu_ms
        self.kilit = threading.RLock()
        self.filtre = {}; self.fiyat = {}; self.fiyat_t = 0; self.son_mum = {}
        self._hesap = None; self._hesap_t = 0
        for k, v in (("islemler", {}), ("sayac", 0), ("ayarli", {}), ("gorulen", {}), ("yeni_sinyal", False),
                     ("ozet", {}), ("son_tarama", 0), ("atlanan", 0)):
            self.d.setdefault(k, v)
        self.d.setdefault("etiket", "".join(random.choice(string.ascii_lowercase + string.digits) for _ in range(3)))

    # ---- yardımcılar
    def fiyat_yenile(self):
        self.fiyat.update(self.b.fiyatlar()); self.fiyat_t = self.saat()

    def hesap(self, taze=False):
        if taze or self._hesap is None or self.saat() - self._hesap_t > 30_000:
            self._hesap = self.b.hesap(); self._hesap_t = self.saat()
        return self._hesap

    def sinyal_tutari(self):
        if self.a.get("tutar_oto"):
            return max(0.0, self.hesap()["cuzdan"] / max(1, float(self.a.get("bakiye_bolen") or 40)))
        return float(self.a["sinyal_tutari"])

    def gun_ozet(self, anahtar, deger=1):
        g = datetime.fromtimestamp(self.saat() / 1000, TR).strftime("%Y-%m-%d")
        o = self.d["ozet"].setdefault(g, {}); o[anahtar] = o.get(anahtar, 0) + deger
        for eski in sorted(self.d["ozet"])[:-10]: del self.d["ozet"][eski]

    def bekleyen_alis(self):
        top = 0.0
        for isl in self.d["islemler"].values():
            for kd in isl["kd"]:
                if kd["durum"] == "emirde": top += (kd["miktar"] - kd.get("dolan", 0)) * kd["fiyat"]
        return top

    def sinir_uygun(self, deger):
        h = self.hesap()
        if h["cuzdan"] <= 0: return False, "bakiye yok"
        kullanim = h["nominal"] + self.bekleyen_alis() + deger
        if kullanim > float(self.a["pozisyon_siniri_kat"]) * h["cuzdan"]:
            return False, f"pozisyon sınırı ({nf(kullanim, 0)} / {nf(float(self.a['pozisyon_siniri_kat']) * h['cuzdan'], 0)} $)"
        if deger / max(1, float(self.a["kaldirac"])) > h["kullanilabilir"]:
            return False, "kullanılabilir teminat yetersiz"
        return True, ""

    def cid(self, isl, kd, tur, n=0):
        return f"tk{self.d['etiket']}{isl['id']}k{kd['sv']}{tur}{n}"

    def sembol_ayarla(self, sym):
        k = f"{self.a['kaldirac']}|{self.a['marj_tipi']}"
        if self.d["ayarli"].get(sym) != k:
            self.b.ayarla(sym, self.a["kaldirac"], self.a["marj_tipi"]); self.d["ayarli"][sym] = k

    # ---- tarama
    def semboller_yenile(self):
        f = self.b.semboller()
        if f: self.filtre = f

    def tara(self, esz=10):
        """Son kapanmış 15 dk mumunu tüm coinlerde inceler; yeni V mumlarını işleme çevirir."""
        an = self.saat(); kapanis = an - an % P15        # son kapanmış mumun bitişi
        hedef_t = kapanis - P15
        semboller = [s for s, f in self.filtre.items() if s not in self.a.get("haric", [])
                     and an - f["listeleme"] >= float(self.a["en_az_gecmis_saat"]) * 3_600_000]
        def al(sym):
            try:
                k = [x for x in self.b.mumlar(sym, 30) if x[0] + P15 <= an]
                return sym, k
            except Exception as e:
                return sym, None
        sonuc = []
        if esz > 1:
            with ThreadPoolExecutor(esz) as ex: sonuc = list(ex.map(al, semboller))
        else: sonuc = [al(s) for s in semboller]
        hata = sum(1 for _, k in sonuc if k is None)
        with self.kilit:
            self.fiyat_yenile()
            for sym, k in sonuc:
                if not k: continue
                self.son_mum[sym] = k[-1]
                self.iptal_kontrol(sym, k[-1])
                if k[-1][0] != hedef_t: continue
                s = v_mumu(k, float(self.a["esik_yuzde"]), int(self.a["tepe_sayisi"]))
                if s and self.d["gorulen"].get(sym, 0) < s["t"]:
                    self.d["gorulen"][sym] = s["t"]
                    self.gun_ozet("sinyal")
                    if self.d["yeni_sinyal"]: self.yeni_islem(sym, s)
            self.d["son_tarama"] = an
        return len(semboller), hata

    def yeniden_oynat(self, k, bas):
        """Kapanmış mumlarda geçmiş V mumlarını kurallara göre bugüne kadar oynatır.
        Döner: (sinyal, durum, sanal) — durum: iptal / bekliyor / acik / bitti; sanal: {seviye: giriş zamanı}."""
        es, tp = float(self.a["esik_yuzde"]), int(self.a["tepe_sayisi"])
        sure = int(float(self.a["sure_gun"]) * GUN); an = k[-1][0] + P15
        sv = [x[0] for x in self.a["kademeler"]]; iptal_acik = self.a.get("iptal_kurali", True)
        out = []
        for i in range(29, len(k)):
            if k[i][0] < bas: continue
            s = v_mumu(k[i - 29:i + 1], es, tp)
            if not s: continue
            d, hedef = s["dip"], s["hedef"]; g = None; durum = None
            for j in range(i + 1, len(k)):
                t, o, h, l, c, q = k[j]
                vur = iptal_acik and h >= s["iptal"]
                if l <= d and not (vur and c < o): g = j; break
                if vur: durum = "iptal"; break
            if durum: out.append((s, "iptal", None)); continue
            if g is None: out.append((s, "bekliyor", None)); continue
            tg = k[g][0]
            if an >= tg + sure: out.append((s, "bitti", None)); continue
            if any(k[j][2] >= hedef for j in range(g, len(k)) if not (j == g and k[j][4] < k[j][1])):
                out.append((s, "bitti", None)); continue
            sanal = {sv[0]: tg}; j0 = g
            for lv in sv[1:]:
                px = d * (1 - lv / 100)
                jj = next((j for j in range(j0, len(k)) if k[j][3] <= px), None)
                if jj is None: break
                sanal[lv] = k[jj][0]; j0 = jj
            out.append((s, "acik", sanal))
        return out

    @staticmethod
    def elle_kapandi(isl):
        """İşlem sen kapattığın için mi bitti (Binance'ten elle, /kapat ya da emri elle silerek)?"""
        return isl["bitti"] and any(k.get("sonuc") in ("elle", "kapat") or k.get("neden") in ("kapat komutu", "emir silindi")
                                    for k in isl["kd"])

    def gecmis_tara(self, saat=168, hiz=4.0, yeniden=False):
        """Son `saat` saatin sinyallerini oynatır. Girişi bekleyenlere dip emri konur; kurallara göre açık olması
        gereken ve fiyatı dibin altında (zararda) olanlara hemen katılınır. Kârdaki açık işlemlere girilmez."""
        an = self.saat(); limit = min(1000, int(saat * 4) + 40)
        semboller = [s for s, f in self.filtre.items() if s not in self.a.get("haric", [])
                     and an - f["listeleme"] >= float(self.a["en_az_gecmis_saat"]) * 3_600_000]
        hk = threading.Lock(); son = [0.0]
        def al(sym):
            with hk:
                b = son[0] + 1 / hiz - time.time()
                if b > 0: time.sleep(b)
                son[0] = time.time()
            try: return sym, [x for x in self.b.mumlar(sym, limit) if x[0] + P15 <= an]
            except Exception: return sym, None
        with ThreadPoolExecutor(3) as ex: sonuc = list(ex.map(al, semboller))
        say = dict(bekleyen=0, zararda=0, karda=0, iptal=0, biten=0)
        with self.kilit:
            self.fiyat_yenile()
            mevcut = {(i["sym"], i["t"]) for i in self.d["islemler"].values() if not (yeniden and self.elle_kapandi(i))} | \
                     {(g["sym"], g["t"]) for g in self.d.get("gecmis", [])}
            for sym, k in sonuc:
                if not k or len(k) < 30 or not self.fiyat.get(sym): continue
                m = self.fiyat[sym]
                for s, durum, sanal in self.yeniden_oynat(k, an - saat * 3_600_000):
                    if (sym, s["t"]) in mevcut: continue
                    if durum == "iptal": say["iptal"] += 1; continue
                    if durum == "bitti": say["biten"] += 1; continue
                    if durum == "acik" and m > s["dip"]: say["karda"] += 1; continue
                    if not self.d["yeni_sinyal"]: continue
                    self.d["gorulen"][sym] = max(self.d["gorulen"].get(sym, 0), s["t"])
                    say["zararda" if durum == "acik" else "bekleyen"] += 1
                    s["gecmis"] = True
                    self.yeni_islem(sym, s, sanal=sanal)
                    mevcut.add((sym, s["t"]))
        return say

    def iptal_kontrol(self, sym, mum):
        """Kapanan mumun tepesi iptal seviyesine çıktıysa giriş olmamış işlemleri iptal eder."""
        if not self.a.get("iptal_kurali", True): return
        for isl in list(self.d["islemler"].values()):
            if isl["sym"] != sym or isl["bitti"] or mum[0] <= isl["t"]: continue
            k0 = isl["kd"][0]
            if k0["durum"] in ("hazir", "emirde") and mum[2] >= isl["iptal"]: self.islem_iptal(isl, "iptal seviyesi")

    def yeni_islem(self, sym, s, sanal=None):
        f = self.filtre.get(sym)
        if not f: return
        tutar = self.sinyal_tutari()
        self.d["sayac"] += 1
        iid = format(self.d["sayac"], "x")
        kds = []
        for i, (sv, pay) in enumerate(self.a["kademeler"]):
            px = float(asagi(s["dip"] * (1 - sv / 100), f["tick"]))
            kds.append(dict(sv=sv, pay=pay, fiyat=px, hedef_deger=tutar * pay / 100, miktar=0.0, dolan=0.0,
                            durum="hazir" if i == 0 else "bekliyor"))
        m = self.fiyat.get(sym, 0)
        if sanal:                                               # kurallara göre girişi olmuş kademeler: zarardaysa hemen katılınır,
            for kd in kds:                                      # süreleri asıl giriş anından sayılır
                if kd["sv"] in sanal and m and m <= kd["fiyat"]: kd["sanal_giris_t"] = int(sanal[kd["sv"]])
        isl = dict(id=iid, sym=sym, t=s["t"], dip=s["dip"], hedef=float(s["hedef"]), iptal=s["iptal"],
                   hareket=s["hareket"], tutar=tutar, kd=kds, bitti=False, ana_kapandi=False, olusma=self.saat())
        self.d["islemler"][iid] = isl
        baslik = ("🟠 <b>ZARARDA KATILIM · " if sanal else "🟠 <b>GEÇMİŞ SİNYAL · ") if s.get("gecmis") else "🟡 <b>SİNYAL · "
        ek = ""
        if sanal:
            ek = "\nKurallara göre açık olması gereken kademeler: " + ", ".join(f"%{sv} ({tarih_saat(t)})" for sv, t in sanal.items()) + \
                 f"\nŞu anki fiyat {fiyat_yaz(m)} (dipten %{nf((m / s['dip'] - 1) * 100, 1)})"
        self.bildir("sinyal", baslik + f"{sym}</b>\nV mumu {tarih_saat(s['t'])} · hareket %{nf(s['hareket'], 1)}\n"
                    f"Dip {fiyat_yaz(s['dip'])} · hedef {fiyat_yaz(s['hedef'])} (+%{nf((s['hedef'] / s['dip'] - 1) * 100, 1)})\n"
                    f"Kademe: " + " · ".join(f"{k['pay']}% @ {fiyat_yaz(k['fiyat'])}" for k in kds) +
                    f"\nTutar {nf(tutar)} $ · iptal {fiyat_yaz(s['iptal'])}" + ek)
        self.kademe_yonet(isl)

    # ---- emir yardımcıları
    def miktar_hesapla(self, f, deger, px):
        q = asagi(deger / px, f["step"])
        if float(q) < f["minqty"]: q = yukari(f["minqty"], f["step"])
        if float(q) * px < f["minnot"]:
            q = yukari(f["minnot"] * 1.01 / px, f["step"])
            if float(q) * px > max(deger * 1.6, f["minnot"] * 1.3): return None   # en küçük emir tutarı hedefin çok üstünde
        return q

    def alis_koy(self, isl, kd):
        f = self.filtre.get(isl["sym"]); m = self.fiyat.get(isl["sym"])
        if not f or not m: return
        if kd["fiyat"] < m * f["alt"] * 1.003: return            # fiyat bandı dışında, bekle
        px = asagi(kd["fiyat"], f["tick"])
        if kd["fiyat"] > m * f["ust"] * 0.997:                    # fiyat seviyenin çok altına inmiş: piyasadan al
            px = asagi(m * 1.02, f["tick"])
        q = self.miktar_hesapla(f, kd["hedef_deger"], kd["fiyat"])
        if q is None: return self.atla(isl, kd, "en küçük emir tutarı")
        deger = float(q) * kd["fiyat"]
        ok, neden = self.sinir_uygun(deger)
        if not ok: return self.atla(isl, kd, neden)
        cid = self.cid(isl, kd, "g")
        try:
            self.sembol_ayarla(isl["sym"])
            o = self.b.emir(isl["sym"], "BUY", "LIMIT", dstr(q), dstr(px), cid=cid)
        except BaglantiHata:
            try: o = self.b.sorgu(isl["sym"], cid)
            except Exception: return
        except BinanceHata as e:
            if e.kod in (-4024, -4016, -4131): return               # bant: sonra tekrar dene
            if e.kod in (-2019, -2027, -2028): return self.atla(isl, kd, "teminat yetersiz")
            return self.atla(isl, kd, f"Binance: {e.mesaj}")
        kd.update(durum="emirde", cid=cid, miktar=float(q), dolan=0.0, emir_t=self.saat())
        self._hesap = None
        self.emir_durumu(isl, kd, o)

    def atla(self, isl, kd, neden):
        i = isl["kd"].index(kd)
        for k in isl["kd"][i:]:
            if k["durum"] in ("bekliyor", "hazir"): k["durum"] = "atlandi"; k["neden"] = neden
        self.d["atlanan"] += 1
        if i == 0: self.gun_ozet("atlanan")
        if neden.startswith("pozisyon sınırı"):                    # sınır bildirimi en çok 30 dakikada bir
            self.d["sinir_say"] = self.d.get("sinir_say", 0) + 1
            if self.saat() - self.d.get("sinir_bildirim", 0) > 1_800_000:
                self.bildir("sinir", f"⚪ Pozisyon sınırı doldu: son 30 dakikada {self.d['sinir_say']} kademe açılmadı ({neden}). "
                                     f"Sınırı /ayar sinir ile değiştirebilirsin.")
                self.d["sinir_bildirim"] = self.saat(); self.d["sinir_say"] = 0
        else:
            self.bildir("atla", f"⚪ <b>{isl['sym']}</b> %{kd['sv']} kademesi açılmadı: {neden}")
        self.bitti_mi(isl)

    def emir_durumu(self, isl, kd, o):
        """Giriş emrinin durumunu işler (o: Binance emir cevabı)."""
        st = o.get("status"); dolan = float(o.get("executedQty") or 0)
        if st == "FILLED" or (st in ("CANCELED", "EXPIRED") and dolan > 0):
            self.kademe_acildi(isl, kd, dolan, float(o.get("avgPrice") or kd["fiyat"]), int(o.get("updateTime") or self.saat()))
        elif st in ("CANCELED", "EXPIRED", "REJECTED"):
            kd["durum"] = "iptal"; kd["neden"] = kd.get("neden") or "emir silindi"
            if isl["kd"].index(kd) == 0 and not kd.get("biz_sildik"):
                self.bildir("iptal", f"✕ <b>{isl['sym']}</b> alış emri Binance'te silinmiş, işlem kapandı")
                self.islem_iptal(isl, "emir silindi", bildir=False)
            self.bitti_mi(isl)
        elif st == "PARTIALLY_FILLED":
            kd["dolan"] = dolan

    def kademe_acildi(self, isl, kd, miktar, px, t):
        st = kd.pop("sanal_giris_t", None)
        if st and t - isl.get("olusma", t) < 1_800_000: t = st     # zararda katılım: süre asıl girişten sayılır
        kd.update(durum="acik", dolan=miktar, giris_fiyat=px, giris_t=t, tp_n=0)
        kd.pop("tp_cid", None)
        self._hesap = None
        i = isl["kd"].index(kd)
        self.gun_ozet("giris")
        self.bildir("giris", f"🟢 <b>GİRİŞ · {isl['sym']}</b> %{kd['sv']} kademesi\n{nf(miktar * px)} $ @ {fiyat_yaz(px)} → hedef {fiyat_yaz(isl['hedef'])} "
                    f"(+%{nf((isl['hedef'] / px - 1) * 100, 1)})\nSüre sonu {tarih_saat(t + int(float(self.a['sure_gun']) * GUN))}")
        if i + 1 < len(isl["kd"]) and isl["kd"][i + 1]["durum"] == "bekliyor" and not isl["ana_kapandi"]:
            isl["kd"][i + 1]["durum"] = "hazir"

    def hedef_koy(self, isl, kd):
        f = self.filtre.get(isl["sym"]); m = self.fiyat.get(isl["sym"])
        if not f or not m: return
        if isl["hedef"] > m * f["ust"] * 0.997: return            # bant dışında, fiyat yaklaşınca konur
        if m >= isl["hedef"]: return self.piyasa_kapat(isl, kd, "hedef")   # fiyat hedefin üstüne sıçramış
        q = asagi(kd["dolan"], f["step"])
        if float(q) <= 0: return self.kademe_kapandi(isl, kd, "elle", m)
        kd["tp_n"] = kd.get("tp_n", 0) + 1
        cid = self.cid(isl, kd, "h", kd["tp_n"])
        try:
            o = self.b.emir(isl["sym"], "SELL", "LIMIT", dstr(q), dstr(asagi(isl["hedef"], f["tick"])), azalt=True, cid=cid)
        except BaglantiHata:
            try: o = self.b.sorgu(isl["sym"], cid)
            except Exception: return
        except BinanceHata as e:
            if e.kod in (-4024, -4016, -4131): return
            if e.kod == -2022: return self.pozisyon_yok(isl, kd)
            log.warning("%s hedef emri: %s", isl["sym"], e); return
        kd["tp_cid"] = cid
        self.hedef_durumu(isl, kd, o)

    def hedef_durumu(self, isl, kd, o):
        st = o.get("status"); dolan = float(o.get("executedQty") or 0)
        if st == "FILLED":
            self.kademe_kapandi(isl, kd, "hedef", float(o.get("avgPrice") or isl["hedef"]), int(o.get("updateTime") or self.saat()))
        elif st in ("CANCELED", "EXPIRED", "REJECTED"):
            kd.pop("tp_cid", None)
            if dolan > 0:                                          # kısmen doldu, kalan için yeniden konur
                kd.setdefault("kismi", []).append([dolan, float(o.get("avgPrice") or isl["hedef"])])
                kd["dolan"] = max(0.0, kd["dolan"] - dolan)
                if kd["dolan"] <= 0: self.kademe_kapandi(isl, kd, "hedef", isl["hedef"])

    def piyasa_kapat(self, isl, kd, sonuc):
        f = self.filtre.get(isl["sym"]) or {}
        if kd.get("tp_cid"):
            try: o = self.b.iptal(isl["sym"], kd["tp_cid"])
            except (BinanceHata, BaglantiHata) as e: log.warning("hedef emri silinemedi: %s", e); return
            self.hedef_durumu(isl, kd, o)
            if kd["durum"] != "acik": return
        q = asagi(kd["dolan"], f.get("mstep", "0.001"))
        if float(q) <= 0: return self.kademe_kapandi(isl, kd, sonuc, self.fiyat.get(isl["sym"], 0))
        kd["c_n"] = kd.get("c_n", 0) + 1
        cid = self.cid(isl, kd, "c", kd["c_n"])
        try:
            o = self.b.emir(isl["sym"], "SELL", "MARKET", dstr(q), azalt=True, cid=cid)
        except BaglantiHata:
            try: o = self.b.sorgu(isl["sym"], cid)
            except Exception: return
        except BinanceHata as e:
            if e.kod == -2022: return self.pozisyon_yok(isl, kd)
            log.warning("%s piyasa kapanışı: %s", isl["sym"], e); return
        if o.get("status") == "FILLED":
            self.kademe_kapandi(isl, kd, sonuc, float(o.get("avgPrice") or self.fiyat.get(isl["sym"], 0)), int(o.get("updateTime") or self.saat()), taker=True)
        else:
            kd["c_cid"] = cid; kd["c_sonuc"] = sonuc

    def pozisyon_yok(self, isl, kd):
        self.bildir("elle", f"✋ <b>{isl['sym']}</b> %{kd['sv']} kademesi: Binance'te pozisyon bulunamadı (elle kapatılmış olabilir). Takipten çıkarıldı.")
        self.kademe_kapandi(isl, kd, "elle", self.fiyat.get(isl["sym"], 0), bildir=False)

    def kademe_kapandi(self, isl, kd, sonuc, px, t=None, taker=False, bildir=True):
        kis = kd.pop("kismi", [])
        q = kd.get("dolan", 0); giris = kd.get("giris_fiyat", kd["fiyat"])
        toplam_q = q + sum(x[0] for x in kis)
        brut = q * (px - giris) + sum(a * (b - giris) for a, b in kis)
        ucret = toplam_q * giris * 0.0002 + q * px * (0.0005 if taker else 0.0002) + sum(a * b * 0.0002 for a, b in kis)
        kz = brut - ucret
        kd.update(durum="kapandi", sonuc=sonuc, cikis_fiyat=px, cikis_t=t or self.saat(), kz=kz, dolan=toplam_q)
        kd.pop("tp_cid", None); kd.pop("c_cid", None)
        self._hesap = None
        self.gun_ozet("kapanan"); self.gun_ozet("kz", kz)
        if sonuc == "hedef": self.gun_ozet("hedef")
        if bildir:
            sure = (kd["cikis_t"] - kd.get("giris_t", kd["cikis_t"])) / 3_600_000
            self.bildir("kapanis", f"{SONUC.get(sonuc, sonuc)} · <b>{isl['sym']}</b> %{kd['sv']} kademesi\n"
                        f"{fiyat_yaz(giris)} → {fiyat_yaz(px)} · {'+' if kz >= 0 else ''}{nf(kz)} $ · {nf(sure, 1)} saat")
        if isl["kd"].index(kd) == 0:
            isl["ana_kapandi"] = True
            self.pencere_kapat(isl)
        self.bitti_mi(isl)

    def pencere_kapat(self, isl):
        """İlk kademe kapandı: dolmamış derin emirler silinir."""
        for kd in isl["kd"][1:]:
            if kd["durum"] in ("bekliyor", "hazir"): kd["durum"] = "iptal"; kd["neden"] = "ilk kademe kapandı"
            elif kd["durum"] == "emirde": self.emir_sil(isl, kd, "ilk kademe kapandı")

    def emir_sil(self, isl, kd, neden):
        kd["biz_sildik"] = True; kd["neden"] = neden
        try: o = self.b.iptal(isl["sym"], kd["cid"])
        except (BinanceHata, BaglantiHata) as e:
            log.warning("%s emir silinemedi: %s", isl["sym"], e); kd["sil_bekliyor"] = True; return
        kd.pop("sil_bekliyor", None)
        self.emir_durumu(isl, kd, o)

    def islem_iptal(self, isl, neden, bildir=True):
        k0 = isl["kd"][0]
        if k0["durum"] == "emirde":
            self.emir_sil(isl, k0, neden)
            if k0["durum"] == "acik": return                       # silinirken dolmuş
        if k0["durum"] in ("hazir", "emirde", "bekliyor"): k0["durum"] = "iptal"; k0["neden"] = neden
        for kd in isl["kd"][1:]:
            if kd["durum"] in ("bekliyor", "hazir"): kd["durum"] = "iptal"
        if bildir and k0["durum"] == "iptal":
            self.gun_ozet("iptal")
            self.bildir("iptal", f"✕ <b>İPTAL · {isl['sym']}</b> ({neden}) · alış emri silindi")
        self.bitti_mi(isl)

    def bitti_mi(self, isl):
        if all(k["durum"] in ("kapandi", "iptal", "atlandi") for k in isl["kd"]):
            if not isl["bitti"]:
                isl["bitti"] = True; isl["bitis"] = self.saat()

    # ---- ana döngü
    def kademe_yonet(self, isl):
        if isl["bitti"]: return
        if self.saat() - self.fiyat_t > 60_000: self.fiyat_yenile()
        sym = isl["sym"]; m = self.fiyat.get(sym)
        k0 = isl["kd"][0]
        if self.a.get("iptal_kurali", True) and m and k0["durum"] in ("hazir", "emirde") and m >= isl["iptal"]:
            self.islem_iptal(isl, "iptal seviyesi")
        sure = int(float(self.a["sure_gun"]) * GUN)
        for kd in isl["kd"]:
            if kd["durum"] == "hazir" and not isl["bitti"]:
                if kd is not k0 and isl["ana_kapandi"]: kd["durum"] = "iptal"; continue
                self.alis_koy(isl, kd)
            elif kd["durum"] == "emirde" and kd.get("sil_bekliyor"):
                self.emir_sil(isl, kd, kd.get("neden") or "")
            elif kd["durum"] == "acik":
                if self.saat() >= kd["giris_t"] + sure: self.piyasa_kapat(isl, kd, "sure")
                elif not kd.get("tp_cid") and not kd.get("c_cid"): self.hedef_koy(isl, kd)
        self.bitti_mi(isl)

    def dongu(self):
        with self.kilit:
            aktif = [i for i in self.d["islemler"].values() if not i["bitti"]]
            if not aktif: self.temizle(); return
            self.fiyat_yenile()
            acik = self.b.acik_emirler()
            for isl in aktif:
                for kd in isl["kd"]:
                    try: self.emir_esle(isl, kd, acik)
                    except (BinanceHata, BaglantiHata) as e: log.warning("%s emir sorgusu: %s", isl["sym"], e)
                try: self.kademe_yonet(isl)
                except (BinanceHata, BaglantiHata) as e: log.warning("%s: %s", isl["sym"], e)
            if self.saat() - getattr(self, "_esle_t", 0) >= 60_000:
                self._esle_t = self.saat()
                try: self.pozisyon_esle()
                except (BinanceHata, BaglantiHata) as e: log.warning("pozisyon eşleme: %s", e)
            self.temizle()

    def pozisyon_esle(self):
        """Binance'te pozisyonu sıfır olan ama programda açık kademesi bulunan coinleri bulur (elle kapatılmış).
        Yanlış alarm olmasın diye iki ardışık kontrolde (en az 1 dakika arayla) pozisyon yoksa ve son 3 dakikada
        o coinde giriş olmadıysa kademeler 'elle kapandı' olarak takipten çıkarılır."""
        acik = {}
        for isl in self.d["islemler"].values():
            if isl["bitti"]: continue
            for kd in isl["kd"]:
                if kd["durum"] == "acik": acik.setdefault(isl["sym"], []).append((isl, kd))
        bekle = self.d.setdefault("pozsuz", {})
        if not acik: bekle.clear(); return
        poz = self.hesap(taze=True)["pozisyonlar"]
        for sym in list(bekle):
            if sym not in acik or abs(poz.get(sym, 0)) > 0: del bekle[sym]
        for sym, liste in acik.items():
            if abs(poz.get(sym, 0)) > 0: continue
            if any(self.saat() - max(kd.get("giris_t", 0), isl.get("olusma", 0)) < 180_000 for isl, kd in liste): continue
            if sym not in bekle: bekle[sym] = self.saat(); continue
            if self.saat() - bekle[sym] < 55_000: continue
            del bekle[sym]
            m = self.fiyat.get(sym, 0); say = 0
            for isl, kd in liste:
                if kd.get("tp_cid"):
                    try: self.hedef_durumu(isl, kd, self.b.iptal(sym, kd["tp_cid"]))
                    except (BinanceHata, BaglantiHata) as e: log.warning("%s hedef emri silinemedi: %s", sym, e)
                if kd["durum"] == "acik":
                    self.kademe_kapandi(isl, kd, "elle", m, bildir=False); say += 1
            if say:
                self.bildir("elle", f"✋ <b>{sym}</b>: Binance'te pozisyon yok (elle kapatılmış). {say} kademe takipten çıkarıldı. "
                                    f"Kurala göre hâlâ geçerliyse /gecmis yeniden ile tekrar girilebilir.")

    def emir_esle(self, isl, kd, acik):
        sym = isl["sym"]
        if kd["durum"] == "emirde":
            o = acik.get(kd["cid"])
            if o is None: self.emir_durumu(isl, kd, self.b.sorgu(sym, kd["cid"]))
            elif o.get("status") == "PARTIALLY_FILLED":
                kd["dolan"] = float(o["executedQty"]); kd.setdefault("kismi_t", self.saat())
                m = self.fiyat.get(sym, 0)
                if m > kd["fiyat"] * 1.01 and self.saat() - kd["kismi_t"] > 600_000:
                    self.emir_sil(isl, kd, "kısmi dolum")             # kalan iptal, dolan kısım pozisyon olur
        elif kd["durum"] == "acik":
            if kd.get("tp_cid") and kd["tp_cid"] not in acik:
                self.hedef_durumu(isl, kd, self.b.sorgu(sym, kd["tp_cid"]))
            if kd["durum"] == "acik" and kd.get("c_cid") and kd["c_cid"] not in acik:
                o = self.b.sorgu(sym, kd["c_cid"])
                if o.get("status") == "FILLED":
                    self.kademe_kapandi(isl, kd, kd.pop("c_sonuc", "sure"), float(o.get("avgPrice") or 0), int(o.get("updateTime") or self.saat()), taker=True)
                elif o.get("status") in ("CANCELED", "EXPIRED", "REJECTED"): kd.pop("c_cid", None)

    def temizle(self):
        an = self.saat()
        for iid in [k for k, v in self.d["islemler"].items() if v["bitti"] and an - v.get("bitis", an) > 3 * GUN]:
            gec = self.d.setdefault("gecmis", [])
            v = self.d["islemler"].pop(iid)
            gec.append({k: v[k] for k in ("sym", "t", "tutar")} | {"kz": sum(k.get("kz", 0) for k in v["kd"])})
            del gec[:-500]

    # ---- toplu işlemler
    def hepsini_kapat(self):
        with self.kilit:
            self.d["yeni_sinyal"] = False
            self.fiyat_yenile()
            for isl in [i for i in self.d["islemler"].values() if not i["bitti"]]:
                for kd in isl["kd"]:
                    if kd["durum"] == "emirde": self.emir_sil(isl, kd, "kapat komutu")
                    if kd["durum"] in ("bekliyor", "hazir"): kd["durum"] = "iptal"; kd["neden"] = "kapat komutu"
                for kd in isl["kd"]:
                    if kd["durum"] == "acik": self.piyasa_kapat(isl, kd, "kapat")
                self.bitti_mi(isl)

    def baslangic_esle(self):
        """Program yeniden açılınca Binance'teki emirlerle durumu eşitler."""
        with self.kilit:
            self.fiyat_yenile()
            acik = self.b.acik_emirler()
            for isl in [i for i in self.d["islemler"].values() if not i["bitti"]]:
                for kd in isl["kd"]:
                    try: self.emir_esle(isl, kd, acik)
                    except (BinanceHata, BaglantiHata) as e: log.warning("eşleme %s: %s", isl["sym"], e)
            bilinen = {kd.get(x) for i in self.d["islemler"].values() for kd in i["kd"] for x in ("cid", "tp_cid", "c_cid")}
            yabanci = [c for c in acik if c not in bilinen and c.startswith("tk" + self.d["etiket"])]
            return len(yabanci)

# ------------------------------------------------------------------ uygulama (Telegram + döngüler)
class Uygulama:
    def __init__(self):
        self.a = ayarlari_oku()
        self.durum = {"chat_id": str(self.a.get("telegram_chat_id") or ""), "tg_offset": 0, "sessiz": False}
        if os.path.exists(DURUM_DOSYA):
            with open(DURUM_DOSYA, encoding="utf-8") as f: self.durum.update(json.load(f))
        if self.a.get("telegram_chat_id"): self.durum["chat_id"] = str(self.a["telegram_chat_id"])
        self.b = Borsa(self.a["binance_api_key"], self.a["binance_api_secret"], self.a["api_adresi"])
        self.m = Motor(self.b, self.a, self.durum, self.bildir)
        self.tg = requests.Session()
        self.son_hata = 0

    def kaydet(self):
        with self.m.kilit: kaydet_json(DURUM_DOSYA, self.durum)

    def ayar_kaydet(self):
        disk = {}
        if os.path.exists(AYAR_DOSYA):
            with open(AYAR_DOSYA, encoding="utf-8") as f: disk = json.load(f)
        for k in VARSAYILAN:
            if k in self.a: disk[k] = self.a[k]
        kaydet_json(AYAR_DOSYA, disk)
        try: os.chmod(AYAR_DOSYA, 0o600)
        except OSError: pass

    # ---- Telegram
    def gonder(self, metin):
        if not self.a.get("telegram_token") or not self.durum.get("chat_id"):
            print(metin.replace("<b>", "").replace("</b>", "")); return
        for _ in range(3):
            try:
                r = self.tg.post(f"https://api.telegram.org/bot{self.a['telegram_token']}/sendMessage",
                                 json={"chat_id": self.durum["chat_id"], "text": metin[:4000], "parse_mode": "HTML",
                                       "disable_web_page_preview": True}, timeout=15)
                if r.status_code == 429: time.sleep(int(r.json().get("parameters", {}).get("retry_after", 3))); continue
                return
            except requests.RequestException as e:
                log.warning("Telegram: %s", e); time.sleep(2)

    def bildir(self, tur, metin):
        log.info(metin.replace("\n", " | ").replace("<b>", "").replace("</b>", ""))
        if self.durum.get("sessiz") and tur in ("sinyal", "iptal", "atla"): return
        self.gonder(metin)

    def telegram_dinle(self):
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
                    if not self.durum.get("chat_id") and metin.startswith("/start"):
                        self.durum["chat_id"] = chat; self.kaydet()
                        self.gonder("✅ Bu sohbet kaydedildi. Bildirimler ve komutlar sadece buradan çalışır.\n/yardim ile komutları görebilirsin.")
                        continue
                    if chat != self.durum.get("chat_id"): continue
                    try: self.komut(metin)
                    except Exception as e:
                        log.exception("komut hatası"); self.gonder(f"⚠️ Komut çalışmadı: {e}")
                self.kaydet()
            except Exception as e:
                log.warning("Telegram dinleme: %s", e); time.sleep(5)

    def komut(self, metin):
        p = metin.split(); k = p[0].split("@")[0].lower(); arg = p[1:]
        if k in ("/start", "/yardim", "/help"):
            self.gonder("<b>Komutlar</b>\n/durum – bakiye, açık pozisyon, sınır, bugünün özeti\n/pozisyonlar – açık işlemler\n"
                        "/ayarlar – tüm ayarlar\n/ayar &lt;ad&gt; &lt;değer&gt; – ayar değiştir (örn. /ayar tutar 50)\n"
                        "/baslat – yeni sinyallerle işlem açmaya başla\n/durdur – yeni işlem açma (açıklar devam eder)\n"
                        "/kapat EVET – tüm emirleri sil, tüm pozisyonları piyasadan kapat\n"
                        "/gecmis – son 7 günün girişi bekleyen ve zarardaki sinyallerini ekle\n"
                        "/gecmis yeniden – aynısı, elle kapattığın işlemler de dahil\n"
                        "/sessiz – sadece giriş ve kapanışları bildir\n/ac – tüm bildirimleri aç\n/guncelle – programı GitHub'dan güncelle")
        elif k == "/durum": self.gonder(self.durum_metni())
        elif k == "/pozisyonlar": self.gonder(self.pozisyon_metni())
        elif k == "/ayarlar": self.gonder(self.ayar_metni())
        elif k == "/ayar": self.gonder(self.ayar_degistir(arg))
        elif k == "/baslat":
            with self.m.kilit: self.durum["yeni_sinyal"] = True
            self.gonder("▶️ Yeni sinyallerde işlem açılacak.\n" + self.kisa_ayar() + "\nSon 7 günün sinyalleri de kontrol ediliyor (1–2 dakika)…")
            self.gecmis_baslat()
        elif k == "/gecmis":
            yeniden = bool(arg) and arg[0].lower() == "yeniden"
            if not self.durum.get("yeni_sinyal"): self.gonder("Önce /baslat yaz; geçmiş sinyaller sadece işlem açıkken eklenir.")
            else:
                self.gonder("Son 7 günün sinyalleri kontrol ediliyor" + (" (elle kapattıkların dahil)" if yeniden else "") + " (1–2 dakika)…")
                self.gecmis_baslat(yeniden=yeniden)
        elif k == "/durdur":
            with self.m.kilit: self.durum["yeni_sinyal"] = False
            self.gonder("⏸ Yeni işlem açılmayacak. Açık işlemler ve emirler kurallara göre devam ediyor.")
        elif k == "/kapat":
            if arg and arg[0].upper() == "EVET":
                self.gonder("⛔ Tüm emirler siliniyor, pozisyonlar kapatılıyor…")
                self.m.hepsini_kapat(); self.kaydet()
                self.gonder("⛔ Bitti. Yeni işlem açma durduruldu. /durum ile kontrol et, /baslat ile yeniden başlat.")
            else: self.gonder("Emin misin? Tüm emirleri silip bütün işlem pozisyonlarını piyasa fiyatından kapatmak için:\n<b>/kapat EVET</b>")
        elif k == "/sessiz": self.durum["sessiz"] = True; self.gonder("🔕 Sinyal ve iptal bildirimleri kapalı. Giriş ve kapanışlar gelmeye devam eder.")
        elif k == "/ac": self.durum["sessiz"] = False; self.gonder("🔔 Tüm bildirimler açık.")
        elif k == "/guncelle": self.guncelle()

    def kisa_ayar(self):
        a = self.a
        tutar = f"bakiye ÷ {nf(float(a['bakiye_bolen']), 0)}" if a.get("tutar_oto") else f"{nf(float(a['sinyal_tutari']))} $"
        return (f"Sinyal tutarı {tutar} · {a['kaldirac']}x {'cross' if a['marj_tipi'] == 'CROSSED' else 'izole'} · "
                f"sınır {nf(float(a['pozisyon_siniri_kat']), 1)}× bakiye")

    def ayar_metni(self):
        a = self.a
        return (f"<b>Ayarlar</b> (sürüm {SURUM})\n" + self.kisa_ayar() + "\n"
                f"Kademeler: " + " · ".join(f"%{nf(p, 0)} → " + ("dipte" if s == 0 else f"dip −%{nf(s, 0)}") for s, p in a["kademeler"]) + "\n"
                f"Süre sınırı {nf(float(a['sure_gun']), 0)} gün · eşik %{nf(float(a['esik_yuzde']), 1)} · tepe {a['tepe_sayisi']} · "
                f"iptal kuralı {'açık' if a['iptal_kurali'] else 'kapalı'}\n"
                f"Yeni işlem: {'AÇIK' if self.durum.get('yeni_sinyal') else 'DURDURULDU'}\n\n"
                "<b>Değiştirmek için</b> /ayar &lt;ad&gt; &lt;değer&gt;\n" +
                "\n".join(f"• {k}: {v}" for k, v in AYAR_ACIKLAMA.items()))

    def ayar_degistir(self, arg):
        if len(arg) < 2: return "Kullanım: /ayar &lt;ad&gt; &lt;değer&gt;\n" + "\n".join(f"• {k}: {v}" for k, v in AYAR_ACIKLAMA.items())
        ad, ham = arg[0].lower(), "".join(arg[1:])
        deger = ham.replace(",", ".")
        a = self.a
        try:
            with self.m.kilit:
                if ad == "tutar":
                    if deger.lower() == "oto": a["tutar_oto"] = True
                    else:
                        v = float(deger)
                        if not 5 <= v <= 100000: return "Tutar 5 ile 100.000 $ arasında olmalı."
                        a["sinyal_tutari"] = v; a["tutar_oto"] = False
                elif ad == "bolen":
                    v = float(deger)
                    if not 2 <= v <= 1000: return "Bölen 2 ile 1000 arasında olmalı."
                    a["bakiye_bolen"] = int(v) if v == int(v) else v
                elif ad == "kaldirac":
                    v = int(float(deger))
                    if not 1 <= v <= 50: return "Kaldıraç 1 ile 50 arasında olmalı."
                    a["kaldirac"] = v; self.durum["ayarli"] = {}
                elif ad == "marj":
                    if deger.lower() in ("cross", "capraz", "çapraz"): a["marj_tipi"] = "CROSSED"
                    elif deger.lower() in ("izole", "isolated"): a["marj_tipi"] = "ISOLATED"
                    else: return "marj: cross ya da izole"
                    self.durum["ayarli"] = {}
                elif ad == "sinir":
                    v = float(deger)
                    if not 0.1 <= v <= 50: return "Sınır 0,1 ile 50 kat arasında olmalı."
                    a["pozisyon_siniri_kat"] = v
                elif ad == "kademe":
                    kd = []
                    for parca in ham.replace(" ", "").split(","):
                        s, pp = parca.split(":"); kd.append([float(s), float(pp)])
                    kd = [[int(s) if s == int(s) else s, int(pp) if pp == int(pp) else pp] for s, pp in kd]
                    if not kd or kd[0][0] != 0: return "İlk kademe 0 (dip) olmalı. Örnek: /ayar kademe 0:20,20:60,30:20"
                    if any(kd[i][0] >= kd[i + 1][0] for i in range(len(kd) - 1)) or kd[-1][0] >= 90: return "Seviyeler artan sırada ve %90'dan küçük olmalı."
                    if abs(sum(x[1] for x in kd) - 100) > 0.01 or any(x[1] <= 0 for x in kd): return "Paylar pozitif ve toplamı 100 olmalı."
                    a["kademeler"] = kd
                elif ad == "sure":
                    v = float(deger)
                    if not 0.5 <= v <= 60: return "Süre 0,5 ile 60 gün arasında olmalı."
                    a["sure_gun"] = v
                elif ad == "esik":
                    v = float(deger)
                    if not 1 <= v <= 50: return "Eşik %1 ile %50 arasında olmalı."
                    a["esik_yuzde"] = v
                elif ad == "tepe":
                    v = int(float(deger))
                    if not 1 <= v <= 10: return "Tepe sayısı 1 ile 10 arasında olmalı."
                    a["tepe_sayisi"] = v
                elif ad == "iptal":
                    a["iptal_kurali"] = deger.lower() in ("ac", "aç", "acik", "açık", "1", "evet")
                else:
                    return "Bilinmeyen ayar. /ayarlar ile listeyi görebilirsin."
                self.ayar_kaydet()
        except (ValueError, IndexError):
            return "Değer anlaşılamadı. Örnek: /ayar tutar 50 · /ayar kademe 0:20,20:60,30:20"
        not_ = "\nKaldıraç ve marj tipi her coinde bir sonraki yeni emirde uygulanır; açık pozisyonu olan coinde Binance değiştirmeye izin vermeyebilir." if ad in ("kaldirac", "marj") else ""
        return "✅ Kaydedildi. Yeni işlemlerde geçerli.\n" + self.kisa_ayar() + not_

    def durum_metni(self):
        try: h = self.m.hesap(taze=True)
        except Exception as e: return f"⚠️ Binance hesabı okunamadı: {e}"
        with self.m.kilit:
            aktif = [i for i in self.durum["islemler"].values() if not i["bitti"]]
            acik_kd = sum(1 for i in aktif for k in i["kd"] if k["durum"] == "acik")
            bek = self.m.bekleyen_alis()
            g = datetime.now(TR).strftime("%Y-%m-%d"); o = self.durum["ozet"].get(g, {})
            sinir = float(self.a["pozisyon_siniri_kat"]) * h["cuzdan"]
            son = self.durum.get("son_tarama", 0)
        return (f"<b>Durum</b> · {'▶️ işlem açıyor' if self.durum.get('yeni_sinyal') else '⏸ yeni işlem kapalı'}\n"
                f"Cüzdan {nf(h['cuzdan'])} $ · açık K/Z {'+' if h['pnl'] >= 0 else ''}{nf(h['pnl'])} $ · kullanılabilir {nf(h['kullanilabilir'])} $\n"
                f"Açık pozisyon {nf(h['nominal'], 0)} $ + bekleyen alış {nf(bek, 0)} $ / sınır {nf(sinir, 0)} $\n"
                f"Takipte {len(aktif)} işlem · {acik_kd} açık kademe\n"
                f"Bugün: {o.get('sinyal', 0)} sinyal · {o.get('giris', 0)} giriş · {o.get('hedef', 0)} hedef · {o.get('kapanan', 0)} kapanış · "
                f"{'+' if o.get('kz', 0) >= 0 else ''}{nf(o.get('kz', 0))} $\n"
                f"Son tarama {tarih_saat(son) if son else '—'} · {self.kisa_ayar()}")

    def pozisyon_metni(self):
        with self.m.kilit:
            aktif = sorted([i for i in self.durum["islemler"].values() if not i["bitti"]], key=lambda x: x["t"])
            if not aktif: return "Takipte işlem yok."
            satir = []
            for i in aktif[:40]:
                m = self.m.fiyat.get(i["sym"])
                parca = []
                for k in i["kd"]:
                    if k["durum"] == "acik":
                        kz = (m - k["giris_fiyat"]) / k["giris_fiyat"] * 100 if m else 0
                        parca.append(f"%{k['sv']} açık {'+' if kz >= 0 else ''}{nf(kz, 1)}%")
                    elif k["durum"] in ("emirde", "hazir"): parca.append(f"%{k['sv']} alış bekliyor")
                satir.append(f"<b>{i['sym']}</b> {tarih_saat(i['t'])} · hedef {fiyat_yaz(i['hedef'])}\n   " + " · ".join(parca or ["—"]))
            if len(aktif) > 40: satir.append(f"… ve {len(aktif) - 40} işlem daha")
            return "<b>Takipteki işlemler</b>\n" + "\n".join(satir)

    def gecmis_baslat(self, yeniden=False):
        with self.m.kilit:
            if getattr(self, "_gecmis_calisiyor", False):            # çalışan kontrol bitince sıradaki çalışır
                once = getattr(self, "_gecmis_sira", False)
                self._gecmis_sira = True if (once is True or yeniden) else "normal"
                self.gonder("⏳ Bir kontrol zaten çalışıyor; bitince senin isteğin de çalıştırılacak."); return
            self._gecmis_calisiyor = True
        def is_():
            try:
                say = self.m.gecmis_tara(yeniden=yeniden); self.kaydet()
                self.gonder(f"🔎 <b>Son 7 gün kontrol edildi</b>{' (elle kapatılanlar dahil)' if yeniden else ''}\nGirişi bekleyen {say['bekleyen']} sinyale emir kondu · "
                            f"zararda olan {say['zararda']} işleme katılındı\nAtlanan: {say['karda']} kârda açık · "
                            f"{say['iptal']} iptal · {say['biten']} bitmiş")
            except Exception as e:
                log.exception("geçmiş tarama"); self.gonder(f"⚠️ Geçmiş tarama yapılamadı: {e}")
            finally:
                with self.m.kilit:
                    self._gecmis_calisiyor = False
                    sira = getattr(self, "_gecmis_sira", False); self._gecmis_sira = False
                if sira: self.gecmis_baslat(yeniden=(sira is True))
        threading.Thread(target=is_, daemon=True).start()

    def guncelle(self):
        try:
            r = requests.get(KAYNAK, timeout=30); r.raise_for_status()
            yeni = os.path.join(KLASOR, "islem.py.yeni")
            with open(yeni, "w", encoding="utf-8") as f: f.write(r.text)
            import py_compile; py_compile.compile(yeni, doraise=True)
            if open(os.path.join(KLASOR, "islem.py"), encoding="utf-8").read() == r.text:
                os.remove(yeni); return self.gonder("Program zaten güncel.")
            os.replace(yeni, os.path.join(KLASOR, "islem.py"))
        except Exception as e:
            return self.gonder(f"⚠️ Güncellenemedi: {e}")
        self.kaydet(); self.gonder("🔄 Güncellendi, program yeniden başlıyor…")
        os._exit(3)                                                   # systemd yeniden başlatır

    # ---- döngüler
    def tarama_dongusu(self):
        while True:
            try:
                an = self.b.sunucu_ms(); sonraki = an - an % P15 + P15 + 4000
                time.sleep(max(1, (sonraki - an) / 1000))
                if time.time() - getattr(self, "_sem_t", 0) > 3600:
                    self.m.semboller_yenile(); self._sem_t = time.time()
                n, hata = self.m.tara()
                log.info("tarama: %d coin, %d hata", n, hata)
                self.kaydet()
                self.gunluk_rapor()
            except Exception as e:
                log.exception("tarama hatası: %s", e); self.hata_uyar(e); time.sleep(20)

    def gunluk_rapor(self):
        an = datetime.now(TR)
        if an.hour != 3 or self.durum.get("rapor_gun") == an.strftime("%Y-%m-%d"): return
        self.durum["rapor_gun"] = an.strftime("%Y-%m-%d")
        dun = (an - timedelta(days=1)).strftime("%Y-%m-%d"); o = self.durum["ozet"].get(dun, {})
        self.gonder(f"<b>Günlük özet · {dun}</b>\n{o.get('sinyal', 0)} sinyal · {o.get('giris', 0)} giriş · {o.get('hedef', 0)} hedef · "
                    f"{o.get('kapanan', 0)} kapanış\nGerçekleşen K/Z {'+' if o.get('kz', 0) >= 0 else ''}{nf(o.get('kz', 0))} $ (tahmini, komisyon dahil)\n\n" + self.durum_metni())

    def hata_uyar(self, e):
        if time.time() - self.son_hata > 1800:
            self.son_hata = time.time(); self.gonder(f"⚠️ Program hatası: {e}\nDenemeye devam ediyor.")

    def calis(self):
        self.b.zaman_esitle()
        while True:
            try: self.b.tek_yon(); break
            except BinanceHata as e:
                self.gonder(f"⛔ Binance hesabı hedge (çift yönlü) modunda ve değiştirilemedi: {e.mesaj}\n"
                            "Binance'te vadeli işlemler → ayarlar → pozisyon modu → Tek Yönlü yap. Program 5 dakika sonra tekrar deneyecek.")
                time.sleep(300)
        while True:
            try:
                self.m.semboller_yenile(); self._sem_t = time.time()
                yabanci = self.m.baslangic_esle(); self.kaydet()
                h = self.m.hesap(taze=True); break
            except (BinanceHata, BaglantiHata) as e:
                log.warning("açılış: %s", e)
                self.gonder(f"⚠️ Binance'e bağlanılamadı: {e}\nAPI anahtarı, IP kısıtlaması ve vadeli işlem iznini kontrol et. 2 dakika sonra tekrar denenecek.")
                time.sleep(120)
        threading.Thread(target=self.telegram_dinle, daemon=True).start()
        threading.Thread(target=self.tarama_dongusu, daemon=True).start()
        if self.durum.get("yeni_sinyal"): self.gecmis_baslat()            # kapalıyken kaçan sinyaller
        self.gonder(f"🤖 <b>İşlem programı açıldı</b> (sürüm {SURUM})\nCüzdan {nf(h['cuzdan'])} $ · {len(self.m.filtre)} coin taranıyor\n"
                    f"{'▶️ Yeni sinyallerde işlem açılıyor.' if self.durum.get('yeni_sinyal') else '⏸ Yeni işlem kapalı. Başlatmak için /baslat yaz.'}\n"
                    + self.kisa_ayar() + (f"\n⚠️ Takipte olmayan {yabanci} açık emir var." if yabanci else ""))
        sayac = 0
        while True:
            try:
                self.m.dongu(); sayac += 1
                if sayac % 6 == 0: self.kaydet()
                if sayac % 720 == 0: self.b.zaman_esitle()
            except Exception as e:
                log.exception("döngü hatası: %s", e); self.hata_uyar(e); time.sleep(10)
            time.sleep(5)

# ------------------------------------------------------------------ kurulum
def kur():
    a = {}
    if os.path.exists(AYAR_DOSYA):
        with open(AYAR_DOSYA, encoding="utf-8") as f: a = json.load(f)
    print("\n1) Telegram: @BotFather'ın verdiği bot anahtarını (token) yapıştırın.")
    while True:
        try: tok = input("Telegram token: ").strip()
        except (EOFError, KeyboardInterrupt): print("\nİptal."); sys.exit(1)
        try: r = requests.get(f"https://api.telegram.org/bot{tok}/getMe", timeout=15).json()
        except requests.RequestException as e: print("Telegram'a ulaşılamadı:", e); continue
        if r.get("ok"): print("   Bot bulundu: @" + r["result"]["username"]); break
        print("   Bu anahtar geçersiz görünüyor, tekrar deneyin.")
    print("\n2) Binance API anahtarı (API Key) ve gizli anahtar (Secret Key).")
    print("   Gizli anahtar yazarken ekranda görünmez; yapıştırıp Enter'a basın.")
    while True:
        try:
            key = input("API Key: ").strip(); sec = getpass.getpass("Secret Key: ").strip()
        except (EOFError, KeyboardInterrupt): print("\nİptal."); sys.exit(1)
        b = Borsa(key, sec, VARSAYILAN["api_adresi"]); b.zaman_esitle()
        try:
            h = b.hesap()
            print(f"   Vadeli hesap bağlandı. Cüzdan: {nf(h['cuzdan'])} USDT")
        except BinanceHata as e:
            print(f"   Binance kabul etmedi ({e.mesaj}). Vadeli işlem izni ve IP kısıtlamasını kontrol edin."); continue
        except BaglantiHata as e:
            print("   Binance'e ulaşılamadı:", e); continue
        try:
            sb = Borsa(key, sec, "https://api.binance.com"); sb.zaman_esitle()
            k = sb.istek("GET", "/sapi/v1/account/apiRestrictions", imzali=True)
            if k.get("enableWithdrawals"):
                print("   ⛔ Bu anahtarda PARA ÇEKME izni açık. Güvenlik için kabul edilmiyor. Binance'te kapatıp tekrar deneyin."); continue
            if not k.get("enableFutures"):
                print("   ⛔ Bu anahtarda vadeli işlem izni kapalı. 'Vadeli İşlemleri Etkinleştir' kutusunu işaretleyin."); continue
            if not k.get("ipRestrict"):
                print("   ⚠️ Anahtar IP kısıtlamasız. Binance'te bu sunucunun IP adresini eklemeniz önerilir.")
        except Exception as e:
            print("   (izin kontrolü yapılamadı:", e, ")")
        break
    a.update(telegram_token=tok, binance_api_key=key, binance_api_secret=sec)
    kaydet_json(AYAR_DOSYA, a)
    os.chmod(AYAR_DOSYA, 0o600)
    print("\nKaydedildi. Program çalışınca Telegram'da botunuza /start yazın.")

if __name__ == "__main__":
    if "--kur" in sys.argv: kur(); sys.exit(0)
    log.setLevel(logging.INFO)
    fmt = logging.Formatter("%(asctime)s %(levelname)s %(message)s", "%Y-%m-%d %H:%M:%S")
    for h in (logging.StreamHandler(), RotatingFileHandler(os.path.join(KLASOR, "islem.log"), maxBytes=3_000_000, backupCount=5, encoding="utf-8")):
        h.setFormatter(fmt); log.addHandler(h)
    a = ayarlari_oku()
    if not a.get("binance_api_key") or not a.get("telegram_token"):
        print("Önce kurulum: python3 islem.py --kur"); sys.exit(1)
    Uygulama().calis()
