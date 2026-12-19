#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Taker · 1 dakikalık V mumu işlem botu (Binance USDT-M vadeli)

Kural (backtest ile aynı, 2020 – Aralık 2026):
  V mumu  : 1 dk mumda (tepe − dip) / dip ≥ %2, kapanış önceki 2 mumun tepesinin üstünde,
            (V dibi ≤ önceki mumun dibi ya da önceki mum kırmızı), dip = min(V dibi, önceki mumun dibi)
            son 10 mumun (V dahil) en düşüğü, önceki 20 mumda hacim var, coin en az 200 dakikalık
  Filtre  : V mumu hacmi < 1.000.000 $ · son 24 saatte yükseliş < %18 ·
            Binance spot ya da vadeli kaldırma (delist) duyurusu olan coinlerde duyurudan itibaren işlem yok
  Giriş   : dibe tek limit alış (sinyal başına tutar), süre sınırı yok
  İptal   : giriş olmadan fiyat V tepesi + mum boyuna çıkarsa ·
            fiyat dibe %0,2 yaklaşıp değmeden V kapanışına (hedefe) çıkarsa
  Bıçak   : aynı coinde son 3 saatte dibi yeni dipten %3'ten fazla yüksek bir V mumu olduysa girilmez
            (coin basamak basamak düşüyor)
  Fonlama : coinin son ödenmiş fonlama oranı −%0,20 ya da altındaysa girilmez (açığa satış kalabalık)
  Ekleme  : açık işlem 15 dk mum kapanışında dibin %10 altındaysa ve hacim tükenişi varsa (son 2 saatte bir mumun hacmi
            önceki 20 mum ortalamasının 3 katı, girişten beri en düşük fiyat o pencerede, son mumun hacmi ortalamanın altında)
            işlem tutarı kadar piyasa alışı eklenir; tüm pozisyon yine aynı hedefte satılır (işlem başına bir kez)
  Çıkış   : hedef = V kapanışı (limit, sadece azaltma) · girişten 24 saat sonra piyasa fiyatından ·
            girişin %60 altında stop (Binance koşullu emir servisi, sadece azaltma)
  Sınır   : aynı anda en fazla 10 açık işlem. 10 dolunca dolmamış alış emirleri silinir, yer açılınca geri konur;
            10 doluyken dibe değen kurulum atlanır (backtest ile aynı). Aynı anda birkaç emir dolup 10 aşılırsa
            en son açılan fazla işlem hemen piyasa fiyatından kapatılır.

Piyasa verisi Binance websocket'inden (wss://fstream.binance.com/market) anlık gelir; ek paket gerekmez.

Çalıştırma : python3 islem.py          (gerçek emir)
Kurulum    : python3 islem.py --kur    (Telegram ve Binance anahtarlarını sorar, ayarlar.json'a yazar)
"""
import json, os, sys, time, hmac, hashlib, math, threading, logging, urllib.parse, getpass, random, string
import socket, ssl, base64, struct, queue, re
from decimal import Decimal, ROUND_DOWN, ROUND_UP
from datetime import datetime, timezone, timedelta
from logging.handlers import RotatingFileHandler

import requests

SURUM = "2.3"
KLASOR = os.path.dirname(os.path.abspath(__file__))
AYAR_DOSYA = os.path.join(KLASOR, "ayarlar.json")
DURUM_DOSYA = os.path.join(KLASOR, "durum_v2.json")
KAYNAK = "https://raw.githubusercontent.com/kagankoruk-collab/taker/main/islem/islem.py"
TR = timezone(timedelta(hours=3))
P1 = 60_000
SAAT = 3_600_000
GUN = 86_400_000
log = logging.getLogger("islem")

# ---- kural (backtest ile birebir)
ESIK = 2.0              # V mumu en az hareket %
TEPE = 2                # kapanış önceki 2 mumun tepesinin üstünde
DIP_MUM = 10            # dip, son 10 mumun (V dahil) en düşüğü
HACIM_SINIRI = 1_000_000.0
YUKSELIS_SINIRI = 18.0  # son 24 saatte yükseliş %
YAKIN = 0.2             # dibe %0,2 yaklaşıp hedefe çıkarsa iptal
BICAK_SAAT = 3          # bıçak filtresi: aynı coinde son 3 saatteki V mumları
BICAK_ESIK = 3.0        # ... dibi yeni dipten %3'ten fazla yüksekse girilmez
FONLAMA_SINIRI = -0.20  # son ödenmiş fonlama oranı bu değer ya da altındaysa (%) girilmez
SURE = 24 * SAAT        # girişten sonra en uzun süre
M15 = 15 * P1
EKLEME_DERINLIK = 10.0  # ekleme için 15 dk kapanışı dibin en az %10 altında
TUKENIS_KAT = 3.0       # pencerede bir mumun hacmi önceki 20 mum ortalamasının en az 3 katı
TUKENIS_PENCERE = 8     # son 8 mum (2 saat)
TUKENIS_ORT = 20
EN_AZ_MUM = 200         # coin en az 200 dakikalık olmalı
TAMPON = 40             # coin başına bellekte tutulan kapanmış mum
EMIR_TAVANI = 40        # borsada aynı anda en fazla bekleyen alış emri (dibe en yakın olanlar)

VARSAYILAN = {
    "telegram_token": "",
    "telegram_chat_id": "",
    "binance_api_key": "",
    "binance_api_secret": "",
    "api_adresi": "https://fapi.binance.com",
    "ws_adresi": "wss://fstream.binance.com/market/stream",
    "islem_tutari": 100.0,           # işlem başı pozisyon büyüklüğü (USDT)
    "tutar_oto": False,              # True: tutar = cüzdan bakiyesi ÷ bakiye_bolen
    "bakiye_bolen": 20,
    "kaldirac": 10,
    "marj_tipi": "CROSSED",          # CROSSED ya da ISOLATED
    "en_fazla_islem": 10,
    "haric": [],
    "stop_yuzde": 60,                # girişin %60 altında stop (0 = kapalı)
    "bicak": True,                   # bıçak filtresi açık
    "fonlama": True,                 # fonlama filtresi açık
    "ekleme": True,                  # hacim tükenişinde ekleme açık
    "surum": 2,
}
AYAR_ACIKLAMA = {
    "tutar": "işlem başı pozisyon (USDT), ya da 'oto' (bakiye ÷ bölen)",
    "bolen": "oto tutarda bakiyenin bölüneceği sayı",
    "kaldirac": "1–50",
    "marj": "cross ya da izole",
    "maks": "aynı anda en fazla açık işlem (1–50)",
    "stop": "girişin yüzde kaç altında stop (örn. 60), ya da 'kapali'",
    "bicak": "bıçak filtresi: 'acik' ya da 'kapali'",
    "fonlama": "fonlama filtresi: 'acik' ya da 'kapali'",
    "ekleme": "hacim tükenişinde ekleme: 'acik' ya da 'kapali'",
}

# ------------------------------------------------------------------ yardımcılar
def simdi_ms(): return int(time.time() * 1000)
def tarih_saat(ms): return datetime.fromtimestamp(ms / 1000, TR).strftime("%d.%m %H:%M")
def nf(x, d=2): return f"{x:,.{d}f}".replace(",", "X").replace(".", ",").replace("X", ".")
def isaret(x, d=2): return ("+" if x >= 0 else "") + nf(x, d)
def fiyat_yaz(x):
    if x == 0: return "0"
    b = max(2, min(10, 4 - int(math.floor(math.log10(abs(x))))))
    return f"{x:.{b}f}".rstrip("0").rstrip(".").replace(".", ",")

def kaydet_json(yol, veri):
    gecici = yol + ".tmp"
    with open(gecici, "w", encoding="utf-8") as f: json.dump(veri, f, ensure_ascii=False, indent=1)
    os.replace(gecici, yol)

def ayarlari_oku():
    a = json.loads(json.dumps(VARSAYILAN)); disk = {}
    if os.path.exists(AYAR_DOSYA):
        with open(AYAR_DOSYA, encoding="utf-8") as f: disk = json.load(f)
    a.update(disk)
    if disk and disk.get("surum") != 2:          # 1.x'ten geçiş: yeni sistemin başlangıç ayarları
        for k in ("islem_tutari", "tutar_oto", "bakiye_bolen", "kaldirac", "marj_tipi", "en_fazla_islem", "ws_adresi", "surum"):
            a[k] = VARSAYILAN[k]
        a["_gecis"] = True
    return a

def asagi(x, adim):
    a = Decimal(adim); return (Decimal(repr(float(x))) / a).to_integral_value(ROUND_DOWN) * a
def yukari(x, adim):
    a = Decimal(adim); return (Decimal(repr(float(x))) / a).to_integral_value(ROUND_UP) * a
def dstr(d): return format(d.normalize(), "f")

class BinanceHata(Exception):
    def __init__(self, kod, mesaj): super().__init__(f"{kod}: {mesaj}"); self.kod = kod; self.mesaj = mesaj
class BaglantiHata(Exception): pass

# ------------------------------------------------------------------ Binance REST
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
        """İşlem gören kripto vadelileri ve kaldırılacağı ilan edilmiş olanlar (teslim tarihi atanmış / durumu değişmiş)."""
        ex = self.istek("GET", "/fapi/v1/exchangeInfo"); out = {}; kalkacak = set()
        for s in ex["symbols"]:
            if s.get("contractType") != "PERPETUAL" or s.get("quoteAsset") != "USDT": continue
            if s.get("underlyingType") not in ("COIN", "PREMARKET"): continue
            if s.get("status") in ("SETTLING", "DELIVERING", "CLOSE") or int(s.get("deliveryDate") or 4133404800000) < 4_000_000_000_000:
                kalkacak.add(s["symbol"])
            if s.get("status") != "TRADING": continue
            f = {x["filterType"]: x for x in s["filters"]}
            pp = f.get("PERCENT_PRICE", {})
            out[s["symbol"]] = dict(
                tick=f["PRICE_FILTER"]["tickSize"], step=f["LOT_SIZE"]["stepSize"], minqty=float(f["LOT_SIZE"]["minQty"]),
                mstep=f.get("MARKET_LOT_SIZE", f["LOT_SIZE"])["stepSize"],
                mmax=float(f.get("MARKET_LOT_SIZE", f["LOT_SIZE"])["maxQty"]),
                minnot=float(f.get("MIN_NOTIONAL", {}).get("notional", 5)),
                alt=float(pp.get("multiplierDown", 0.85)), ust=float(pp.get("multiplierUp", 1.15)),
                listeleme=int(s.get("onboardDate") or 0))
        return out, kalkacak

    def mumlar(self, sym, limit=TAMPON + 1, bas=None, aralik="1m"):
        d = self.istek("GET", "/fapi/v1/klines", {"symbol": sym, "interval": aralik, "limit": limit, "startTime": bas})
        return [(int(x[0]), float(x[1]), float(x[2]), float(x[3]), float(x[4]), float(x[7])) for x in d or []]

    def acilis_24s(self):
        """Her coinin 24 saat önceki fiyatı (kayan 24 saatlik özet)."""
        return {x["symbol"]: float(x["openPrice"]) for x in self.istek("GET", "/fapi/v1/ticker/24hr") if float(x.get("openPrice") or 0) > 0}

    def son_fonlama(self, sym):
        """Son ödenmiş fonlama oranı (%)."""
        d = self.istek("GET", "/fapi/v1/fundingRate", {"symbol": sym, "limit": 1})
        return float(d[-1]["fundingRate"]) * 100 if d else None

    def anlik_fonlamalar(self):
        return {x["symbol"]: float(x.get("lastFundingRate") or 0) * 100 for x in self.istek("GET", "/fapi/v1/premiumIndex")}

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
        return {o["clientOrderId"]: o for o in self.istek("GET", "/fapi/v1/openOrders", imzali=True) if o["clientOrderId"].startswith("v2")}

    # ---- koşullu emirler (Aralık 2025'ten beri Binance Algo servisi: /fapi/v1/algoOrder)
    def stop_emir(self, sym, miktar, tetik, cid):
        return self.istek("POST", "/fapi/v1/algoOrder", {"algoType": "CONDITIONAL", "symbol": sym, "side": "SELL", "type": "STOP_MARKET",
                          "quantity": miktar, "triggerPrice": tetik, "reduceOnly": "true", "workingType": "CONTRACT_PRICE",
                          "clientAlgoId": cid, "newOrderRespType": "RESULT"}, imzali=True, tekrar=False)

    def stop_sorgu(self, cid):
        return self.istek("GET", "/fapi/v1/algoOrder", {"clientAlgoId": cid}, imzali=True)

    def stop_iptal(self, cid):
        """Stop emrini siler. Silinemiyorsa (tetiklenmiş ya da yok) güncel durumunu döner."""
        try:
            self.istek("DELETE", "/fapi/v1/algoOrder", {"clientAlgoId": cid}, imzali=True)
            return {"algoStatus": "CANCELED"}
        except BinanceHata:
            return self.stop_sorgu(cid)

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

# ------------------------------------------------------------------ websocket (sadece standart kütüphane)
class WSIstemci:
    """Basit websocket istemcisi (RFC 6455). Kopunca kendiliğinden yeniden bağlanır; 23 saatte bir yeniler."""
    GUID = b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

    def __init__(self, url, mesaj_cb, ad="ws", bagli_cb=None):
        self.url, self.cb, self.ad, self.bagli_cb = url, mesaj_cb, ad, bagli_cb
        self.s = None; self.buf = bytearray(); self.pos = 0; self.dur = False; self.kilit = threading.Lock()
        self.son_veri = 0.0; self.baglanti = 0

    def _baglan(self):
        u = urllib.parse.urlsplit(self.url); guvenli = u.scheme == "wss"
        host, port = u.hostname, u.port or (443 if guvenli else 80)
        yol = (u.path or "/") + ("?" + u.query if u.query else "")
        ham = socket.create_connection((host, port), timeout=15)
        s = ssl.create_default_context().wrap_socket(ham, server_hostname=host) if guvenli else ham
        anahtar = base64.b64encode(os.urandom(16))
        s.sendall((f"GET {yol} HTTP/1.1\r\nHost: {host}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                   f"Sec-WebSocket-Key: {anahtar.decode()}\r\nSec-WebSocket-Version: 13\r\n"
                   f"User-Agent: taker-islem/{SURUM}\r\n\r\n").encode())
        buf = b""
        while b"\r\n\r\n" not in buf:
            p = s.recv(4096)
            if not p: raise ConnectionError("el sıkışma kesildi")
            buf += p
            if len(buf) > 65536: raise ConnectionError("el sıkışma çok uzun")
        bas, kalan = buf.split(b"\r\n\r\n", 1)
        satirlar = bas.split(b"\r\n")
        if b" 101" not in satirlar[0]: raise ConnectionError(satirlar[0].decode(errors="replace"))
        beklenen = base64.b64encode(hashlib.sha1(anahtar + self.GUID).digest())
        basliklar = {x.split(b":", 1)[0].strip().lower(): x.split(b":", 1)[1].strip() for x in satirlar[1:] if b":" in x}
        if basliklar.get(b"sec-websocket-accept") != beklenen: raise ConnectionError("el sıkışma doğrulanamadı")
        self.s = s; self.buf = bytearray(kalan); self.pos = 0

    def _oku(self, n):
        while len(self.buf) - self.pos < n:
            if self.pos: del self.buf[:self.pos]; self.pos = 0
            p = self.s.recv(262144)
            if not p: raise ConnectionError("bağlantı kapandı")
            self.buf += p; self.son_veri = time.time()
        out = bytes(self.buf[self.pos:self.pos + n]); self.pos += n
        return out

    def _cerceve(self):
        b1, b2 = self._oku(2)
        fin, op, maskeli, n = b1 & 0x80, b1 & 0x0F, b2 & 0x80, b2 & 0x7F
        if n == 126: n = struct.unpack(">H", self._oku(2))[0]
        elif n == 127: n = struct.unpack(">Q", self._oku(8))[0]
        mk = self._oku(4) if maskeli else None
        veri = self._oku(n)
        if mk: veri = bytes(b ^ mk[i % 4] for i, b in enumerate(veri))
        return fin, op, veri

    def gonder(self, op, veri=b""):
        mk = os.urandom(4); n = len(veri)
        bas = bytes([0x80 | op]) + (bytes([0x80 | n]) if n < 126 else
                                     bytes([0x80 | 126]) + struct.pack(">H", n) if n < 65536 else
                                     bytes([0x80 | 127]) + struct.pack(">Q", n))
        govde = bytes(b ^ mk[i % 4] for i, b in enumerate(veri))
        with self.kilit: self.s.sendall(bas + mk + govde)

    def kapat(self):
        try:
            if self.s: self.s.close()
        except Exception: pass

    def calis(self):
        bekle = 1
        while not self.dur:
            try:
                self._baglan(); self.baglanti = time.time(); self.son_veri = time.time()
                self.s.settimeout(90); bekle = 1; parca = []
                log.info("%s bağlandı", self.ad)
                if self.bagli_cb: self.bagli_cb()
                while not self.dur:
                    if time.time() - self.baglanti > 23 * 3600: break          # Binance bağlantıyı 24 saatte keser
                    fin, op, veri = self._cerceve()
                    if op == 9: self.gonder(10, veri)                           # ping → pong
                    elif op == 8: break
                    elif op in (0, 1, 2):
                        parca.append(veri)
                        if fin:
                            m = b"".join(parca); parca = []
                            try: self.cb(m)
                            except Exception: log.exception("%s mesaj işlenemedi", self.ad)
            except Exception as e:
                log.warning("%s bağlantı: %s", self.ad, e)
            finally:
                self.kapat()
            if not self.dur:
                time.sleep(bekle); bekle = min(30, bekle * 2)

# ------------------------------------------------------------------ piyasa verisi (1 dk mumlar)
class Piyasa:
    """Tüm coinlerin 1 dk mumlarını websocket'ten takip eder. Kapanan her mum kuyruğa düşer."""
    GRUP = 150

    def __init__(self, borsa, ws_adres):
        self.b, self.ws_adres = borsa, ws_adres.rstrip("/")
        self.mum = {}; self.fiyat = {}; self.eksik = set(); self.hazir = set()
        self.kuyruk = queue.Queue(); self.kilit = threading.Lock()
        self.istemciler = []; self.semboller = []
        self.son_kapanis = 0; self.son_mesaj = 0

    def mumlar(self, sym):
        with self.kilit: return list(self.mum.get(sym, ()))

    def baslat(self, semboller):
        self.semboller = sorted(semboller)
        for i in range(0, len(self.semboller), self.GRUP):
            grup = self.semboller[i:i + self.GRUP]
            url = self.ws_adres + "?streams=" + "/".join(s.lower() + "@kline_1m" for s in grup)
            w = WSIstemci(url, self.mesaj, ad=f"piyasa-{i // self.GRUP + 1}")
            threading.Thread(target=w.calis, daemon=True).start(); self.istemciler.append(w)
        threading.Thread(target=self.doldur, args=([s for s in self.semboller if s not in self.hazir],), daemon=True).start()

    def yenile(self, semboller):
        """Coin listesi değişince bağlantıları yeniden kurar."""
        if sorted(semboller) == self.semboller: return
        for w in self.istemciler: w.dur = True; w.kapat()
        self.istemciler = []
        with self.kilit:
            for s in list(self.mum):
                if s not in semboller: self.mum.pop(s, None); self.hazir.discard(s)
        self.baslat(semboller)

    def mesaj(self, ham):
        j = json.loads(ham); d = j.get("data") or j; k = d.get("k")
        if not k: return
        sym = d.get("s") or k.get("s"); c = float(k["c"])
        self.fiyat[sym] = c; self.son_mesaj = time.time()
        if not k.get("x"): return
        m = (int(k["t"]), float(k["o"]), float(k["h"]), float(k["l"]), c, float(k["q"]))
        with self.kilit:
            liste = self.mum.setdefault(sym, [])
            if liste and m[0] <= liste[-1][0]: return
            if liste and m[0] != liste[-1][0] + P1: self.eksik.add(sym)
            liste.append(m); del liste[:-TAMPON]
        self.son_kapanis = time.time()
        self.kuyruk.put((sym, m[0]))

    def tek_doldur(self, sym):
        k = [x for x in self.b.mumlar(sym, TAMPON + 1) if x[0] + P1 <= self.b.sunucu_ms()]
        with self.kilit:
            eski = {x[0]: x for x in self.mum.get(sym, [])}
            for x in k: eski[x[0]] = x
            self.mum[sym] = sorted(eski.values())[-TAMPON:]
            self.eksik.discard(sym); self.hazir.add(sym)

    def doldur(self, semboller):
        """Açılışta her coinin son mumlarını REST'ten çeker (4 kol, saniyede ~15 istek)."""
        def kol(liste):
            for sym in liste:
                try: self.tek_doldur(sym)
                except Exception as e: log.warning("%s mumları alınamadı: %s", sym, e); self.eksik.add(sym)
                time.sleep(0.25)
        kollar = [threading.Thread(target=kol, args=(semboller[i::4],), daemon=True) for i in range(4)]
        for k in kollar: k.start()
        for k in kollar: k.join()
        log.info("mum geçmişi dolduruldu: %d coin", len(self.hazir))

    def bagli_sayi(self):
        return sum(1 for w in self.istemciler if w.s is not None and time.time() - w.son_veri < 120)

# ------------------------------------------------------------------ kaldırma (delist) duyuruları
DUYURU_LISTE = "https://www.binance.com/bapi/composite/v1/public/cms/article/list/query"
DUYURU_DETAY = "https://www.binance.com/bapi/composite/v1/public/cms/article/detail/query"
SEMBOL_RE = re.compile(r"(?<![0-9A-Z])([0-9A-Z]{2,}USDT)(?![0-9A-Z])")
SPOT_RE = re.compile(r"^Binance Will Delist (.+?) on \d{4}-\d{2}-\d{2}")

def _metin(dugum, out):
    if isinstance(dugum, dict):
        if dugum.get("node") == "text": out.append(dugum.get("text", ""))
        for ch in dugum.get("child", []) or []: _metin(ch, out)

def duyuru_sembolleri(baslik, detay_al, bilinen):
    """Duyuru başlığından (gerekirse metninden) etkilenen vadeli sembolleri çıkarır."""
    out = set()
    if baslik.startswith("Binance Futures Will Delist"):
        out = set(SEMBOL_RE.findall(baslik))
        if not out:
            try: out = set(SEMBOL_RE.findall(detay_al()))
            except Exception as e: log.warning("duyuru metni alınamadı: %s", e)
    m = SPOT_RE.match(baslik)
    if m:
        for tok in [x.strip() for x in re.split(r",|\band\b|&", m.group(1)) if x.strip()]:
            for on in ("", "1000", "1000000", "1M"):
                if on + tok + "USDT" in bilinen: out.add(on + tok + "USDT")
    return out

class Duyurular:
    def __init__(self):
        self.s = requests.Session(); self.s.headers["User-Agent"] = "Mozilla/5.0"

    def liste(self, sayfa=1, adet=20):
        r = self.s.get(DUYURU_LISTE, params={"type": 1, "catalogId": 161, "pageNo": sayfa, "pageSize": adet}, timeout=20).json()
        return r["data"]["catalogs"][0]["articles"]

    def detay(self, kod):
        d = self.s.get(DUYURU_DETAY, params={"articleCode": kod}, timeout=20).json()["data"]
        out = []
        try: _metin(json.loads(d.get("body") or "{}"), out)
        except Exception: out = [d.get("body") or ""]
        return " ".join(out)

# ------------------------------------------------------------------ strateji motoru
SONUC = {"hedef": "✅ HEDEF", "sure": "⏱ 24 SAAT DOLDU", "elle": "✋ ELLE KAPANDI", "kapat": "⛔ KAPATILDI", "stop": "🛑 STOP",
         "fazla": "↩️ SINIR AŞILDI, KAPATILDI"}

def v_mumu(k):
    """k: ardışık kapanmış 1 dk mumlar (t,o,h,l,c,q). Son mum V mumuysa kurulum bilgisini döner."""
    if len(k) < 22 or k[-1][0] - k[-21][0] != 20 * P1: return None
    t, o, h, l, c, q = k[-1]
    if l <= 0 or (h - l) / l * 100 < ESIK: return None
    if any(c <= k[-1 - j][2] for j in range(1, TEPE + 1)): return None
    po, pl, pc = k[-2][1], k[-2][3], k[-2][4]
    if not (l <= pl or pc < po): return None
    d = min(l, pl)
    if d <= 0 or c <= d: return None
    if min(x[3] for x in k[-DIP_MUM:]) < d: return None
    if not sum(x[5] for x in k[-21:-1]) > 0: return None
    return dict(t=t, dip=d, hedef=c, iptal=h + (h - l), hareket=(h - l) / l * 100, hacim=q)

def mum_yolu(o, h, l, c):
    """Mum içi yol (backtest ile aynı): yeşil o→l→h→c, kırmızı o→h→l→c."""
    return ((o, l), (l, h), (h, c)) if c >= o else ((o, h), (h, l), (l, c))

class Motor:
    def __init__(self, borsa, piyasa, ayar, durum, bildir, saat=None):
        self.b, self.p, self.a, self.d, self.bildir = borsa, piyasa, ayar, durum, bildir
        self.saat = saat or borsa.sunucu_ms
        self.kilit = threading.RLock()
        self.filtre = {}; self.acilis = {}; self.acilis_t = 0
        self._hesap = None; self._hesap_t = 0
        for k, v in (("kurulumlar", {}), ("sayac", 0), ("ayarli", {}), ("gorulen", {}), ("yeni_sinyal", False),
                     ("ozet", {}), ("delist", {}), ("delist_kod", []), ("gecmis", []), ("atlanan", 0), ("vgecmis", {}), ("artik_stop", [])):
            self.d.setdefault(k, v)
        self.d.setdefault("etiket", "".join(random.choice(string.ascii_lowercase + string.digits) for _ in range(3)))

    # ---- yardımcılar
    def fiyat(self, sym): return self.p.fiyat.get(sym)

    def hesap(self, taze=False):
        if taze or self._hesap is None or self.saat() - self._hesap_t > 30_000:
            self._hesap = self.b.hesap(); self._hesap_t = self.saat()
        return self._hesap

    def tutar(self):
        if self.a.get("tutar_oto"):
            return max(0.0, self.hesap()["cuzdan"] / max(1, float(self.a.get("bakiye_bolen") or 20)))
        return float(self.a["islem_tutari"])

    def maks(self): return int(self.a.get("en_fazla_islem") or 10)

    def gun_ozet(self, anahtar, deger=1):
        g = datetime.fromtimestamp(self.saat() / 1000, TR).strftime("%Y-%m-%d")
        o = self.d["ozet"].setdefault(g, {}); o[anahtar] = o.get(anahtar, 0) + deger
        for eski in sorted(self.d["ozet"])[:-10]: del self.d["ozet"][eski]

    def aktif(self, *durumlar):
        return [k for k in self.d["kurulumlar"].values() if k["durum"] in durumlar]

    def cid(self, k, tur, n=0): return f"v2{self.d['etiket']}{k['id']}{tur}{n}"

    def sembol_ayarla(self, sym):
        a = f"{self.a['kaldirac']}|{self.a['marj_tipi']}"
        if self.d["ayarli"].get(sym) != a:
            self.b.ayarla(sym, self.a["kaldirac"], self.a["marj_tipi"]); self.d["ayarli"][sym] = a

    def semboller_yenile(self):
        f, kalkacak = self.b.semboller()
        if f: self.filtre = f
        an = self.saat()
        for s in kalkacak:
            if s not in self.d["delist"]:
                self.d["delist"][s] = an; self.kaldirma_haberi(s, "Binance vadeli sözleşme listesi")
        return f

    def acilis_yenile(self):
        if self.saat() - self.acilis_t > 30_000:
            try: self.acilis = self.b.acilis_24s(); self.acilis_t = self.saat()
            except Exception as e: log.warning("24 saatlik fiyatlar alınamadı: %s", e)

    def fonlama(self, sym):
        """Son ödenmiş fonlama oranı (%), 10 dk önbellekli. Alınamazsa anlık orana, o da yoksa None'a düşer."""
        on = getattr(self, "_fon", None)
        if on is None: on = self._fon = {}
        v = on.get(sym)
        if v and self.saat() - v[1] < 600_000: return v[0]
        try:
            f = self.b.son_fonlama(sym); on[sym] = (f, self.saat()); return f
        except (BinanceHata, BaglantiHata) as e:
            log.warning("%s fonlama alınamadı: %s", sym, e)
            return getattr(self, "anlik_fon", {}).get(sym)

    def yukselis_24s(self, sym, t, c):
        """V kapanışının 24 saat önceki fiyata göre yükselişi (%)."""
        o = self.acilis.get(sym) if self.saat() - self.acilis_t < 120_000 else None
        if not o:
            try:
                k = self.b.mumlar(sym, 1, bas=t - GUN); o = k[0][1] if k else None
            except Exception: o = None
        return (c / o - 1) * 100 if o else None

    # ---- kapanan mum
    def mum_kapandi(self, sym, t):
        """Websocket'ten kapanan her 1 dk mum için: bekleyen kurulumların kuralları, sonra V mumu taraması."""
        if sym in self.p.eksik:
            try: self.p.tek_doldur(sym)
            except Exception as e: log.warning("%s eksik mumlar alınamadı: %s", sym, e); return
        k = self.p.mumlar(sym)
        if not k or k[-1][0] != t: return
        with self.kilit:
            for kur in self.aktif("bekliyor", "emirde"):
                if kur["sym"] == sym: self.mum_kurallari(kur, k[-1])
            if sym not in self.p.hazir or sym not in self.filtre or sym in self.a.get("haric", []): return
            if t - self.filtre[sym]["listeleme"] < EN_AZ_MUM * P1: return
            s = v_mumu(k)
            if not s or self.d["gorulen"].get(sym, 0) >= s["t"]: return
            self.d["gorulen"][sym] = s["t"]
            gec = self.d["vgecmis"].setdefault(sym, [])                    # bıçak: bu coinin son 3 saatteki V dipleri
            gec[:] = [x for x in gec if x[0] >= s["t"] - BICAK_SAAT * SAAT]
            bicak = any(x[1] > s["dip"] * (1 + BICAK_ESIK / 100) for x in gec)
            gec.append([s["t"], s["dip"]])
            self.gun_ozet("sinyal")
            if not self.d["yeni_sinyal"]: return
            neden = None
            if s["hacim"] >= HACIM_SINIRI: neden = "hacim"
            elif sym in self.d["delist"]: neden = "kaldırma haberi"
            elif bicak and self.a.get("bicak", True): neden = "bıçak"
            else:
                s["yuk24"] = self.yukselis_24s(sym, s["t"], s["hedef"])
                if s["yuk24"] is None: neden = "24 saatlik fiyat yok"
                elif s["yuk24"] >= YUKSELIS_SINIRI: neden = "24 saatte yükseliş"
                elif self.a.get("fonlama", True):
                    s["fon"] = self.fonlama(sym)
                    if s["fon"] is not None and s["fon"] <= FONLAMA_SINIRI: neden = "fonlama"
            if neden:
                self.gun_ozet("filtre")
                if neden == "bıçak": self.gun_ozet("bicak"); self.bildir("atla", f"{sym} (bıçak: son 3 saatte daha yüksek dipli V mumu)")
                if neden == "fonlama": self.gun_ozet("fonlama"); self.bildir("atla", f"{sym} (fonlama %{nf(s['fon'], 3)})")
                log.info("%s V mumu %s filtrelendi (%s)", sym, tarih_saat(s["t"]), neden); return
            self.yeni_kurulum(sym, s)

    def mum_kurallari(self, kur, m):
        """Girişi olmamış kurulumu kapanan mumla kontrol eder (backtest ile aynı mum içi yol)."""
        t, o, h, l, c, q = m
        if t <= kur.get("son_mum", kur["t"]): return
        kur["son_mum"] = t
        d, yk = kur["dip"], kur["dip"] * (1 + YAKIN / 100)
        for a, b in mum_yolu(o, h, l, c):
            if b < a:
                if b <= d:
                    if kur["durum"] == "bekliyor":                 # emirde değildi: yer yoktu ya da sırada başkası vardı
                        self.kurulum_bitir(kur, "atlandi", "dibe değdi, emir yoktu (10 işlem dolu ya da teminat yetersiz)")
                    return                                         # emirdeyse Binance doldurur
                if b <= yk: kur["yakin"] = True
            elif b > a:
                if b >= kur["iptal"]: return self.kurulum_iptal(kur, "iptal seviyesi")
                if kur.get("yakin") and b >= kur["hedef"]: return self.kurulum_iptal(kur, "dibe %0,2 yaklaşıp hedefe döndü")

    def yeni_kurulum(self, sym, s):
        self.d["sayac"] += 1
        kur = dict(id=format(self.d["sayac"], "x"), sym=sym, t=s["t"], dip=s["dip"], hedef=float(s["hedef"]), iptal=s["iptal"],
                   hareket=s["hareket"], hacim=s["hacim"], yuk24=s.get("yuk24"), durum="bekliyor", olusma=self.saat(), son_mum=s["t"])
        self.d["kurulumlar"][kur["id"]] = kur
        self.gun_ozet("kurulum")
        self.bildir("sinyal", f"{sym} · dip {fiyat_yaz(s['dip'])} → hedef {fiyat_yaz(s['hedef'])} (+%{nf((s['hedef'] / s['dip'] - 1) * 100, 1)})")
        self.yerlestir()

    # ---- yer yönetimi: açık + emirdeki ≤ en fazla işlem
    def yerlestir(self):
        """Backtest'teki 10 işlem kuralı: açık işlem sayısı sınırın altındayken bekleyen her kuruluma dip emri konur.
        Sınır dolunca dolmamış alış emirleri silinir (kurulumlar sırada bekler), yer açılınca geri konur.
        Aynı anda birkaç emir dolup sınır aşılırsa en son açılan fazla işlemler hemen kapatılır."""
        if getattr(self, "_yer", False): self._yer_tekrar = True; return
        self._yer = True
        try:
            for _ in range(3):
                self._yer_tekrar = False; self._yerlestir()
                if not self._yer_tekrar: break
        finally:
            self._yer = False

    def _yerlestir(self):
        acik = self.aktif("acik")
        if len(acik) > self.maks():                                   # aynı anda dolan emirler sınırı aştı
            for kur in sorted(acik, key=lambda k: k["giris_t"], reverse=True)[:len(acik) - self.maks()]:
                if not kur.get("c_cid"): kur["fazla"] = True; self.piyasa_kapat(kur, "fazla")
        if len(self.aktif("acik")) >= self.maks():
            for kur in self.aktif("emirde"):
                if not kur.get("dolan"): self.emir_sil(kur, "10 işlem dolu", geri=True)
            return
        if not self.d.get("yeni_sinyal"): return
        yer = EMIR_TAVANI - len(self.aktif("emirde"))                 # teminat için borsadaki alış emri sayısına tavan
        for kur in sorted(self.aktif("bekliyor"), key=lambda k: (self.fiyat(k["sym"]) or 9e99) / k["dip"]):
            if yer <= 0 or len(self.aktif("acik")) >= self.maks(): break
            if kur["durum"] == "bekliyor" and self.alis_koy(kur): yer -= 1

    # ---- emirler
    def miktar_hesapla(self, f, deger, px):
        q = asagi(deger / px, f["step"])
        if float(q) < f["minqty"]: q = yukari(f["minqty"], f["step"])
        if float(q) * px < f["minnot"]:
            q = yukari(f["minnot"] * 1.01 / px, f["step"])
            if float(q) * px > max(deger * 1.6, f["minnot"] * 1.3): return None
        return q

    def alis_koy(self, kur):
        """Dibe limit alış koyar. Başarılıysa True."""
        sym = kur["sym"]; f = self.filtre.get(sym); m = self.fiyat(sym)
        if not f or not m: return False
        if m <= kur["dip"]:                                          # sırada beklerken fiyat dibi kırmış: backtest gibi atla
            self.kurulum_bitir(kur, "atlandi", "dibe değdi, emir yoktu (10 işlem dolu ya da teminat yetersiz)"); return False
        if kur["dip"] < m * f["alt"] * 1.003: return False          # fiyat bandı dışında: fiyat yaklaşınca konur
        px = asagi(kur["dip"], f["tick"])
        q = self.miktar_hesapla(f, self.tutar(), float(px))
        if q is None: self.kurulum_bitir(kur, "atlandi", "en küçük emir tutarı"); return False
        try:
            h = self.hesap()
            if float(q) * float(px) / max(1, float(self.a["kaldirac"])) > h["kullanilabilir"]:
                self.teminat_uyar(); return False
        except (BinanceHata, BaglantiHata): return False
        kur["en"] = kur.get("en", 0) + 1
        cid = self.cid(kur, "g", kur["en"])
        try:
            self.sembol_ayarla(sym)
            o = self.b.emir(sym, "BUY", "LIMIT", dstr(q), dstr(px), cid=cid)
        except BaglantiHata:
            try: o = self.b.sorgu(sym, cid)
            except Exception: return False
        except BinanceHata as e:
            if e.kod in (-4024, -4016, -4131): return False            # bant: sonra tekrar
            if e.kod in (-2019, -2027, -2028): self.teminat_uyar(); return False
            self.kurulum_bitir(kur, "atlandi", f"Binance: {e.mesaj}"); return False
        kur.update(durum="emirde", cid=cid, miktar=float(q), dolan=0.0, emir_t=self.saat(), alis_fiyat=float(px))
        kur.pop("biz_sildik", None)
        self._hesap = None
        self.emir_durumu(kur, o)
        return True

    def teminat_uyar(self):
        if self.saat() - self.d.get("teminat_bildirim", 0) > 1_800_000:
            self.d["teminat_bildirim"] = self.saat()
            self.bildir("uyari", "⚠️ Kullanılabilir teminat yetersiz: yeni alış emri konamıyor. Bakiyeyi ya da /ayar tutar değerini kontrol et.")

    def emir_durumu(self, kur, o):
        st = o.get("status"); dolan = float(o.get("executedQty") or 0)
        if st == "FILLED" or (st in ("CANCELED", "EXPIRED") and dolan > 0):
            self.giris(kur, dolan, float(o.get("avgPrice") or kur["dip"]), int(o.get("updateTime") or self.saat()))
        elif st in ("CANCELED", "EXPIRED", "REJECTED"):
            if kur.get("geri"):                                      # sıra değişimi: kurulum beklemeye döner
                kur.pop("geri", None); kur.pop("cid", None); kur["durum"] = "bekliyor"; kur["dolan"] = 0.0
            elif kur.get("biz_sildik"):
                self.kurulum_bitir(kur, "iptal", kur.get("neden") or "iptal")
            else:
                self.bildir("uyari", f"✕ <b>{kur['sym']}</b> alış emri Binance'te silinmiş, kurulum kapatıldı")
                self.kurulum_bitir(kur, "iptal", "emir dışarıdan silindi")
        elif st == "PARTIALLY_FILLED":
            kur["dolan"] = dolan

    def giris(self, kur, miktar, px, t):
        kur.update(durum="acik", dolan=miktar, giris_fiyat=px, giris_t=t, tp_n=0)
        kur.pop("tp_cid", None); kur.pop("geri", None)
        self._hesap = None
        self.gun_ozet("giris")
        self.bildir("giris", f"🟢 <b>GİRİŞ · {kur['sym']}</b>\n{nf(miktar * px)} $ @ {fiyat_yaz(px)} → hedef {fiyat_yaz(kur['hedef'])} "
                    f"(+%{nf((kur['hedef'] / px - 1) * 100, 1)})\nSüre sonu {tarih_saat(t + SURE)} · açık {len(self.aktif('acik'))}/{self.maks()}"
                    + (f" · stop {fiyat_yaz(kur['dip'] * (1 - float(self.a.get('stop_yuzde') or 0) / 100))}" if float(self.a.get("stop_yuzde") or 0) > 0 else ""))
        self.hedef_koy(kur)
        self.stop_koy(kur)

    def stop_koy(self, kur):
        """Girişin %stop_yuzde altına sadece azaltma yönünde stop-piyasa emri (Binance koşullu emir servisi)."""
        y = float(self.a.get("stop_yuzde") or 0)
        if y <= 0 or kur["durum"] != "acik" or kur.get("stop_cid") or kur.get("c_cid"): return
        sym = kur["sym"]; f = self.filtre.get(sym)
        if not f: return
        q = asagi(kur["dolan"], f["step"]); tetik = asagi(kur["dip"] * (1 - y / 100), f["tick"])
        if float(q) <= 0 or float(tetik) <= 0: return
        m = self.fiyat(sym)
        if m and m <= float(tetik): return self.piyasa_kapat(kur, "stop")       # fiyat zaten stop seviyesinin altında
        kur["st_n"] = kur.get("st_n", 0) + 1
        cid = self.cid(kur, "s", kur["st_n"])
        try:
            self.b.stop_emir(sym, dstr(q), dstr(tetik), cid)
        except BaglantiHata:
            try: self.b.stop_sorgu(cid)
            except Exception: kur["stop_hata_t"] = self.saat(); return
        except BinanceHata as e:
            kur["stop_hata_t"] = self.saat(); log.warning("%s stop emri: %s", sym, e)
            if self.saat() - self.d.get("stop_bildirim", 0) > 3_600_000:
                self.d["stop_bildirim"] = self.saat()
                self.bildir("uyari", f"⚠️ <b>{sym}</b> stop emri konamadı ({e.mesaj}). Dakikada bir tekrar denenecek.")
            return
        kur["stop_cid"] = cid; kur["stop_fiyat"] = float(tetik); kur.pop("stop_hata_t", None)

    def stop_kontrol(self, kur):
        """Stop çalıştıysa hedef emrini siler ve işlemi kapatır; dışarıdan silindiyse yeniden konur."""
        o = self.b.stop_sorgu(kur["stop_cid"]); st = (o.get("algoStatus") or "").upper(); q = float(o.get("actualQty") or 0)
        if q > 0 or st == "FINISHED":
            if kur.get("tp_cid"):
                try: self.hedef_durumu(kur, self.b.iptal(kur["sym"], kur["tp_cid"]))
                except (BinanceHata, BaglantiHata) as e: log.warning("%s hedef emri silinemedi: %s", kur["sym"], e)
                if kur["durum"] != "acik": return
            kur.pop("stop_cid", None)
            self.kapandi(kur, "stop", float(o.get("actualPrice") or 0) or kur.get("stop_fiyat", 0),
                         int(o.get("triggerTime") or o.get("updateTime") or self.saat()), taker=True)
        elif st in ("CANCELED", "EXPIRED", "REJECTED"):
            kur.pop("stop_cid", None); kur["stop_hata_t"] = self.saat() - 50_000      # kısa süre sonra yeniden konur

    def stop_sil(self, kur):
        """Piyasa kapanışından önce stopu siler. True: devam edilebilir · False: sonra tekrar denenmeli."""
        cid = kur.get("stop_cid")
        if not cid: return True
        try: o = self.b.stop_iptal(cid)
        except (BinanceHata, BaglantiHata) as e:
            log.warning("%s stop silinemedi: %s", kur["sym"], e); return False
        st = (o.get("algoStatus") or "").upper(); q = float(o.get("actualQty") or 0)
        if q > 0 or st in ("FINISHED", "TRIGGERED"):
            if q > 0 or st == "FINISHED": self.stop_kontrol(kur)
            return False
        kur.pop("stop_cid", None)
        return True

    def hedef_koy(self, kur):
        sym = kur["sym"]; f = self.filtre.get(sym); m = self.fiyat(sym)
        if not f or not m: return
        if m >= kur["hedef"]: return self.piyasa_kapat(kur, "hedef")        # fiyat hedefin üstüne sıçramış
        if kur["hedef"] > m * f["ust"] * 0.997: return                      # bant dışında, fiyat yaklaşınca konur
        q = asagi(kur["dolan"], f["step"])
        if float(q) <= 0: return self.kapandi(kur, "elle", m)
        kur["tp_n"] = kur.get("tp_n", 0) + 1
        cid = self.cid(kur, "h", kur["tp_n"])
        try:
            o = self.b.emir(sym, "SELL", "LIMIT", dstr(q), dstr(asagi(kur["hedef"], f["tick"])), azalt=True, cid=cid)
        except BaglantiHata:
            try: o = self.b.sorgu(sym, cid)
            except Exception: return
        except BinanceHata as e:
            if e.kod in (-4024, -4016, -4131): return
            if e.kod == -2022: return self.pozisyon_yok(kur)
            log.warning("%s hedef emri: %s", sym, e); return
        kur["tp_cid"] = cid
        self.hedef_durumu(kur, o)

    def hedef_durumu(self, kur, o):
        st = o.get("status"); dolan = float(o.get("executedQty") or 0)
        if st == "FILLED":
            self.kapandi(kur, "hedef", float(o.get("avgPrice") or kur["hedef"]), int(o.get("updateTime") or self.saat()))
        elif st in ("CANCELED", "EXPIRED", "REJECTED"):
            kur.pop("tp_cid", None)
            if dolan > 0:
                kur.setdefault("kismi", []).append([dolan, float(o.get("avgPrice") or kur["hedef"])])
                kur["dolan"] = max(0.0, kur["dolan"] - dolan)
                if kur["dolan"] <= 0: self.kapandi(kur, "hedef", kur["hedef"])

    def piyasa_kapat(self, kur, sonuc):
        sym = kur["sym"]; f = self.filtre.get(sym) or {}
        if not self.stop_sil(kur): return
        if kur["durum"] != "acik": return
        if kur.get("tp_cid"):
            try: o = self.b.iptal(sym, kur["tp_cid"])
            except (BinanceHata, BaglantiHata) as e: log.warning("hedef emri silinemedi: %s", e); return
            self.hedef_durumu(kur, o)
            if kur["durum"] != "acik": return
        q = asagi(kur["dolan"], f.get("mstep", "0.001"))
        if float(q) <= 0: return self.kapandi(kur, sonuc, self.fiyat(sym) or 0)
        kur["c_n"] = kur.get("c_n", 0) + 1
        cid = self.cid(kur, "c", kur["c_n"])
        try:
            o = self.b.emir(sym, "SELL", "MARKET", dstr(q), azalt=True, cid=cid)
        except BaglantiHata:
            try: o = self.b.sorgu(sym, cid)
            except Exception: return
        except BinanceHata as e:
            if e.kod == -2022: return self.pozisyon_yok(kur)
            log.warning("%s piyasa kapanışı: %s", sym, e); return
        if o.get("status") == "FILLED":
            self.kapandi(kur, sonuc, float(o.get("avgPrice") or self.fiyat(sym) or 0), int(o.get("updateTime") or self.saat()), taker=True)
        else:
            kur["c_cid"] = cid; kur["c_sonuc"] = sonuc

    def pozisyon_yok(self, kur):
        self.bildir("elle", f"✋ <b>{kur['sym']}</b>: Binance'te pozisyon bulunamadı (elle kapatılmış olabilir). Takipten çıkarıldı.")
        self.kapandi(kur, "elle", self.fiyat(kur["sym"]) or 0, bildir=False)

    def kapandi(self, kur, sonuc, px, t=None, taker=False, bildir=True):
        kis = kur.pop("kismi", [])
        q = kur.get("dolan", 0); giris = kur.get("giris_fiyat", kur["dip"])
        toplam_q = q + sum(x[0] for x in kis)
        brut = q * (px - giris) + sum(a * (b - giris) for a, b in kis)
        ucret = toplam_q * giris * 0.0002 + q * px * (0.0005 if taker else 0.0002) + sum(a * b * 0.0002 for a, b in kis) + kur.get("ek_ucret", 0)
        kz = brut - ucret
        kur.update(durum="kapandi", sonuc=sonuc, cikis_fiyat=px, cikis_t=t or self.saat(), kz=kz, dolan=toplam_q, bitis=self.saat())
        kur.pop("tp_cid", None); kur.pop("c_cid", None)
        if kur.get("stop_cid"):                                   # hedef ya da elle kapanış: stop artık gereksiz
            cid = kur.pop("stop_cid")
            try: self.b.stop_iptal(cid)
            except (BinanceHata, BaglantiHata): self.d["artik_stop"].append(cid)
        self._hesap = None
        self.gun_ozet("kapanan"); self.gun_ozet("kz", kz)
        if sonuc == "hedef": self.gun_ozet("hedef")
        if sonuc == "stop": self.gun_ozet("stop")
        if bildir:
            sure = (kur["cikis_t"] - kur.get("giris_t", kur["cikis_t"])) / SAAT
            self.bildir("kapanis", f"{SONUC.get(sonuc, sonuc)} · <b>{kur['sym']}</b>{' (eklemeli)' if (kur.get('ek') or {}).get('durum') == 'doldu' else ''}\n{fiyat_yaz(giris)} → {fiyat_yaz(px)} · "
                        f"{isaret(kz)} $ · {nf(sure, 1)} saat · açık {len(self.aktif('acik'))}/{self.maks()}")
        self.yerlestir()

    def emir_sil(self, kur, neden, geri=False):
        kur["biz_sildik"] = True; kur["neden"] = neden
        if geri: kur["geri"] = True
        try: o = self.b.iptal(kur["sym"], kur["cid"])
        except (BinanceHata, BaglantiHata) as e:
            log.warning("%s emir silinemedi: %s", kur["sym"], e); kur["sil_bekliyor"] = True; return
        kur.pop("sil_bekliyor", None)
        self.emir_durumu(kur, o)

    def kurulum_iptal(self, kur, neden):
        if kur["durum"] == "emirde":
            self.emir_sil(kur, neden)                              # silinemezse döngüde tekrar denenir; dolduysa işlem açılır
        elif kur["durum"] == "bekliyor":
            self.kurulum_bitir(kur, "iptal", neden)

    def kurulum_bitir(self, kur, durum, neden):
        kur.update(durum=durum, neden=neden, bitis=self.saat())
        kur.pop("cid", None)
        self.gun_ozet("iptal" if durum == "iptal" else "atlanan")
        self.bildir("iptal" if durum == "iptal" else "atla", f"{kur['sym']} ({neden})")
        self.yerlestir()

    def kaldirma_haberi(self, sym, kaynak):
        """Kaldırma haberi gelen coinde bekleyen kurulumlar iptal edilir, yeni kurulum açılmaz."""
        say = 0
        for kur in self.aktif("bekliyor", "emirde"):
            if kur["sym"] == sym: self.kurulum_iptal(kur, "kaldırma haberi"); say += 1
        acik = sum(1 for k in self.aktif("acik") if k["sym"] == sym)
        if say or acik:
            self.bildir("uyari", f"📛 <b>{sym}</b> için kaldırma haberi ({kaynak}). Yeni işlem açılmayacak"
                        + (f"; {say} bekleyen kurulum iptal" if say else "") + (f"; {acik} açık işlem kurala göre devam ediyor" if acik else "") + ".")

    # ---- ana döngü (3 sn)
    def dongu(self):
        with self.kilit:
            aktif = self.aktif("emirde", "acik")
            if aktif:
                acik_emir = self.b.acik_emirler()
                for kur in aktif:
                    try: self.emir_esle(kur, acik_emir)
                    except (BinanceHata, BaglantiHata) as e: log.warning("%s emir sorgusu: %s", kur["sym"], e)
                for kur in self.aktif("emirde", "acik"):
                    try: self.kurulum_yonet(kur)
                    except (BinanceHata, BaglantiHata) as e: log.warning("%s: %s", kur["sym"], e)
                if self.saat() - getattr(self, "_esle_t", 0) >= 60_000:
                    self._esle_t = self.saat()
                    try: self.pozisyon_esle()
                    except (BinanceHata, BaglantiHata) as e: log.warning("pozisyon eşleme: %s", e)
            for cid in list(self.d["artik_stop"]):
                try: self.b.stop_iptal(cid); self.d["artik_stop"].remove(cid)
                except (BinanceHata, BaglantiHata): break
            try: self.yerlestir()
            except (BinanceHata, BaglantiHata) as e: log.warning("yerleştirme: %s", e)
            self.temizle()

    def kurulum_yonet(self, kur):
        if kur["durum"] == "emirde":
            if kur.get("sil_bekliyor"): self.emir_sil(kur, kur.get("neden") or "", geri=kur.get("geri", False))
            elif kur.get("dolan") and self.saat() - kur.get("kismi_t", self.saat()) > 600_000:
                m = self.fiyat(kur["sym"]) or 0
                if m > kur["dip"] * 1.01: self.emir_sil(kur, "kısmi dolum")      # kalan iptal, dolan kısım işlem olur
        elif kur["durum"] == "acik":
            if kur.get("stop_cid") and self.saat() - kur.get("stop_kontrol_t", 0) >= 15_000:
                kur["stop_kontrol_t"] = self.saat(); self.stop_kontrol(kur)
                if kur["durum"] != "acik": return
            if self.saat() >= kur["giris_t"] + SURE: self.piyasa_kapat(kur, "sure")
            else:
                ek = kur.get("ek")
                if ek and ek.get("durum") == "belirsiz": self.ek_sorgula(kur)
                elif not ek and self.a.get("ekleme", True): self.ekleme_kontrol(kur)
                if kur["durum"] != "acik": return
                if kur.get("yenile") and not kur.get("c_cid"): self.emirleri_yenile(kur)
                if kur["durum"] != "acik": return
                if not kur.get("tp_cid") and not kur.get("c_cid"): self.hedef_koy(kur)
                if kur["durum"] == "acik" and not kur.get("stop_cid") and self.saat() - kur.get("stop_hata_t", 0) >= 60_000: self.stop_koy(kur)

    # ---- hacim tükenişinde ekleme
    def ekleme_kontrol(self, kur):
        """15 dk mum kapanışında: kapanış dibin %10 altında, son 8 mumdan birinin hacmi önceki 20 mum ortalamasının 3 katı,
        girişten bu yana en düşük fiyat o pencerede ve son mumun hacmi ortalamanın altında ise işlem tutarı kadar ekler."""
        an = self.saat(); tau = an // M15 * M15
        if an - tau < 2000 or kur.get("ek_tau") == tau or tau <= kur["giris_t"] or tau >= kur["giris_t"] + SURE: return
        kur["ek_tau"] = tau
        sinir = kur["dip"] * (1 - EKLEME_DERINLIK / 100)
        m = self.fiyat(kur["sym"])
        if not m or m > sinir * 1.05: return                                 # fiyat çok yukarıda: mum çekmeye gerek yok
        bas = kur["giris_t"] // M15 * M15
        adet = min(200, int((tau - bas) // M15) + TUKENIS_ORT + TUKENIS_PENCERE + 2)
        k = [x for x in self.b.mumlar(kur["sym"], adet, aralik="15m") if x[0] + M15 <= tau]
        if len(k) < TUKENIS_ORT + TUKENIS_PENCERE or k[-1][0] != tau - M15: return
        if k[-1][4] > sinir: return
        enk = min([kur["dip"]] + [x[3] for x in k if x[0] >= bas])
        v = [x[5] for x in k]; n = len(v)
        def oran(j):
            o = sum(v[j - TUKENIS_ORT:j]) / TUKENIS_ORT
            return v[j] / o if o > 0 else 0.0
        pen = range(n - TUKENIS_PENCERE, n)
        if max(oran(j) for j in pen) < TUKENIS_KAT or min(k[j][3] for j in pen) > enk * 1.001 or oran(n - 1) >= 1: return
        log.info("%s hacim tükenişi: kapanış %s, en düşük %s", kur["sym"], k[-1][4], enk)
        self.ekle(kur, m)

    def ekle(self, kur, m):
        sym = kur["sym"]; f = self.filtre.get(sym)
        if not f: return
        q = self.miktar_hesapla(f, self.tutar(), m)
        if q is None: return
        q = asagi(float(q), f.get("mstep", f["step"]))
        if float(q) <= 0: return
        try:
            h = self.hesap()
            if float(q) * m / max(1, float(self.a["kaldirac"])) > h["kullanilabilir"]: self.teminat_uyar(); return
        except (BinanceHata, BaglantiHata): return
        cid = self.cid(kur, "e", 1)
        kur["ek"] = {"durum": "belirsiz", "cid": cid}
        try:
            o = self.b.emir(sym, "BUY", "MARKET", dstr(q), cid=cid)
        except BaglantiHata:
            return self.ek_sorgula(kur)
        except BinanceHata as e:
            kur["ek"] = {"durum": "hata", "neden": e.mesaj}; log.warning("%s ekleme: %s", sym, e)
            if e.kod in (-2019, -2027, -2028): self.teminat_uyar()
            return
        self.ek_sonuc(kur, o)

    def ek_sorgula(self, kur):
        try: o = self.b.sorgu(kur["sym"], kur["ek"]["cid"])
        except BinanceHata: kur["ek"] = {"durum": "hata", "neden": "emir bulunamadı"}; return
        except BaglantiHata: return
        self.ek_sonuc(kur, o)

    def ek_sonuc(self, kur, o):
        st = o.get("status"); qa = float(o.get("executedQty") or 0)
        if st not in ("FILLED", "CANCELED", "EXPIRED", "REJECTED"): return            # sonra tekrar sorulur
        if qa <= 0: kur["ek"] = {"durum": "dolmadi"}; return
        sym = kur["sym"]; pa = float(o.get("avgPrice") or self.fiyat(sym) or 0)
        ilk = kur.get("giris_fiyat", kur["dip"]); q0 = kur["dolan"]
        kur["ek"] = {"durum": "doldu", "miktar": qa, "fiyat": pa, "t": int(o.get("updateTime") or self.saat()), "ilk_giris": ilk, "ilk_miktar": q0}
        kur["giris_fiyat"] = (q0 * ilk + qa * pa) / (q0 + qa); kur["dolan"] = q0 + qa
        kur["ek_ucret"] = qa * pa * 0.0003                                         # piyasa emri farkı (0,05 − 0,02)
        kur["yenile"] = True; self._hesap = None; self.gun_ozet("ekleme")
        self.bildir("giris", f"➕ <b>EKLEME · {sym}</b>\n{nf(qa * pa)} $ @ {fiyat_yaz(pa)} (ilk girişin %{nf((1 - pa / ilk) * 100, 1)} altı · hacim tükenişi)\n"
                    f"Ortalama {fiyat_yaz(kur['giris_fiyat'])} → hedef {fiyat_yaz(kur['hedef'])} (+%{nf((kur['hedef'] / kur['giris_fiyat'] - 1) * 100, 1)})")
        self.emirleri_yenile(kur)

    def emirleri_yenile(self, kur):
        """Eklemeden sonra hedef ve stop emirlerini yeni miktarla yeniden koyar."""
        sym = kur["sym"]
        if kur.get("tp_cid"):
            try: self.hedef_durumu(kur, self.b.iptal(sym, kur["tp_cid"]))
            except (BinanceHata, BaglantiHata) as e: log.warning("%s hedef emri yenilenemedi: %s", sym, e); return
            if kur["durum"] != "acik": return
        if not self.stop_sil(kur) or kur["durum"] != "acik": return
        kur.pop("yenile", None)
        self.hedef_koy(kur)
        if kur["durum"] == "acik": self.stop_koy(kur)

    def emir_esle(self, kur, acik):
        sym = kur["sym"]
        if kur["durum"] == "emirde":
            o = acik.get(kur.get("cid"))
            if o is None: self.emir_durumu(kur, self.b.sorgu(sym, kur["cid"]))
            elif o.get("status") == "PARTIALLY_FILLED":
                kur["dolan"] = float(o["executedQty"]); kur.setdefault("kismi_t", self.saat())
        elif kur["durum"] == "acik":
            if kur.get("tp_cid") and kur["tp_cid"] not in acik:
                self.hedef_durumu(kur, self.b.sorgu(sym, kur["tp_cid"]))
            if kur["durum"] == "acik" and kur.get("c_cid") and kur["c_cid"] not in acik:
                o = self.b.sorgu(sym, kur["c_cid"])
                if o.get("status") == "FILLED":
                    self.kapandi(kur, kur.pop("c_sonuc", "sure"), float(o.get("avgPrice") or 0), int(o.get("updateTime") or self.saat()), taker=True)
                elif o.get("status") in ("CANCELED", "EXPIRED", "REJECTED"): kur.pop("c_cid", None)

    def pozisyon_esle(self):
        """Binance'te pozisyonu sıfır olan ama programda açık işlemi bulunan coinleri bulur (elle kapatılmış).
        Yanlış alarm olmasın diye iki ardışık kontrolde pozisyon yoksa ve son 3 dakikada giriş olmadıysa takipten çıkarır."""
        acik = {}
        for kur in self.aktif("acik"): acik.setdefault(kur["sym"], []).append(kur)
        bekle = self.d.setdefault("pozsuz", {})
        if not acik: bekle.clear(); return
        poz = self.hesap(taze=True)["pozisyonlar"]
        for sym in list(bekle):
            if sym not in acik or abs(poz.get(sym, 0)) > 0: del bekle[sym]
        for sym, liste in acik.items():
            if abs(poz.get(sym, 0)) > 0: continue
            if any(self.saat() - k.get("giris_t", 0) < 180_000 for k in liste): continue
            if sym not in bekle: bekle[sym] = self.saat(); continue
            if self.saat() - bekle[sym] < 55_000: continue
            del bekle[sym]
            for kur in liste:
                if kur.get("tp_cid"):
                    try: self.hedef_durumu(kur, self.b.iptal(sym, kur["tp_cid"]))
                    except (BinanceHata, BaglantiHata) as e: log.warning("%s hedef emri silinemedi: %s", sym, e)
                if kur["durum"] == "acik": self.kapandi(kur, "elle", self.fiyat(sym) or 0, bildir=False)
            self.bildir("elle", f"✋ <b>{sym}</b>: Binance'te pozisyon yok (elle kapatılmış). {len(liste)} işlem takipten çıkarıldı.")

    def temizle(self):
        an = self.saat()
        for sym in [s for s, g in self.d["vgecmis"].items() if not g or g[-1][0] < an - BICAK_SAAT * SAAT - P1]: del self.d["vgecmis"][sym]
        for kid in [k for k, v in self.d["kurulumlar"].items() if v["durum"] in ("kapandi", "iptal", "atlandi") and an - v.get("bitis", an) > 2 * GUN]:
            v = self.d["kurulumlar"].pop(kid)
            if v["durum"] == "kapandi":
                gec = self.d["gecmis"]
                gec.append({k: v.get(k) for k in ("sym", "t", "giris_t", "cikis_t", "sonuc", "kz")}); del gec[:-1000]

    # ---- açılış ve toplu işlemler
    def baslangic_esle(self):
        """Program yeniden açılınca Binance'teki emirlerle durumu eşitler, kapalıyken geçen mumları bekleyen kurulumlara uygular."""
        with self.kilit:
            acik = self.b.acik_emirler()
            for kur in self.aktif("emirde", "acik"):
                try: self.emir_esle(kur, acik)
                except (BinanceHata, BaglantiHata) as e: log.warning("eşleme %s: %s", kur["sym"], e)
            for kur in self.aktif("acik"):
                if kur.get("stop_cid"):
                    try: self.stop_kontrol(kur)
                    except (BinanceHata, BaglantiHata) as e: log.warning("stop eşleme %s: %s", kur["sym"], e)
            for kur in self.aktif("bekliyor", "emirde"):
                try:
                    an = self.saat()
                    while kur["durum"] in ("bekliyor", "emirde") and kur.get("son_mum", kur["t"]) + 2 * P1 <= an:
                        k = [x for x in self.b.mumlar(kur["sym"], 1000, bas=kur.get("son_mum", kur["t"]) + P1) if x[0] + P1 <= an]
                        if not k: break
                        for m in k:
                            self.mum_kurallari(kur, m)
                            if kur["durum"] not in ("bekliyor", "emirde"): break
                        if len(k) < 1000: break
                except (BinanceHata, BaglantiHata) as e: log.warning("geçmiş mumlar %s: %s", kur["sym"], e)
            bilinen = {kur.get(x) for kur in self.d["kurulumlar"].values() for x in ("cid", "tp_cid", "c_cid")}
            yabanci = [c for c in acik if c not in bilinen and c.startswith("v2" + self.d["etiket"])]
            return len(yabanci)

    def durdur(self):
        """Yeni kurulum açmayı durdurur; girişi olmamış kurulumları iptal eder. Açık işlemler kurala göre devam eder."""
        with self.kilit:
            self.d["yeni_sinyal"] = False
            say = 0
            for kur in self.aktif("bekliyor", "emirde"): self.kurulum_iptal(kur, "durduruldu"); say += 1
            return say

    def hepsini_kapat(self):
        with self.kilit:
            self.d["yeni_sinyal"] = False
            for kur in self.aktif("bekliyor", "emirde"): self.kurulum_iptal(kur, "kapat komutu")
            for kur in self.aktif("acik"): self.piyasa_kapat(kur, "kapat")

# ------------------------------------------------------------------ uygulama (Telegram + döngüler)
class Uygulama:
    TOPLU = ("sinyal", "iptal", "atla")

    def __init__(self):
        self.a = ayarlari_oku()
        self.durum = {"chat_id": str(self.a.get("telegram_chat_id") or ""), "tg_offset": 0, "sessiz": False}
        if os.path.exists(DURUM_DOSYA):
            with open(DURUM_DOSYA, encoding="utf-8") as f: self.durum.update(json.load(f))
        else:
            eski = os.path.join(KLASOR, "durum.json")                       # 1.x'ten Telegram sohbetini taşı
            if os.path.exists(eski):
                try:
                    with open(eski, encoding="utf-8") as f: e = json.load(f)
                    self.durum.update(chat_id=e.get("chat_id", ""), tg_offset=e.get("tg_offset", 0))
                except Exception: pass
        if self.a.get("telegram_chat_id"): self.durum["chat_id"] = str(self.a["telegram_chat_id"])
        self.b = Borsa(self.a["binance_api_key"], self.a["binance_api_secret"], self.a["api_adresi"])
        self.p = Piyasa(self.b, self.a["ws_adresi"])
        self.m = Motor(self.b, self.p, self.a, self.durum, self.bildir)
        self.d_ = Duyurular()
        self.tg = requests.Session()
        self.son_hata = 0; self.toplu = []; self.toplu_kilit = threading.Lock()
        if self.a.pop("_gecis", False): self.ayar_kaydet()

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
        log.info("[%s] %s", tur, metin.replace("\n", " | ").replace("<b>", "").replace("</b>", ""))
        if tur in self.TOPLU:                                   # sinyal/iptal/atlama: dakikada bir toplu mesaj
            with self.toplu_kilit: self.toplu.append((tur, metin))
            return
        self.gonder(metin)

    def toplu_gonder(self):
        with self.toplu_kilit: liste, self.toplu = self.toplu, []
        if not liste or self.durum.get("sessiz"): return
        baslik = {"sinyal": "🟡 <b>Yeni kurulum</b>", "iptal": "✕ <b>İptal</b>", "atla": "⚪ <b>Atlandı</b>"}
        parca = []
        for tur in ("sinyal", "iptal", "atla"):
            x = [m for t, m in liste if t == tur]
            if x: parca.append(f"{baslik[tur]} ({len(x)})\n" + "\n".join(x[:25]) + (f"\n… ve {len(x) - 25} tane daha" if len(x) > 25 else ""))
        self.gonder("\n\n".join(parca))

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
            self.gonder("<b>Komutlar</b>\n/durum – bakiye, açık işlemler, bugünün özeti\n/pozisyonlar – açık işlemler ve bekleyen kurulumlar\n"
                        "/ayarlar – tüm ayarlar\n/ayar &lt;ad&gt; &lt;değer&gt; – ayar değiştir (örn. /ayar tutar 100)\n"
                        "/baslat – yeni sinyallerle işlem açmaya başla\n/durdur – yeni işlem açma, bekleyen alışları sil (açıklar devam eder)\n"
                        "/kapat EVET – tüm emirleri sil, tüm pozisyonları piyasadan kapat\n"
                        "/sessiz – sadece giriş, kapanış ve uyarıları bildir\n/ac – tüm bildirimleri aç\n/guncelle – programı GitHub'dan güncelle")
        elif k == "/durum": self.gonder(self.durum_metni())
        elif k == "/pozisyonlar": self.gonder(self.pozisyon_metni())
        elif k == "/ayarlar": self.gonder(self.ayar_metni())
        elif k == "/ayar": self.gonder(self.ayar_degistir(arg))
        elif k == "/baslat":
            with self.m.kilit: self.durum["yeni_sinyal"] = True
            self.gonder("▶️ Yeni sinyallerde işlem açılacak.\n" + self.kisa_ayar())
        elif k == "/durdur":
            say = self.m.durdur(); self.kaydet()
            self.gonder(f"⏸ Yeni işlem açılmayacak. {say} bekleyen kurulum iptal edildi. Açık işlemler kurala göre devam ediyor.")
        elif k == "/kapat":
            if arg and arg[0].upper() == "EVET":
                self.gonder("⛔ Tüm emirler siliniyor, pozisyonlar kapatılıyor…")
                self.m.hepsini_kapat(); self.kaydet()
                self.gonder("⛔ Bitti. Yeni işlem açma durduruldu. /durum ile kontrol et, /baslat ile yeniden başlat.")
            else: self.gonder("Emin misin? Tüm emirleri silip bütün işlem pozisyonlarını piyasa fiyatından kapatmak için:\n<b>/kapat EVET</b>")
        elif k == "/sessiz": self.durum["sessiz"] = True; self.gonder("🔕 Kurulum ve iptal bildirimleri kapalı. Giriş, kapanış ve uyarılar gelmeye devam eder.")
        elif k == "/ac": self.durum["sessiz"] = False; self.gonder("🔔 Tüm bildirimler açık.")
        elif k == "/guncelle": self.guncelle()

    def kisa_ayar(self):
        a = self.a
        tutar = f"bakiye ÷ {nf(float(a['bakiye_bolen']), 0)}" if a.get("tutar_oto") else f"{nf(float(a['islem_tutari']))} $"
        st = float(a.get("stop_yuzde") or 0)
        return (f"İşlem başı {tutar} pozisyon · {a['kaldirac']}x {'cross' if a['marj_tipi'] == 'CROSSED' else 'izole'} · "
                f"en fazla {a['en_fazla_islem']} işlem · " + (f"stop %{nf(st, 0)}" if st > 0 else "stop kapalı") +
                f" · bıçak filtresi {'açık' if a.get('bicak', True) else 'kapalı'} · fonlama filtresi {'açık' if a.get('fonlama', True) else 'kapalı'} · tükeniş eklemesi {'açık' if a.get('ekleme', True) else 'kapalı'}")

    def ayar_metni(self):
        return (f"<b>Ayarlar</b> (sürüm {SURUM})\n" + self.kisa_ayar() + "\n"
                f"Kural: 1 dk V mumu ≥%{nf(ESIK, 0)} · hacim &lt; {nf(HACIM_SINIRI / 1e6, 0)} M$ · 24 sa yükseliş &lt; %{nf(YUKSELIS_SINIRI, 0)} · "
                f"kaldırma haberi filtresi · bıçak filtresi (son {BICAK_SAAT} saatte %{nf(BICAK_ESIK, 0)}+ yüksek dipli V mumu varsa girme) · "
                f"fonlama filtresi (son fonlama ≤ %{nf(FONLAMA_SINIRI, 2)} ise girme) · "
                f"tükeniş eklemesi (15 dk kapanış dibin %{nf(EKLEME_DERINLIK, 0)} altında + son 2 saatte {nf(TUKENIS_KAT, 0)}x hacim ve sönme → işlem tutarı kadar ekle) · "
                f"dibe %{nf(YAKIN, 1)} yaklaşıp dönerse iptal · çıkış hedef, stop ya da 24 saat\n"
                f"Yeni işlem: {'AÇIK' if self.durum.get('yeni_sinyal') else 'DURDURULDU'}\n\n"
                "<b>Değiştirmek için</b> /ayar &lt;ad&gt; &lt;değer&gt;\n" +
                "\n".join(f"• {k}: {v}" for k, v in AYAR_ACIKLAMA.items()))

    def ayar_degistir(self, arg):
        if len(arg) < 2: return "Kullanım: /ayar &lt;ad&gt; &lt;değer&gt;\n" + "\n".join(f"• {k}: {v}" for k, v in AYAR_ACIKLAMA.items())
        ad, deger = arg[0].lower(), "".join(arg[1:]).replace(",", ".")
        a = self.a
        try:
            with self.m.kilit:
                if ad == "tutar":
                    if deger.lower() == "oto": a["tutar_oto"] = True
                    else:
                        v = float(deger)
                        if not 6 <= v <= 100000: return "Tutar 6 ile 100.000 $ arasında olmalı."
                        a["islem_tutari"] = v; a["tutar_oto"] = False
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
                elif ad == "stop":
                    if deger.lower() in ("kapali", "kapalı", "yok", "0"): a["stop_yuzde"] = 0
                    else:
                        v = float(deger)
                        if not 5 <= v <= 95: return "Stop yüzdesi 5 ile 95 arasında olmalı (ya da 'kapali')."
                        a["stop_yuzde"] = v
                elif ad == "bicak":
                    if deger.lower() in ("acik", "açık", "ac", "aç", "1"): a["bicak"] = True
                    elif deger.lower() in ("kapali", "kapalı", "0"): a["bicak"] = False
                    else: return "bicak: acik ya da kapali"
                elif ad == "ekleme":
                    if deger.lower() in ("acik", "açık", "ac", "aç", "1"): a["ekleme"] = True
                    elif deger.lower() in ("kapali", "kapalı", "0"): a["ekleme"] = False
                    else: return "ekleme: acik ya da kapali"
                elif ad == "fonlama":
                    if deger.lower() in ("acik", "açık", "ac", "aç", "1"): a["fonlama"] = True
                    elif deger.lower() in ("kapali", "kapalı", "0"): a["fonlama"] = False
                    else: return "fonlama: acik ya da kapali"
                elif ad == "maks":
                    v = int(float(deger))
                    if not 1 <= v <= 50: return "En fazla işlem 1 ile 50 arasında olmalı."
                    a["en_fazla_islem"] = v
                else:
                    return "Bilinmeyen ayar. /ayarlar ile listeyi görebilirsin."
                self.ayar_kaydet()
        except (ValueError, IndexError):
            return "Değer anlaşılamadı. Örnek: /ayar tutar 100 · /ayar kaldirac 10 · /ayar maks 10"
        if ad == "stop": not_ = "\nYeni stop seviyesi yeni girişlerde uygulanır; açık işlemlerin stopları değişmez."
        else: not_ = ""
        not_ += "\nKaldıraç ve marj tipi her coinde bir sonraki yeni emirde uygulanır; açık pozisyonu olan coinde Binance değiştirmeye izin vermeyebilir." if ad in ("kaldirac", "marj") else ""
        return "✅ Kaydedildi. Yeni işlemlerde geçerli.\n" + self.kisa_ayar() + not_

    def durum_metni(self):
        try: h = self.m.hesap(taze=True)
        except Exception as e: return f"⚠️ Binance hesabı okunamadı: {e}"
        with self.m.kilit:
            acik = self.m.aktif("acik"); emirde = self.m.aktif("emirde"); bekliyor = self.m.aktif("bekliyor")
            g = datetime.now(TR).strftime("%Y-%m-%d"); o = self.durum["ozet"].get(g, {})
        ws = self.p.bagli_sayi(); son = self.p.son_kapanis
        return (f"<b>Durum</b> · {'▶️ işlem açıyor' if self.durum.get('yeni_sinyal') else '⏸ yeni işlem kapalı'}\n"
                f"Cüzdan {nf(h['cuzdan'])} $ · açık K/Z {isaret(h['pnl'])} $ · kullanılabilir {nf(h['kullanilabilir'])} $\n"
                f"Açık işlem {len(acik)}/{self.m.maks()} · alış emrinde {len(emirde)} · sırada {len(bekliyor)} · pozisyon {nf(h['nominal'], 0)} $\n"
                f"Bugün: {o.get('sinyal', 0)} V mumu · {o.get('kurulum', 0)} kurulum · {o.get('giris', 0)} giriş · {o.get('hedef', 0)} hedef · "
                f"{o.get('kapanan', 0)} kapanış · {o.get('stop', 0)} stop · {o.get('bicak', 0)} bıçak · {o.get('fonlama', 0)} fonlama · {o.get('ekleme', 0)} ekleme · {isaret(o.get('kz', 0))} $\n"
                f"Piyasa bağlantısı {ws}/{len(self.p.istemciler)} · {len(self.p.hazir)} coin · son mum "
                f"{datetime.fromtimestamp(son, TR).strftime('%H:%M:%S') if son else '—'}\n" + self.kisa_ayar())

    def pozisyon_metni(self):
        with self.m.kilit:
            acik = sorted(self.m.aktif("acik"), key=lambda x: x["giris_t"])
            bek = sorted(self.m.aktif("emirde", "bekliyor"), key=lambda x: x["t"])
            if not acik and not bek: return "Açık işlem ya da bekleyen kurulum yok."
            satir = []
            if acik: satir.append(f"<b>Açık işlemler ({len(acik)}/{self.m.maks()})</b>")
            for k in acik:
                m = self.m.fiyat(k["sym"]); kz = (m / k["giris_fiyat"] - 1) * 100 if m else 0
                satir.append(f"<b>{k['sym']}</b>{' ➕' if (k.get('ek') or {}).get('durum') == 'doldu' else ''} {fiyat_yaz(k['giris_fiyat'])} → {fiyat_yaz(k['hedef'])} · şimdi {isaret(kz, 1)}% · "
                             f"süre sonu {tarih_saat(k['giris_t'] + SURE)}")
            if bek: satir.append(f"\n<b>Bekleyen kurulumlar ({len(bek)})</b>")
            for k in bek[:30]:
                m = self.m.fiyat(k["sym"]); uz = (m / k["dip"] - 1) * 100 if m else 0
                satir.append(f"{k['sym']} {tarih_saat(k['t'])} · dip {fiyat_yaz(k['dip'])} (%{nf(uz, 1)} uzakta) · "
                             f"{'emirde' if k['durum'] == 'emirde' else 'sırada'}")
            if len(bek) > 30: satir.append(f"… ve {len(bek) - 30} tane daha")
            return "\n".join(satir)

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
    def mum_isle(self):
        """Kapanan mumları sırayla işler."""
        while True:
            sym, t = self.p.kuyruk.get()
            try: self.m.mum_kapandi(sym, t)
            except (BinanceHata, BaglantiHata) as e: log.warning("%s mum işleme: %s", sym, e)
            except Exception as e: log.exception("mum işleme hatası"); self.hata_uyar(e)

    def yan_isler(self):
        """24 saatlik fiyatlar, coin listesi, kaldırma duyuruları, bağlantı sağlığı, toplu bildirim, günlük rapor."""
        son_sem = time.time(); son_duyuru = 0; son_toplu = time.time()
        while True:
            try:
                self.m.acilis_yenile()
                if time.time() - getattr(self, "_fon_t", 0) > 300:
                    self._fon_t = time.time()
                    try: self.m.anlik_fon = self.b.anlik_fonlamalar()
                    except Exception as e: log.warning("anlık fonlama alınamadı: %s", e)
                if time.time() - son_sem > 3600:
                    son_sem = time.time()
                    with self.m.kilit: f = self.m.semboller_yenile()
                    self.p.yenile([s for s in f if s not in self.a.get("haric", [])])
                if time.time() - son_duyuru > 120:
                    son_duyuru = time.time(); self.duyuru_tara()
                if time.time() - son_toplu > 60:
                    son_toplu = time.time(); self.toplu_gonder(); self.saglik(); self.gunluk_rapor(); self.kaydet()
            except Exception as e:
                log.warning("yan işler: %s", e)
            time.sleep(5)

    def duyuru_tara(self, sayfa=1):
        makaleler = []
        for s in range(1, sayfa + 1):
            try: makaleler += self.d_.liste(s, 20)
            except Exception as e: log.warning("duyurular alınamadı: %s", e); return
        gorulen = set(self.durum["delist_kod"])
        for a in makaleler:
            kod = a.get("code")
            if not kod or kod in gorulen: continue
            semb = duyuru_sembolleri(a.get("title", ""), lambda: self.d_.detay(kod), self.m.filtre)
            with self.m.kilit:
                self.durum["delist_kod"].append(kod); gorulen.add(kod)
                for s in semb:
                    if s not in self.durum["delist"]:
                        self.durum["delist"][s] = int(a.get("releaseDate") or self.m.saat())
                        self.m.kaldirma_haberi(s, "Binance duyurusu")
        del self.durum["delist_kod"][:-500]

    def saglik(self):
        if not self.p.istemciler: return
        if self.p.son_kapanis and time.time() - self.p.son_kapanis > 180:
            if time.time() - getattr(self, "_saglik_t", 0) > 1800:
                self._saglik_t = time.time()
                self.gonder("⚠️ 3 dakikadır piyasa verisi (kapanan mum) gelmiyor. Bağlantılar yeniden kuruluyor.")
            for w in self.p.istemciler: w.kapat()

    def gunluk_rapor(self):
        an = datetime.now(TR)
        if an.hour != 3 or self.durum.get("rapor_gun") == an.strftime("%Y-%m-%d"): return
        self.durum["rapor_gun"] = an.strftime("%Y-%m-%d")
        dun = (an - timedelta(days=1)).strftime("%Y-%m-%d"); o = self.durum["ozet"].get(dun, {})
        self.gonder(f"<b>Günlük özet · {dun}</b>\n{o.get('sinyal', 0)} V mumu · {o.get('kurulum', 0)} kurulum · {o.get('giris', 0)} giriş · "
                    f"{o.get('hedef', 0)} hedef · {o.get('kapanan', 0)} kapanış\nGerçekleşen K/Z {isaret(o.get('kz', 0))} $ (tahmini, komisyon dahil)\n\n"
                    + self.durum_metni())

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
                with self.m.kilit: f = self.m.semboller_yenile()
                yabanci = self.m.baslangic_esle(); self.kaydet()
                h = self.m.hesap(taze=True); break
            except (BinanceHata, BaglantiHata) as e:
                log.warning("açılış: %s", e)
                self.gonder(f"⚠️ Binance'e bağlanılamadı: {e}\nAPI anahtarı, IP kısıtlaması ve vadeli işlem iznini kontrol et. 2 dakika sonra tekrar denenecek.")
                time.sleep(120)
        self.duyuru_tara(sayfa=3)
        self.p.baslat([s for s in f if s not in self.a.get("haric", [])])
        threading.Thread(target=self.telegram_dinle, daemon=True).start()
        threading.Thread(target=self.mum_isle, daemon=True).start()
        threading.Thread(target=self.yan_isler, daemon=True).start()
        self.gonder(f"🤖 <b>İşlem programı açıldı</b> (sürüm {SURUM} · 1 dk V mumu)\nCüzdan {nf(h['cuzdan'])} $ · {len(self.m.filtre)} coin izleniyor\n"
                    f"{'▶️ Yeni sinyallerde işlem açılıyor.' if self.durum.get('yeni_sinyal') else '⏸ Yeni işlem kapalı. Başlatmak için /baslat yaz.'}\n"
                    + self.kisa_ayar() + (f"\n⚠️ Takipte olmayan {yabanci} açık emir var." if yabanci else ""))
        sayac = 0
        while True:
            try:
                self.m.dongu(); sayac += 1
                if sayac % 10 == 0: self.kaydet()
                if sayac % 1200 == 0: self.b.zaman_esitle()
            except Exception as e:
                log.exception("döngü hatası: %s", e); self.hata_uyar(e); time.sleep(10)
            time.sleep(3)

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
    a.update(telegram_token=tok, binance_api_key=key, binance_api_secret=sec, surum=2)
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
