# -*- coding: utf-8 -*-
"""
OrderFlow Board — 共有ロジック（Vercel Python サーバーレス関数用）

server.py（ローカル版）からの移植。違いは:
  - HTTP サーバーを持たず、api/board.py / api/stock.py / api/health.py の
    ハンドラから build_board() / build_stock() を呼ぶだけ。
  - universe.json は複数候補パスから探す（Vercel のファイル配置差異に耐える）。
    api/universe.json（関数と同梱）を最優先。
  - ボード生成は「全銘柄の intraday + daily を先に並列で温めてから計算」
    する2フェーズ構成にし、コールド時でも関数の制限時間内に収める。
  - キャッシュはモジュールレベルのグローバル（同一インスタンスの
    ウォーム呼び出しでのみ効く。インスタンスを跨いだ永続性はない）。

データ: Yahoo Finance chart API（非公式・キー不要、query1→query2 フォール
バック）。無料データのため約15分遅延。Yahoo に一切届かない場合のみ
mode="demo" を明示して内蔵デモデータにフォールバックする。
依存は Python 標準ライブラリのみ。
"""

import json
import os
import threading
import time
import urllib.request
import urllib.parse
from concurrent.futures import ThreadPoolExecutor

UA = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36"
YAHOO_HOSTS = ["query1.finance.yahoo.com", "query2.finance.yahoo.com"]

BOARD_CACHE_SEC = 60        # ボード全体のキャッシュ
DAILY_CACHE_SEC = 1800      # 日足（ATR・出来高平均用）のキャッシュ
INTRADAY_CACHE_SEC = 60     # 個別銘柄5分足のキャッシュ
FETCH_TIMEOUT = 10          # Yahoo 1リクエストのタイムアウト秒

# ---------------------------------------------------------------- ユニバース
def _load_universe():
    here = os.path.dirname(os.path.abspath(__file__))
    candidates = [
        os.path.join(here, "universe.json"),          # api/universe.json（同梱）
        os.path.join(here, "..", "universe.json"),    # プロジェクトルート
        os.path.join(os.getcwd(), "universe.json"),
        os.path.join(os.getcwd(), "api", "universe.json"),
        "/var/task/universe.json",
        "/var/task/api/universe.json",
    ]
    for path in candidates:
        try:
            with open(path, encoding="utf-8") as f:
                return json.load(f)["stocks"]
        except Exception:
            continue
    raise RuntimeError("universe.json not found in any candidate path")


UNIVERSE = _load_universe()
BY_TICKER = {s["ticker"]: s for s in UNIVERSE}

# ------------------------------------------------- デモ・フォールバック用データ
# Yahoo に一切届かない場合だけ使う。数値を実データと偽らないための明示用。
DEMO_JP = [
    {"t": "7203", "n": "トヨタ自動車", "s": "自動車・輸送機", "ch": 2.41, "atr": 1.10, "vol": 1.8, "px": 2841},
    {"t": "6758", "n": "ソニーグループ", "s": "電機・精密", "ch": 1.86, "atr": 1.30, "vol": 1.5, "px": 3420},
    {"t": "8035", "n": "東京エレクトロン", "s": "半導体・電子部品", "ch": 3.12, "atr": 1.90, "vol": 2.3, "px": 25110},
    {"t": "6861", "n": "キーエンス", "s": "電機・精密", "ch": -0.72, "atr": 1.20, "vol": 0.9, "px": 62400},
    {"t": "9984", "n": "ソフトバンクグループ", "s": "情報・通信", "ch": 2.95, "atr": 2.40, "vol": 2.1, "px": 9875},
    {"t": "6098", "n": "リクルートホールディングス", "s": "小売・サービス", "ch": 1.24, "atr": 1.40, "vol": 1.2, "px": 8120},
    {"t": "4063", "n": "信越化学工業", "s": "機械・素材", "ch": -1.35, "atr": 1.10, "vol": 1.1, "px": 5120},
    {"t": "9432", "n": "日本電信電話", "s": "情報・通信", "ch": 0.42, "atr": 0.60, "vol": 0.8, "px": 178},
    {"t": "8306", "n": "三菱UFJフィナンシャル・グループ", "s": "金融", "ch": 1.58, "atr": 0.90, "vol": 1.6, "px": 1685},
    {"t": "4502", "n": "武田薬品工業", "s": "医薬品", "ch": -2.08, "atr": 1.00, "vol": 1.4, "px": 4210},
    {"t": "6367", "n": "ダイキン工業", "s": "機械・素材", "ch": -0.95, "atr": 1.30, "vol": 0.7, "px": 19850},
    {"t": "7974", "n": "任天堂", "s": "小売・サービス", "ch": 2.20, "atr": 1.70, "vol": 1.9, "px": 11230},
    {"t": "6902", "n": "デンソー", "s": "自動車・輸送機", "ch": 0.88, "atr": 1.00, "vol": 1.0, "px": 2145},
    {"t": "4519", "n": "中外製薬", "s": "医薬品", "ch": -1.62, "atr": 1.50, "vol": 1.3, "px": 6980},
    {"t": "6501", "n": "日立製作所", "s": "電機・精密", "ch": 1.05, "atr": 1.20, "vol": 1.1, "px": 4215},
    {"t": "8058", "n": "三菱商事", "s": "商社", "ch": 1.92, "atr": 1.10, "vol": 1.4, "px": 2980},
]

# ---------------------------------------------------------------- キャッシュ
_lock = threading.Lock()
_cache = {}  # key -> (expires_at, value)


def cache_get(key):
    with _lock:
        item = _cache.get(key)
        if item and item[0] > time.time():
            return item[1]
    return None


def cache_set(key, value, ttl):
    with _lock:
        _cache[key] = (time.time() + ttl, value)


# ---------------------------------------------------------------- Yahoo 取得
def yahoo_chart(symbol, range_, interval):
    """Yahoo Finance chart API を叩く。query1 → query2 の順に試す。失敗時 None。"""
    path = "/v8/finance/chart/{}?range={}&interval={}&includePrePost=false".format(
        urllib.parse.quote(symbol), range_, interval)
    for host in YAHOO_HOSTS:
        try:
            req = urllib.request.Request("https://" + host + path,
                                         headers={"User-Agent": UA})
            with urllib.request.urlopen(req, timeout=FETCH_TIMEOUT) as resp:
                data = json.loads(resp.read().decode("utf-8"))
            result = data.get("chart", {}).get("result")
            if result:
                return result[0]
        except Exception:
            continue
    return None


def parse_candles(result):
    """chart result から (meta, [{t,o,h,l,c,v}]) を作る。null は除外。"""
    if not result:
        return None, []
    meta = result.get("meta", {})
    ts = result.get("timestamp", []) or []
    quote = (result.get("indicators", {}).get("quote") or [{}])[0]
    candles = []
    for i, t in enumerate(ts):
        try:
            o, h, l, c = (quote["open"][i], quote["high"][i],
                          quote["low"][i], quote["close"][i])
            v = quote["volume"][i] if quote.get("volume") else 0
        except Exception:
            continue
        if None in (o, h, l, c):
            continue
        candles.append({"t": int(t), "o": float(o), "h": float(h),
                        "l": float(l), "c": float(c), "v": float(v or 0)})
    return meta, candles


def get_daily(ticker):
    """日足（3ヶ月）をキャッシュ付きで取得。(meta, candles) を返す。"""
    key = "daily:" + ticker
    hit = cache_get(key)
    if hit is not None:
        return hit
    out = parse_candles(yahoo_chart(ticker + ".T", "3mo", "1d"))
    if out[1]:
        cache_set(key, out, DAILY_CACHE_SEC)
    return out


def get_intraday(ticker):
    """当日5分足をキャッシュ付きで取得。(meta, candles) を返す。"""
    key = "intra:" + ticker
    hit = cache_get(key)
    if hit is not None:
        return hit
    out = parse_candles(yahoo_chart(ticker + ".T", "1d", "5m"))
    if out[1]:
        cache_set(key, out, INTRADAY_CACHE_SEC)
    return out


# ---------------------------------------------------------------- 指標計算
def atr_percent(daily_candles, last_close):
    """確定した日足から ATR(14)（Wilder 平滑）を求め、終値に対する % で返す。

    daily_candles の末尾には当日の未確定足が混ざることがあるため、
    呼び出し側で「当日分を除いた確定足」だけを渡すこと。
    """
    if len(daily_candles) < 15 or not last_close:
        return None
    trs = []
    for i in range(1, len(daily_candles)):
        cur, prev = daily_candles[i], daily_candles[i - 1]
        tr = max(cur["h"] - cur["l"],
                 abs(cur["h"] - prev["c"]),
                 abs(cur["l"] - prev["c"]))
        trs.append(tr)
    if len(trs) < 14:
        return None
    atr = sum(trs[:14]) / 14.0
    for tr in trs[14:]:
        atr = (atr * 13 + tr) / 14.0
    return atr / last_close * 100.0


def avg_volume(daily_candles, days=20):
    vols = [c["v"] for c in daily_candles if c["v"] > 0][-days:]
    if not vols:
        return None
    return sum(vols) / len(vols)


# ---------------------------------------------------------------- ゾーン判定
def compute_zone(candles):
    """確定した5分足からオーダーブロック・ゾーンを計算する。

    ルール:
      - 構造ブレイク: 終値が直前10本の高値（強気）／安値（弱気）を抜け、
        かつブレイク足の実体が直前14本の平均レンジの 0.5 倍超。
      - ゾーン Z: ブレイク直前6本以内にある「最後の反対方向の足」の高値〜安値。
      - S1: 強気ならゾーン下限、弱気ならゾーン上限（終値で抜けたら否定）。
      - R1/R2: 現在値の先にある直近のスイング高値／安値（なければゾーン幅で投影）。
    当日セッションで最も新しいブレイクを採用。無ければ None。
    """
    n = len(candles)
    if n < 12:
        return None

    def avg_range(idx, k=14):
        seg = candles[max(0, idx - k):idx]
        if not seg:
            return 0.0
        return sum(c["h"] - c["l"] for c in seg) / len(seg)

    event = None  # (direction, zone_index, break_index)
    for i in range(3, n):
        prior = candles[max(0, i - 10):i]
        if len(prior) < 3:
            continue
        sh = max(c["h"] for c in prior)
        sl = min(c["l"] for c in prior)
        ar = avg_range(i)
        body = candles[i]["c"] - candles[i]["o"]
        if candles[i]["c"] > sh and body > 0.5 * ar:
            for j in range(i - 1, max(-1, i - 7), -1):
                if candles[j]["c"] < candles[j]["o"]:
                    event = ("bull", j, i)
                    break
        elif candles[i]["c"] < sl and body < -0.5 * ar:
            for j in range(i - 1, max(-1, i - 7), -1):
                if candles[j]["c"] > candles[j]["o"]:
                    event = ("bear", j, i)
                    break
    if event is None:
        return None

    direction, j, i = event
    z = candles[j]
    zt, zb = z["h"], z["l"]
    last = candles[-1]["c"]
    height = max(zt - zb, 1e-9)

    swings_h, swings_l = [], []
    for k in range(2, n - 2):
        seg = candles[k - 2:k + 3]
        if candles[k]["h"] == max(c["h"] for c in seg):
            swings_h.append(candles[k]["h"])
        if candles[k]["l"] == min(c["l"] for c in seg):
            swings_l.append(candles[k]["l"])

    if direction == "bull":
        s1 = zb
        above = sorted({v for v in swings_h if v > last})
        r1 = above[0] if len(above) > 0 else last + height
        r2 = above[1] if len(above) > 1 else (above[0] + height if above else last + 2 * height)
    else:
        s1 = zt
        below = sorted({v for v in swings_l if v < last}, reverse=True)
        r1 = below[0] if len(below) > 0 else last - height
        r2 = below[1] if len(below) > 1 else (below[0] - height if below else last - 2 * height)

    return {
        "direction": direction,
        "zoneTop": round(zt, 2),
        "zoneBottom": round(zb, 2),
        "s1": round(s1, 2),
        "r1": round(r1, 2),
        "r2": round(r2, 2),
        "zoneIndex": j,
        "breakIndex": i,
    }


def finished_only(candles, meta):
    """未確定の最新5分足を落とす。

    Yahoo の regularMarketTime（最終取引時刻）より後に終わる足は形成中とみなす。
    """
    rmt = meta.get("regularMarketTime")
    if not rmt:
        return candles
    return [c for c in candles if c["t"] + 300 <= rmt + 30]


def spark_series(candles, meta, max_points=48):
    """ボード表示用のミニ系列: 確定5分足の終値を最大48点に間引いたリスト。

    フロントのストリームライン／スパークライン描画専用。値は生の終値（円）。
    """
    closes = [c["c"] for c in finished_only(candles, meta)]
    if len(closes) <= max_points:
        return [round(v, 2) for v in closes]
    step = (len(closes) - 1) / (max_points - 1)
    return [round(closes[round(i * step)], 2) for i in range(max_points)]


# ---------------------------------------------------------------- ボード集計
def _board_row(stock):
    """1銘柄分のボード行を計算する。キャッシュ済みデータ前提（高速）。"""
    ticker = stock["ticker"]
    meta_i, intra = get_intraday(ticker)
    meta_d, daily = get_daily(ticker)
    if not meta_i or not intra:
        return None
    price = meta_i.get("regularMarketPrice")
    prev_close = meta_i.get("chartPreviousClose") or meta_i.get("previousClose")
    if not price or not prev_close:
        return None
    chg = (price / prev_close - 1.0) * 100.0

    # ATR は「当日を除く確定した日足」で計算する。
    session_day = None
    if intra:
        session_day = time.strftime("%Y-%m-%d", time.gmtime(intra[0]["t"] + 9 * 3600))
    completed = []
    for c in daily:
        day = time.strftime("%Y-%m-%d", time.gmtime(c["t"] + 9 * 3600))
        if session_day and day >= session_day:
            continue
        completed.append(c)
    atrp = atr_percent(completed, completed[-1]["c"] if completed else prev_close)
    if atrp is None or atrp <= 0:
        return None
    avgv = avg_volume(completed, 20)
    today_vol = meta_i.get("regularMarketVolume")
    vol_ratio = (today_vol / avgv) if (today_vol and avgv) else None
    return {
        "t": ticker,
        "n": stock["name"],
        "s": stock["sector"],
        "ch": round(chg, 2),
        "atr": round(atrp, 2),
        "vol": round(vol_ratio, 2) if vol_ratio else None,
        "px": price,
        "spark": spark_series(intra, meta_i),
        "dataTime": meta_i.get("regularMarketTime"),
    }


def build_board():
    hit = cache_get("board")
    if hit is not None:
        return hit

    # フェーズ1: 全銘柄の intraday / daily を並列取得してキャッシュを温める。
    # （コールド時でも 47銘柄×2リクエストを逐次で回さないための構成）
    jobs = []
    for stock in UNIVERSE:
        jobs.append(("intra", stock["ticker"]))
        jobs.append(("daily", stock["ticker"]))

    def warm(job):
        kind, ticker = job
        try:
            if kind == "intra":
                get_intraday(ticker)
            else:
                get_daily(ticker)
        except Exception:
            pass

    with ThreadPoolExecutor(max_workers=24) as ex:
        list(ex.map(warm, jobs))

    # フェーズ2: キャッシュ済みデータから行を計算（ほぼ即時）
    rows, errors = [], 0
    for stock in UNIVERSE:
        out = _board_row(stock)
        if out is None:
            errors += 1
        else:
            rows.append(out)

    if len(rows) < 5:
        board = {
            "mode": "demo",
            "source": "Yahoo Finance に接続できなかったためデモデータを表示しています",
            "updatedAt": int(time.time()),
            "dataTime": None,
            "stocks": DEMO_JP,
            "errors": errors,
        }
    else:
        board = {
            "mode": "live",
            "source": "Yahoo Finance（非公式API・無料データのため約15分遅延）",
            "updatedAt": int(time.time()),
            "dataTime": max((r["dataTime"] or 0 for r in rows), default=None),
            "stocks": rows,
            "errors": errors,
        }
    cache_set("board", board, BOARD_CACHE_SEC)
    return board


def build_stock(ticker):
    stock = BY_TICKER.get(ticker)
    if stock is None:
        return None
    meta, intra = get_intraday(ticker)
    if not meta or not intra:
        # デモフォールバック: 決定的な疑似5分足を作り、同じゾーン計算を通す
        demo = next((d for d in DEMO_JP if d["t"] == ticker), None)
        base_px = demo["px"] if demo else 1000.0
        chg = demo["ch"] if demo else 1.0
        candles = demo_candles(base_px, chg, ticker)
        return {
            "mode": "demo",
            "ticker": ticker,
            "name": stock["name"],
            "sector": stock["sector"],
            "candles": candles,
            "zone": compute_zone(candles),
            "note": "Yahoo Finance に接続できなかったため、デモ用の疑似5分足で計算しています",
        }
    candles = finished_only(intra, meta)
    price = meta.get("regularMarketPrice")
    prev_close = meta.get("chartPreviousClose") or meta.get("previousClose")
    chg = (price / prev_close - 1.0) * 100.0 if (price and prev_close) else None
    return {
        "mode": "live",
        "ticker": ticker,
        "name": stock["name"],
        "sector": stock["sector"],
        "price": price,
        "chg": round(chg, 2) if chg is not None else None,
        "dataTime": meta.get("regularMarketTime"),
        "candles": candles,
        "zone": compute_zone(candles),
        "note": "確定した5分足のみで判定（形成中の最新足は除外）。データは約15分遅延。",
    }


def demo_candles(px, chg, seed_key):
    """デモ用の決定的な疑似5分足（フォールバック専用）。"""
    candles = []
    p = px * (1 - chg / 100.0 * 0.55)
    seed = (len(seed_key) * 13 + int(px) % 97) or 7
    t0 = int(time.time()) - 24 * 300

    def rnd():
        nonlocal seed
        seed = (seed * 9301 + 49297) % 233280
        return seed / 233280.0

    for i in range(24):
        drift = (chg / 100.0) * px / 24 * 1.4 + (rnd() - 0.5) * px * 0.006
        o, cl = p, p + drift
        h = max(o, cl) + rnd() * px * 0.002
        l = min(o, cl) - rnd() * px * 0.002
        candles.append({"t": t0 + i * 300, "o": round(o, 2), "h": round(h, 2),
                        "l": round(l, 2), "c": round(cl, 2), "v": 0})
        p = cl
    return candles
