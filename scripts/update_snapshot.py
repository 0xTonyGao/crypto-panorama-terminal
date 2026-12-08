#!/usr/bin/env python3
"""
Automated public snapshot updater for Crypto Market Panorama Terminal.
Pulls verified live market data from Hyperliquid L1, DeFiLlama, CoinGecko, and
Yahoo Finance (via pqc_equities.py) using only Python 3 standard library.
Designed for 30-minute GitHub Actions schedules with incremental cold curves and
resilient fallback onto the previous verified snapshot on rate limits.
"""

import argparse
import datetime
import gzip
import json
import math
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from pqc_equities import TZ_HKT, fetch_pqc_equities_live, hkt_now_str

KEY_ASSETS = [
    {"id": "coingecko:bitcoin",     "sym": "BTC",  "hlCoin": "BTC",  "name": "Bitcoin"},
    {"id": "coingecko:ethereum",    "sym": "ETH",  "hlCoin": "ETH",  "name": "Ethereum"},
    {"id": "coingecko:solana",      "sym": "SOL",  "hlCoin": "SOL",  "name": "Solana"},
    {"id": "coingecko:binancecoin", "sym": "BNB",  "hlCoin": "BNB",  "name": "BNB"},
    {"id": "coingecko:zcash",       "sym": "ZEC",  "hlCoin": "ZEC",  "name": "Zcash"},
    {"id": "coingecko:hyperliquid", "sym": "HYPE", "hlCoin": "HYPE", "name": "Hyperliquid"},
]
CURVE_ASSETS = [a for a in KEY_ASSETS if a["sym"] != "HYPE"]

PQC_TOKEN_META = {
    "quantum-resistant-ledger": {"tier": "native",  "tierLabel": "原生 PQC L1",     "mech": "XMSS 哈希签名 (NIST SP 800-208)，2018 创世抗量子"},
    "abelian":                  {"tier": "native",  "tierLabel": "原生 PQC L1",     "mech": "格密码 (Lattice) + 零知识隐私 PoW L1"},
    "quantus":                  {"tier": "native",  "tierLabel": "原生 PQC L1",     "mech": "ML-DSA 格密码签名与抗量子冷钱包"},
    "cellframe":                {"tier": "native",  "tierLabel": "原生 PQC L1",     "mech": "多算法可插拔 PQC (Dilithium / Falcon / SPHINCS+)"},
    "mochimo":                  {"tier": "native",  "tierLabel": "原生 PQC L1",     "mech": "WOTS+ 一次性哈希签名 PoW 公链"},
    "tidecoin":                 {"tier": "native",  "tierLabel": "原生 PQC L1",     "mech": "Falcon-512 后量子 UTXO 签名"},
    "ozone-chain":              {"tier": "native",  "tierLabel": "原生 PQC L1",     "mech": "量子随机数 (QRNG) + 抗量子 EVM 公链"},
    "quantumcoin":              {"tier": "native",  "tierLabel": "原生 PQC L1",     "mech": "哈希/混合后量子签名链"},
    "qustream":                 {"tier": "native",  "tierLabel": "原生 PQC L1",     "mech": "抗量子加密通信与节点网络"},
    "parano1d":                 {"tier": "native",  "tierLabel": "原生 PQC L1",     "mech": "抗量子隐私交易协议"},
    "minima":                   {"tier": "native",  "tierLabel": "原生 PQC L1",     "mech": "移动端全节点 + WOTS 抗量子签名"},
    "verona":                   {"tier": "native",  "tierLabel": "原生 PQC L1",     "mech": "后量子密码学实验公链"},
    "algorand":                 {"tier": "hybrid",  "tierLabel": "混合/已上线 PQC", "mech": "Falcon 格密码 State Proofs 锚定历史防量子重写"},
    "starknet":                 {"tier": "hybrid",  "tierLabel": "混合/已上线 PQC", "mech": "STARK 纯哈希证明抗量子 + 账户抽象支持 PQC 签名"},
    "nervos-network":           {"tier": "hybrid",  "tierLabel": "混合/已上线 PQC", "mech": "RISC-V 虚拟机抽象密码学，原生支持切换 SPHINCS+"},
    "qanplatform":              {"tier": "hybrid",  "tierLabel": "混合/已上线 PQC", "mech": "NIST ML-DSA (Dilithium) 兼容 EVM 公链"},
    "naoris":                   {"tier": "hybrid",  "tierLabel": "混合/已上线 PQC", "mech": "去中心化后量子网络安全网格 (dPoSec)"},
    "mind-network":             {"tier": "hybrid",  "tierLabel": "混合/已上线 PQC", "mech": "全同态加密 (FHE) + 格密码抗量子 AI/Restaking 隐私层"},
    "qubic-network":            {"tier": "hybrid",  "tierLabel": "混合/已上线 PQC", "mech": "AI 算力 + 混合抗量子验证路线"},
    "iota":                     {"tier": "hybrid",  "tierLabel": "混合/已上线 PQC", "mech": "Winternitz 一次性哈希签名与抗量子账本经验"},
    "zcash":                    {"tier": "roadmap", "tierLabel": "隐私/迁移路线",   "mech": "现状 secp256k1/Jubjub；路线图含 ZIP-2005 (Ironwood) 与 Bonsai PQC"},
    "near":                     {"tier": "roadmap", "tierLabel": "隐私/迁移路线",   "mech": "链抽象 / MPC 账户架构，抗量子签名迁移路线"},
    "bittensor":                {"tier": "roadmap", "tierLabel": "隐私/迁移路线",   "mech": "去中心化 AI 子网；CoinGecko Quantum-Resistant 权重标的"},
    "injective-protocol":       {"tier": "roadmap", "tierLabel": "隐私/迁移路线",   "mech": "Cosmos 金融公链；CoinGecko Quantum-Resistant 收录标的"},
}

USER_AGENT = "Mozilla/5.0 (compatible; CryptoPanoramaUpdater/6.3)"


def _decode_body(raw: bytes, encoding: str) -> bytes:
    if (encoding and "gzip" in encoding.lower()) or raw[:2] == b"\x1f\x8b":
        try:
            return gzip.decompress(raw)
        except Exception:
            return raw
    return raw


def http_get_json(url: str, timeout: int = 20):
    req = urllib.request.Request(
        url,
        headers={
            "User-Agent": USER_AGENT,
            "Accept": "application/json",
            "Accept-Encoding": "gzip, deflate",
        },
        method="GET",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = _decode_body(resp.read(), resp.headers.get("Content-Encoding", ""))
            return json.loads(raw.decode("utf-8"))
    except urllib.error.HTTPError as e:
        return {"__error": f"HTTP {e.code}", "status": e.code}
    except Exception as e:
        return {"__error": str(e)}


def http_post_json(url: str, body_obj: dict, timeout: int = 15):
    data = json.dumps(body_obj).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=data,
        headers={
            "User-Agent": USER_AGENT,
            "Content-Type": "application/json",
            "Accept": "application/json",
            "Accept-Encoding": "gzip, deflate",
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = _decode_body(resp.read(), resp.headers.get("Content-Encoding", ""))
            return json.loads(raw.decode("utf-8"))
    except urllib.error.HTTPError as e:
        return {"__error": f"HTTP {e.code}", "status": e.code}
    except Exception as e:
        return {"__error": str(e)}


def post_hl(body_obj: dict, timeout: int = 15):
    return http_post_json("https://api.hyperliquid.xyz/info", body_obj, timeout=timeout)


def merge_candle_series(existing: list, incoming: list, step_sec: int, min_valid_sec: int = 1704067200) -> list:
    buckets = {}
    step = step_sec or 86400
    for seq in (existing or [], incoming or []):
        for pt in seq:
            if not isinstance(pt, dict) or pt.get("isLiveTail"):
                continue
            t = int(pt.get("t") or 0)
            p = float(pt.get("p") or 0)
            if t >= min_valid_sec and p > 0:
                buckets[t // step] = {"t": t, "p": p}
    return sorted(buckets.values(), key=lambda x: x["t"])


def fetch_hl_candles(hl_coin: str, interval: str, start_sec: int, end_sec: int) -> list:
    data = post_hl(
        {
            "type": "candleSnapshot",
            "req": {
                "coin": hl_coin,
                "interval": interval,
                "startTime": int(start_sec * 1000),
                "endTime": int(end_sec * 1000),
            },
        },
        timeout=15,
    )
    if not isinstance(data, list) or not data:
        return []
    out = []
    for c in data:
        try:
            t = int(c.get("t", 0)) // 1000
            p = float(c.get("c", 0))
            if t > 0 and p > 0:
                out.append({"t": t, "p": p})
        except Exception:
            continue
    return out


def fetch_llama_candles_chunked(llama_id: str, period: str, start_sec: int, end_sec: int) -> list:
    step_sec = 14400 if period == "4h" else 86400
    total_steps = max(2, math.ceil((end_sec - start_sec) / step_sec) + 1)
    max_chunk = 180
    chunks = []
    cur_start = start_sec
    remaining = total_steps
    while remaining > 0 and cur_start <= end_sec:
        span = min(max_chunk, remaining + 1)
        chunks.append((cur_start, span))
        cur_start += span * step_sec
        remaining -= span

    def _fetch_ch(ch):
        st, sp = ch
        url = f"https://coins.llama.fi/chart/{urllib.parse.quote(llama_id)}?start={st}&span={sp}&period={period}"
        return http_get_json(url, timeout=18)

    with ThreadPoolExecutor(max_workers=4) as ex:
        results = list(ex.map(_fetch_ch, chunks))

    out = []
    for r in results:
        if not isinstance(r, dict):
            continue
        prices = ((r.get("coins") or {}).get(llama_id) or {}).get("prices") or []
        for x in prices:
            try:
                t = int(x.get("timestamp") or 0)
                p = float(x.get("price") or 0)
                if t > 0 and p > 0:
                    out.append({"t": t, "p": p})
            except Exception:
                continue
    return out


def fetch_reliable_series(asset: dict, interval: str, start_sec: int, end_sec: int, engine_ref: list) -> list:
    step_tol = 86400 if interval == "4h" else 7 * 86400
    step_sec = 14400 if interval == "4h" else 86400
    hl_pts = fetch_hl_candles(asset["hlCoin"], interval, start_sec, end_sec)
    if hl_pts and len(hl_pts) >= 2 and hl_pts[0]["t"] <= start_sec + step_tol:
        engine_ref[0] = "Hyperliquid L1 + DeFiLlama 实时双源"
        return hl_pts
    if hl_pts and len(hl_pts) >= 2 and hl_pts[0]["t"] > start_sec + step_tol:
        backfill = fetch_llama_candles_chunked(asset["id"], interval, start_sec, hl_pts[0]["t"])
        merged = merge_candle_series(backfill, hl_pts, step_sec)
        if len(merged) >= 2:
            engine_ref[0] = "DeFiLlama + Hyperliquid 拼接双源"
            return merged
    llama_pts = fetch_llama_candles_chunked(asset["id"], interval, start_sec, end_sec)
    if llama_pts and len(llama_pts) >= 2:
        engine_ref[0] = "DeFiLlama Coins 分片日线"
        return llama_pts
    return hl_pts or []


def match_chain_key(raw_name: str, target: str) -> bool:
    n = str(raw_name or "").strip().lower()
    if target == "robinhood":
        return n in ("robinhood", "robinhood chain", "robinhood-chain")
    if target == "arc":
        return n in ("arc", "arc network", "arc-network", "circle arc")
    if target == "tempo":
        return n in ("tempo", "tempo network", "tempo-network")
    if target == "hyperliquid":
        return n in ("hyperliquid", "hyperliquid l1", "hyperevm", "hyperliquid-l1")
    return False


def extract_chain_stables(pegged_assets: list, target: str) -> dict:
    total = 0.0
    rows = []
    for st in pegged_assets or []:
        cb = st.get("chainCirculating") if isinstance(st, dict) else None
        if not isinstance(cb, dict):
            continue
        val = 0.0
        for ch_name, ch_obj in cb.items():
            if match_chain_key(ch_name, target) and isinstance(ch_obj, dict):
                cur = ch_obj.get("current") or {}
                if cur.get("peggedUSD"):
                    val += float(cur["peggedUSD"] or 0)
                elif cur.get("peggedEUR"):
                    val += float(cur["peggedEUR"] or 0) * 1.08
        if val > 1000:
            total += val
            rows.append({"symbol": st.get("symbol") or st.get("name"), "value": val})
    rows.sort(key=lambda x: x["value"], reverse=True)
    if len(rows) > 5:
        top4 = rows[:4]
        other_val = sum(r["value"] for r in rows[4:])
        top4.append({"symbol": "其他稳定币", "value": other_val})
        return {"total": total, "pie": top4}
    return {"total": total, "pie": rows}


def map_category(cat: str):
    c = str(cat or "").lower()
    if c == "cex":
        return None
    if "lending" in c or c == "cdp":
        return "借贷与 CDP (Lending)"
    if "liquid staking" in c or "restaking" in c:
        return "质押与再质押 (LST/LRT)"
    if "dex" in c or c == "liquidity manager":
        return "现货 DEX / AMM"
    if "derivatives" in c or "perp" in c or "options" in c:
        return "链上衍生品 (Perp/Options)"
    if "rwa" in c or "real world" in c:
        return "RWA 代币化资产"
    if "bridge" in c or "cross chain" in c:
        return "跨链桥与互操作 (Bridge)"
    if "yield" in c or "basis" in c:
        return "收益与基差策略 (Yield)"
    if "ai" in c or "oracle" in c or "compute" in c:
        return "DeAI / 预言机与基建"
    if "privacy" in c or "mixer" in c:
        return "隐私协议 (Privacy)"
    return "其他链上协议"


def fmt_px(v) -> str:
    if v is None:
        return "—"
    try:
        n = float(v)
    except Exception:
        return "—"
    if not math.isfinite(n) or n <= 0:
        return "—"
    if n >= 10000:
        return f"${n:,.0f}"
    if n >= 100:
        return f"${n:,.2f}"
    if n >= 1:
        return f"${n:.2f}"
    return f"${n:.4f}"


def fmt_usd(v, signed: bool = False) -> str:
    if v is None:
        return "—"
    try:
        n = float(v)
    except Exception:
        return "—"
    if not math.isfinite(n):
        return "—"
    abs_n = abs(n)
    sign = "-" if n < 0 else ("+" if signed and n > 0 else "")
    if abs_n >= 1e12:
        return f"{sign}${abs_n / 1e12:.2f}T"
    if abs_n >= 1e9:
        return f"{sign}${abs_n / 1e9:.2f}B"
    if abs_n >= 1e6:
        return f"{sign}${abs_n / 1e6:.2f}M"
    if abs_n >= 1e3:
        return f"{sign}${abs_n / 1e3:.1f}K"
    return f"{sign}${abs_n:.0f}"


def fmt_pct(v, decimals: int = 2) -> str:
    if v is None:
        return "—"
    try:
        n = float(v)
    except Exception:
        return "—"
    if not math.isfinite(n):
        return "—"
    prefix = "+" if n > 0 else ""
    return f"{prefix}{n:.{decimals}f}%"


def default_snapshot() -> dict:
    return {
        "ai_digest": {},
        "meta": {
            "savedAt": 0,
            "hktTime": "—",
            "warmUpdatedAt": 0,
            "coldUpdatedAt": 0,
            "curveEngine": "Hyperliquid L1 + DeFiLlama 实时双源",
        },
        "prices": {},
        "macro": {
            "totalTvl": 0,
            "tvlChg1d": None,
            "stableTotal": 0,
            "stableChg1d": 0,
            "stableChg7d": 0,
            "stableChg7dPct": None,
            "hlOi": 0,
            "hlVol24h": 0,
            "hlFunding": {},
            "cgMcap": None,
            "cgChg24h": None,
            "cgBtcDom": None,
        },
        "sectors": [],
        "topChains": [],
        "cgCategories": [],
        "topStables": [],
        "topHlPerps": [],
        "chains4": {
            "robinhood": {"tvl": None, "dex24h": None, "dex7d": None, "fees24h": None, "rev24h": None, "fees7d": None, "rev7d": None, "stableTotal": None, "stablePie": [], "topProtos": []},
            "arc":       {"tvl": None, "dex24h": None, "dex7d": None, "fees24h": None, "rev24h": None, "fees7d": None, "rev7d": None, "stableTotal": None, "stablePie": [], "topProtos": []},
            "tempo":     {"tvl": None, "dex24h": None, "dex7d": None, "fees24h": None, "rev24h": None, "fees7d": None, "rev7d": None, "stableTotal": None, "stablePie": [], "topProtos": []},
            "hyperliquid": {"tvl": None, "dex24h": None, "perp24h": None, "fees24h": None, "rev24h": None, "fees7d": None, "rev7d": None, "stableTotal": None, "stablePie": []},
        },
        "hip3": {"totalVol24h": 0, "totalOi": 0, "dexList": [], "xyzTopMarkets": []},
        "pqc": {"category": None, "tokens": [], "equities": [], "tokensUpdatedAt": 0, "equitiesUpdatedAt": 0},
        "charts7d": {},
        "charts1y": {},
    }


def deep_load_baseline(path: Path) -> dict:
    snap = default_snapshot()
    if path.exists():
        try:
            loaded = json.loads(path.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                for k in ("meta", "macro", "chains4", "hip3", "pqc"):
                    if isinstance(loaded.get(k), dict):
                        snap[k].update(loaded[k])
                for k in ("prices", "sectors", "topChains", "cgCategories", "topStables", "topHlPerps", "charts7d", "charts1y"):
                    if loaded.get(k) is not None:
                        snap[k] = loaded[k]
                # Strip per-deployer markets if present to keep snapshot compact
                for d in snap.get("hip3", {}).get("dexList", []):
                    if isinstance(d, dict):
                        d.pop("markets", None)
        except Exception as exc:
            print(f"[Baseline] Warning reading existing snapshot: {exc}")
    return snap


def update_snapshot(snapshot_path: Path) -> dict:
    snap = deep_load_baseline(snapshot_path)
    now_ms = int(time.time() * 1000)
    now_sec = int(time.time())
    today_utc_sec = (now_sec // 86400) * 86400
    yesterday_utc_sec = today_utc_sec - 86400
    cur_4h_bucket = (now_sec // 14400) * 14400
    start_7d = now_sec - 7 * 86400

    last_year = datetime.datetime.now(TZ_HKT).year - 1
    target_start_sec = int(datetime.datetime(last_year, 1, 1, 0, 0, 0, tzinfo=datetime.timezone.utc).timestamp())

    engine_ref = [snap["meta"].get("curveEngine") or "Hyperliquid L1 + DeFiLlama 实时双源"]
    ids_csv = ",".join(a["id"] for a in KEY_ASSETS)

    # Launch top-level network fetches concurrently
    llama_urls = {
        "spot_px": f"https://coins.llama.fi/prices/current/{ids_csv}",
        "spot_chg": f"https://coins.llama.fi/percentage/{ids_csv}?period=24h",
        "chains": "https://api.llama.fi/v2/chains",
        "stables": "https://stablecoins.llama.fi/stablecoins?includePrices=true",
        "protocols": "https://api.llama.fi/protocols",
        "rh_dex": "https://api.llama.fi/overview/dexs/robinhood-chain?excludeTotalDataChart=true&excludeTotalDataChartBreakdown=true",
        "arc_dex": "https://api.llama.fi/overview/dexs/arc?excludeTotalDataChart=true&excludeTotalDataChartBreakdown=true",
        "tempo_dex": "https://api.llama.fi/overview/dexs/tempo?excludeTotalDataChart=true&excludeTotalDataChartBreakdown=true",
        "hl_dex": "https://api.llama.fi/overview/dexs/hyperliquid?excludeTotalDataChart=true&excludeTotalDataChartBreakdown=true",
        "rh_fees": "https://api.llama.fi/summary/fees/robinhood-chain?dataType=dailyFees",
        "rh_rev": "https://api.llama.fi/summary/fees/robinhood-chain?dataType=dailyRevenue",
        "hl_fees": "https://api.llama.fi/summary/fees/hyperliquid?dataType=dailyFees",
        "hl_rev": "https://api.llama.fi/summary/fees/hyperliquid?dataType=dailyHoldersRevenue",
        "cg_global": "https://api.coingecko.com/api/v3/global",
        "cg_cats": "https://api.coingecko.com/api/v3/coins/categories?order=market_cap_desc",
        "cg_pqc_tokens": (
            "https://api.coingecko.com/api/v3/coins/markets?vs_currency=usd"
            "&category=quantum-resistant&order=market_cap_desc&per_page=30&page=1"
            "&sparkline=false&price_change_percentage=24h,7d,30d"
        ),
    }

    with ThreadPoolExecutor(max_workers=8) as ex:
        fut_gets = {k: ex.submit(http_get_json, url, 35 if k == "protocols" else 18) for k, url in llama_urls.items()}
        fut_hl_main = ex.submit(post_hl, {"type": "metaAndAssetCtxs"}, 15)
        fut_hl_dexs = ex.submit(post_hl, {"type": "perpDexs"}, 12)
        fut_pqc_eq = ex.submit(fetch_pqc_equities_live, True)

        results = {k: f.result() for k, f in fut_gets.items()}
        hl_main = fut_hl_main.result()
        hl_dexs_raw = fut_hl_dexs.result()
        pqc_eq_res = fut_pqc_eq.result()

    # -------------------- Pipeline A: Hot Prices + Curves --------------------
    spot_ok = False
    spot_px = results.get("spot_px")
    if isinstance(spot_px, dict) and isinstance(spot_px.get("coins"), dict):
        spot_ok = True
        for a in KEY_ASSETS:
            c = spot_px["coins"].get(a["id"])
            if isinstance(c, dict) and (c.get("price") or 0) > 0:
                snap["prices"].setdefault(a["sym"], {})
                snap["prices"][a["sym"]]["price"] = float(c["price"])

    spot_chg = results.get("spot_chg")
    if isinstance(spot_chg, dict) and isinstance(spot_chg.get("coins"), dict):
        for a in KEY_ASSETS:
            val = spot_chg["coins"].get(a["id"])
            if val is not None:
                snap["prices"].setdefault(a["sym"], {})
                snap["prices"][a["sym"]]["chg24"] = float(val)

    def _update_7d(asset):
        sym = asset["sym"]
        raw7 = snap["charts7d"].get(sym) if isinstance(snap["charts7d"].get(sym), list) else []
        closed7 = [
            pt for pt in raw7
            if isinstance(pt, dict) and not pt.get("isLiveTail")
            and (pt.get("t") or 0) >= start_7d - 14400
            and (pt.get("t") or 0) < cur_4h_bucket
            and (pt.get("p") or 0) > 0
        ]
        if len(closed7) >= 24 and closed7[-1]["t"] >= cur_4h_bucket - 14400:
            return sym, closed7
        from7 = max(start_7d, closed7[-1]["t"] - 14400) if len(closed7) >= 10 else start_7d
        inc = fetch_reliable_series(asset, "4h", from7, now_sec, engine_ref)
        if inc:
            clean_inc = [pt for pt in inc if pt["t"] < cur_4h_bucket]
            merged = merge_candle_series(closed7, clean_inc or inc, 14400)
            return sym, [pt for pt in merged if pt["t"] >= start_7d]
        return sym, closed7 or raw7

    def _update_1y(asset):
        sym = asset["sym"]
        raw1 = snap["charts1y"].get(sym) if isinstance(snap["charts1y"].get(sym), list) else []
        closed1 = [
            pt for pt in raw1
            if isinstance(pt, dict) and not pt.get("isLiveTail")
            and (pt.get("t") or 0) >= target_start_sec - 7 * 86400
            and (pt.get("t") or 0) < today_utc_sec
            and (pt.get("p") or 0) > 0
        ]
        if not closed1:
            pts = fetch_reliable_series(asset, "1d", target_start_sec, now_sec, engine_ref)
            closed_pts = [pt for pt in pts if pt["t"] < today_utc_sec]
            use_pts = closed_pts if len(closed_pts) >= 2 else pts
            return sym, merge_candle_series([], use_pts, 86400) if len(use_pts) >= 2 else raw1

        has_full_anchor = len(closed1) >= 200 and closed1[0]["t"] <= target_start_sec + 7 * 86400
        if not has_full_anchor and closed1[0]["t"] > target_start_sec + 7 * 86400:
            earlier = fetch_reliable_series(asset, "1d", target_start_sec, closed1[0]["t"], engine_ref)
            if earlier:
                closed1 = merge_candle_series(earlier, closed1, 86400)

        last_closed_t = closed1[-1]["t"]
        missing_days = max(0, round((yesterday_utc_sec - last_closed_t) / 86400))
        if missing_days == 0:
            return sym, merge_candle_series([], closed1, 86400)
        inc = fetch_reliable_series(asset, "1d", max(target_start_sec, last_closed_t - 86400), now_sec, engine_ref)
        closed_inc = [pt for pt in inc if pt["t"] < today_utc_sec]
        if closed_inc:
            return sym, merge_candle_series(closed1, closed_inc, 86400)
        return sym, merge_candle_series([], closed1, 86400)

    with ThreadPoolExecutor(max_workers=6) as ex:
        fut7 = [ex.submit(_update_7d, a) for a in KEY_ASSETS]
        fut1 = [ex.submit(_update_1y, a) for a in CURVE_ASSETS]
        for f in fut7:
            sym, pts = f.result()
            if pts:
                snap["charts7d"][sym] = pts
        for f in fut1:
            sym, pts = f.result()
            if pts:
                snap["charts1y"][sym] = pts

    snap["meta"]["coldUpdatedAt"] = now_ms
    snap["meta"]["curveEngine"] = engine_ref[0]

    # -------------------- Pipeline B: Hyperliquid L1 + HIP-3 --------------------
    hl_ok = False
    if isinstance(hl_main, list) and len(hl_main) >= 2 and isinstance(hl_main[0], dict) and isinstance(hl_main[1], list):
        uni = hl_main[0].get("universe") or []
        ctxs = hl_main[1]
        total_oi = 0.0
        total_vol = 0.0
        perp_rows = []
        hl_map = {a["hlCoin"]: a["sym"] for a in KEY_ASSETS}
        for u, c in zip(uni, ctxs):
            if not isinstance(u, dict) or not isinstance(c, dict):
                continue
            hl_ok = True
            mark = float(c.get("markPx") or 0)
            prev = float(c.get("prevDayPx") or 0)
            oi_usd = float(c.get("openInterest") or 0) * mark
            vol24 = float(c.get("dayNtlVlm") or 0)
            ann_fund = float(c.get("funding") or 0) * 24 * 365 * 100
            chg24 = ((mark - prev) / prev) * 100.0 if prev > 0 else None
            total_oi += oi_usd
            total_vol += vol24
            coin_name = u.get("name")
            if coin_name in hl_map:
                sym = hl_map[coin_name]
                snap["prices"].setdefault(sym, {})
                if mark > 0:
                    snap["prices"][sym]["price"] = mark
                if snap["prices"][sym].get("chg24") is None and chg24 is not None:
                    snap["prices"][sym]["chg24"] = chg24
                snap["macro"].setdefault("hlFunding", {})[sym] = ann_fund
            if oi_usd > 0 or vol24 > 0:
                perp_rows.append({
                    "name": f"{coin_name}-PERP",
                    "value": oi_usd,
                    "vol24h": vol24,
                    "chg1d": chg24,
                    "funding": ann_fund,
                })
        if hl_ok:
            snap["macro"]["hlOi"] = total_oi
            snap["macro"]["hlVol24h"] = total_vol
            snap["chains4"]["hyperliquid"]["perp24h"] = total_vol
            perp_rows.sort(key=lambda x: x["value"], reverse=True)
            snap["topHlPerps"] = perp_rows[:14]

    if isinstance(hl_dexs_raw, list):
        valid_dexs = [d for d in hl_dexs_raw if isinstance(d, dict) and d.get("name")][:10]

        def _fetch_hip3_dex(d):
            r = post_hl({"type": "metaAndAssetCtxs", "dex": d["name"]}, timeout=12)
            if not isinstance(r, list) or len(r) < 2 or not isinstance(r[0], dict):
                return None
            d_uni = r[0].get("universe") or []
            d_ctxs = r[1] if isinstance(r[1], list) else []
            vol24h = 0.0
            oi = 0.0
            count = 0
            markets = []
            for u, c in zip(d_uni, d_ctxs):
                if not isinstance(u, dict) or not isinstance(c, dict):
                    continue
                mark = float(c.get("markPx") or 0)
                prev = float(c.get("prevDayPx") or 0)
                v = float(c.get("dayNtlVlm") or 0)
                o = float(c.get("openInterest") or 0) * mark
                vol24h += v
                oi += o
                count += 1
                coin_label = str(u.get("name") or "")
                if ":" in coin_label:
                    coin_label = coin_label.split(":", 1)[1]
                markets.append({
                    "coin": coin_label,
                    "markPx": mark,
                    "chg24": ((mark - prev) / prev) * 100.0 if prev > 0 else None,
                    "vol24h": v,
                    "oi": o,
                })
            markets.sort(key=lambda x: x["vol24h"], reverse=True)
            return {
                "name": d["name"],
                "fullName": d.get("fullName") or d["name"],
                "vol24h": vol24h,
                "oi": oi,
                "count": count,
                "_markets": markets,
            }

        with ThreadPoolExecutor(max_workers=5) as ex:
            dex_res = [x for x in ex.map(_fetch_hip3_dex, valid_dexs) if x and (x["vol24h"] > 0 or x["oi"] > 0)]
        if dex_res:
            dex_res.sort(key=lambda x: x["vol24h"], reverse=True)
            xyz = next((d for d in dex_res if "xyz" in d["name"].lower()), dex_res[0])
            snap["hip3"]["totalVol24h"] = sum(d["vol24h"] for d in dex_res)
            snap["hip3"]["totalOi"] = sum(d["oi"] for d in dex_res)
            snap["hip3"]["xyzTopMarkets"] = (xyz.get("_markets") or [])[:6]
            snap["hip3"]["dexList"] = [
                {k: v for k, v in d.items() if k != "_markets"}
                for d in dex_res
            ]

    # -------------------- Pipeline C: DeFiLlama Warm Suite --------------------
    llama_ok = False
    chains_res = results.get("chains")
    if isinstance(chains_res, list) and chains_res:
        llama_ok = True
        sorted_chains = sorted(
            [c for c in chains_res if isinstance(c, dict) and (c.get("tvl") or 0) > 0],
            key=lambda c: float(c.get("tvl") or 0),
            reverse=True,
        )
        total_chain_tvl = sum(float(c.get("tvl") or 0) for c in sorted_chains)
        snap["macro"]["totalTvl"] = total_chain_tvl
        snap["topChains"] = [
            {
                "name": c.get("name"),
                "value": float(c.get("tvl") or 0),
                "share": (float(c.get("tvl") or 0) / total_chain_tvl * 100.0) if total_chain_tvl > 0 else 0.0,
                "chg1d": None,
                "chg7d": None,
                "meta": c.get("tokenSymbol") or "—",
            }
            for c in sorted_chains[:15]
        ]
        for ck in ("robinhood", "arc", "tempo", "hyperliquid"):
            tvl_sum = sum(float(c.get("tvl") or 0) for c in sorted_chains if match_chain_key(c.get("name"), ck))
            if tvl_sum > 0:
                snap["chains4"][ck]["tvl"] = tvl_sum

    stables_res = results.get("stables")
    if isinstance(stables_res, dict) and isinstance(stables_res.get("peggedAssets"), list):
        llama_ok = True
        pegged = stables_res["peggedAssets"]
        cur_sum = 0.0
        prev_day_sum = 0.0
        prev_week_sum = 0.0
        st_rows = []
        for st in pegged:
            if not isinstance(st, dict):
                continue
            cur = float((st.get("circulating") or {}).get("peggedUSD") or 0)
            p1 = float((st.get("circulatingPrevDay") or {}).get("peggedUSD") or cur)
            p7 = float((st.get("circulatingPrevWeek") or {}).get("peggedUSD") or cur)
            if cur > 0:
                cur_sum += cur
                prev_day_sum += p1
                prev_week_sum += p7
                st_rows.append({
                    "name": f"{st.get('symbol')} ({st.get('name')})",
                    "symbol": st.get("symbol"),
                    "value": cur,
                    "chg1d": ((cur - p1) / p1 * 100.0) if p1 > 0 else 0.0,
                    "chg7d": ((cur - p7) / p7 * 100.0) if p7 > 0 else 0.0,
                    "delta7d": cur - p7,
                })
        st_rows.sort(key=lambda x: x["value"], reverse=True)
        snap["macro"]["stableTotal"] = cur_sum
        snap["macro"]["stableChg1d"] = cur_sum - prev_day_sum
        snap["macro"]["stableChg7d"] = cur_sum - prev_week_sum
        snap["macro"]["stableChg7dPct"] = ((cur_sum - prev_week_sum) / prev_week_sum * 100.0) if prev_week_sum > 0 else None
        for r in st_rows[:10]:
            r["share"] = (r["value"] / cur_sum * 100.0) if cur_sum > 0 else 0.0
        snap["topStables"] = st_rows[:10]
        for ck in ("robinhood", "arc", "tempo", "hyperliquid"):
            ex_st = extract_chain_stables(pegged, ck)
            if ex_st["total"] > 0:
                snap["chains4"][ck]["stableTotal"] = ex_st["total"]
                snap["chains4"][ck]["stablePie"] = ex_st["pie"]

    protos_res = results.get("protocols")
    if isinstance(protos_res, list) and protos_res:
        llama_ok = True
        buckets = {}
        chain_protos = {"robinhood": [], "arc": [], "tempo": []}
        w1d_num = 0.0
        w1d_den = 0.0
        for p in protos_res:
            if not isinstance(p, dict) or not (p.get("tvl") or 0) > 0:
                continue
            sec_name = map_category(p.get("category"))
            if not sec_name:
                continue
            b = buckets.setdefault(
                sec_name,
                {"name": sec_name, "value": 0.0, "w1dNum": 0.0, "w1dDen": 0.0, "w7dNum": 0.0, "w7dDen": 0.0, "count": 0, "tops": []},
            )
            tvl = float(p["tvl"])
            b["value"] += tvl
            b["count"] += 1
            c1 = p.get("change_1d")
            c7 = p.get("change_7d")
            if isinstance(c1, (int, float)) and math.isfinite(c1) and abs(c1) < 300:
                b["w1dNum"] += c1 * tvl
                b["w1dDen"] += tvl
                w1d_num += c1 * tvl
                w1d_den += tvl
            if isinstance(c7, (int, float)) and math.isfinite(c7) and abs(c7) < 400:
                b["w7dNum"] += c7 * tvl
                b["w7dDen"] += tvl
            if len(b["tops"]) < 3 and p.get("name"):
                b["tops"].append(p["name"])
            ctvls = p.get("chainTvls")
            if isinstance(ctvls, dict):
                for chk, chv in ctvls.items():
                    if "-" in str(chk):
                        continue
                    v = float(chv or 0)
                    if v < 10000:
                        continue
                    for ck in ("robinhood", "arc", "tempo"):
                        if match_chain_key(chk, ck):
                            chain_protos[ck].append({"name": p.get("name"), "tvl": v, "cat": p.get("category")})

        if w1d_den > 0:
            snap["macro"]["tvlChg1d"] = w1d_num / w1d_den
        for ck in ("robinhood", "arc", "tempo"):
            chain_protos[ck].sort(key=lambda x: x["tvl"], reverse=True)
            snap["chains4"][ck]["topProtos"] = chain_protos[ck][:5]

        sec_list = []
        for b in buckets.values():
            sec_list.append({
                "name": b["name"],
                "value": b["value"],
                "chg1d": (b["w1dNum"] / b["w1dDen"]) if b["w1dDen"] > 0 else None,
                "chg7d": (b["w7dNum"] / b["w7dDen"]) if b["w7dDen"] > 0 else None,
                "meta": f"{' · '.join(b['tops'][:3])} ({b['count']}个)",
            })
        sec_list.sort(key=lambda x: x["value"], reverse=True)
        sec_tot = sum(x["value"] for x in sec_list)
        for x in sec_list:
            x["share"] = (x["value"] / sec_tot * 100.0) if sec_tot > 0 else 0.0
        snap["sectors"] = sec_list

    for key, chain_k, f24, f7 in (
        ("rh_dex", "robinhood", "dex24h", "dex7d"),
        ("arc_dex", "arc", "dex24h", "dex7d"),
        ("tempo_dex", "tempo", "dex24h", "dex7d"),
        ("hl_dex", "hyperliquid", "dex24h", None),
        ("rh_fees", "robinhood", "fees24h", "fees7d"),
        ("rh_rev", "robinhood", "rev24h", "rev7d"),
        ("hl_fees", "hyperliquid", "fees24h", "fees7d"),
        ("hl_rev", "hyperliquid", "rev24h", "rev7d"),
    ):
        obj = results.get(key)
        if isinstance(obj, dict) and not obj.get("__error"):
            if obj.get("total24h") is not None:
                snap["chains4"][chain_k][f24] = obj["total24h"]
            if f7 and obj.get("total7d") is not None:
                snap["chains4"][chain_k][f7] = obj["total7d"]

    if llama_ok:
        snap["meta"]["warmUpdatedAt"] = now_ms

    # -------------------- Pipeline D: CoinGecko Global + Categories --------------------
    cg_ok = False
    cg_glob = results.get("cg_global")
    if isinstance(cg_glob, dict) and isinstance((cg_glob.get("data") or {}).get("total_market_cap"), dict):
        cg_ok = True
        gdata = cg_glob["data"]
        snap["macro"]["cgMcap"] = gdata["total_market_cap"].get("usd")
        snap["macro"]["cgChg24h"] = gdata.get("market_cap_change_percentage_24h_usd")
        snap["macro"]["cgBtcDom"] = (gdata.get("market_cap_percentage") or {}).get("btc")

    cg_cats = results.get("cg_cats")
    if isinstance(cg_cats, list) and cg_cats:
        cg_ok = True
        q_cat = next((c for c in cg_cats if isinstance(c, dict) and c.get("id") == "quantum-resistant"), None)
        if q_cat:
            chg_c = q_cat.get("market_cap_change_24h")
            snap["pqc"]["category"] = {
                "id": q_cat.get("id"),
                "name": q_cat.get("name"),
                "market_cap": float(q_cat.get("market_cap") or 0),
                "market_cap_change_24h": float(chg_c) if isinstance(chg_c, (int, float)) and math.isfinite(chg_c) else None,
                "volume_24h": float(q_cat.get("volume_24h") or 0),
            }
        valid_cats = [c for c in cg_cats if isinstance(c, dict) and (c.get("market_cap") or 0) > 0][:14]
        base_cap = snap["macro"].get("cgMcap") or (valid_cats[0]["market_cap"] if valid_cats else 1)
        snap["cgCategories"] = [
            {
                "name": c.get("name"),
                "value": float(c.get("market_cap") or 0),
                "share": (float(c.get("market_cap") or 0) / base_cap * 100.0) if base_cap > 0 else 0.0,
                "chg1d": c.get("market_cap_change_24h") if isinstance(c.get("market_cap_change_24h"), (int, float)) else None,
                "chg7d": None,
                "meta": f"24h 成交 {fmt_usd(c.get('volume_24h'))}",
            }
            for c in valid_cats
        ]

    # -------------------- Pipeline E: PQC Tokens + Equities --------------------
    cg_pqc = results.get("cg_pqc_tokens")
    pqc_tok_ok = False
    if isinstance(cg_pqc, list) and cg_pqc:
        pqc_tok_ok = True
        tokens_out = []
        for c in cg_pqc:
            if not isinstance(c, dict):
                continue
            cid = c.get("id")
            meta = PQC_TOKEN_META.get(cid, {"tier": "native", "tierLabel": "PQC 细分标的", "mech": "CoinGecko Quantum-Resistant 收录项目"})
            c24 = c.get("price_change_percentage_24h_in_currency")
            if not isinstance(c24, (int, float)):
                c24 = c.get("price_change_percentage_24h")
            c7 = c.get("price_change_percentage_7d_in_currency")
            c30 = c.get("price_change_percentage_30d_in_currency")
            ath = c.get("ath_change_percentage")
            tokens_out.append({
                "id": cid,
                "symbol": str(c.get("symbol") or "").upper(),
                "name": c.get("name") or cid,
                "rank": c.get("market_cap_rank"),
                "price": float(c.get("current_price") or 0),
                "mcap": float(c.get("market_cap") or 0),
                "fdv": float(c["fully_diluted_valuation"]) if c.get("fully_diluted_valuation") else None,
                "vol24h": float(c.get("total_volume") or 0),
                "chg24h": float(c24) if isinstance(c24, (int, float)) and math.isfinite(c24) else None,
                "chg7d": float(c7) if isinstance(c7, (int, float)) and math.isfinite(c7) else None,
                "chg30d": float(c30) if isinstance(c30, (int, float)) and math.isfinite(c30) else None,
                "athDropPct": float(ath) if isinstance(ath, (int, float)) and math.isfinite(ath) else None,
                "tier": meta["tier"],
                "tierLabel": meta["tierLabel"],
                "mech": meta["mech"],
            })
        snap["pqc"]["tokens"] = tokens_out
        snap["pqc"]["tokensUpdatedAt"] = now_ms

    # Merge PQC equities carefully so transient partial failures never erase prior fundamentals
    prev_eq_map = {e.get("symbol"): e for e in (snap["pqc"].get("equities") or []) if isinstance(e, dict) and e.get("symbol")}
    new_items = pqc_eq_res.get("items") or []
    merged_equities = []
    for item in new_items:
        sym = item.get("symbol")
        prev = prev_eq_map.get(sym, {})
        merged = dict(item)
        if prev:
            for fld in ("price", "chg1dPct", "chg5dPct", "chg1mPct", "chgYtdPct", "marketCap", "enterpriseValue", "totalRevenue", "revenueGrowthPct", "totalCash", "evSales", "high52w", "low52w", "drawdown52wPct"):
                if merged.get(fld) is None and prev.get(fld) is not None:
                    merged[fld] = prev[fld]
        merged_equities.append(merged)
    if merged_equities and any(e.get("price") is not None for e in merged_equities):
        snap["pqc"]["equities"] = merged_equities
        snap["pqc"]["equitiesUpdatedAt"] = now_ms

    # -------------------- Build Digest & Meta --------------------
    hkt_str = hkt_now_str()
    snap["meta"]["savedAt"] = now_ms
    snap["meta"]["hktTime"] = hkt_str

    assets_digest = {}
    range_tag = f"{last_year}至今"
    for a in KEY_ASSETS:
        sym = a["sym"]
        p = snap["prices"].get(sym) or {}
        px = p.get("price")
        c1 = snap["charts1y"].get(sym) or []
        c1_valid = [pt for pt in c1 if isinstance(pt, dict) and (pt.get("t") or 0) >= target_start_sec - 43200 and (pt.get("p") or 0) > 0]
        if len(c1_valid) < 2:
            c1_valid = c1
        ret = "N/A"
        if len(c1_valid) >= 2 and c1_valid[0].get("p", 0) > 0 and px:
            ret = fmt_pct(((float(px) / float(c1_valid[0]["p"])) - 1.0) * 100.0)
        suffix = f", {range_tag} {fmt_px(c1_valid[0]['p'] if c1_valid else None)}->{fmt_px(px)} {ret}" if sym != "HYPE" else ""
        assets_digest[sym] = f"{fmt_px(px)} (24h {fmt_pct(p.get('chg24'))}{suffix})"

    dex_list = snap["hip3"].get("dexList") or []
    xyz_d = next((d for d in dex_list if "xyz" in str(d.get("name", "")).lower()), dex_list[0] if dex_list else None)
    hip3_vol = snap["hip3"].get("totalVol24h") or 0
    xyz_share = f"{(xyz_d['vol24h'] / hip3_vol * 100.0):.1f}%" if (xyz_d and hip3_vol > 0) else "N/A"

    pqc_toks = snap["pqc"].get("tokens") or []
    pqc_tot_mcap = sum(float(t.get("mcap") or 0) for t in pqc_toks)
    pqc_ex_zec = sum(float(t.get("mcap") or 0) for t in pqc_toks if t.get("id") != "zcash")
    pqc_pure_eq = [
        f"{e['symbol']} {fmt_px(e.get('price'))} (5d {fmt_pct(e.get('chg5dPct'))})"
        for e in (snap["pqc"].get("equities") or [])
        if e.get("group") == "pqc_pure" and (e.get("price") or 0) > 0
    ]

    snap["ai_digest"] = {
        "anchor": "CRYPTO_PANORAMA_SNAPSHOT",
        "schema": "crypto_panorama_public_v6",
        "cutoff_hkt": hkt_str,
        "assets": assets_digest,
        "macro": {
            "defi_tvl": fmt_usd(snap["macro"].get("totalTvl")),
            "stablecoin_mcap": fmt_usd(snap["macro"].get("stableTotal")),
            "stable_7d_flow": f"{fmt_usd(snap['macro'].get('stableChg7d'), True)} ({fmt_pct(snap['macro'].get('stableChg7dPct'))})",
            "hl_oi": fmt_usd(snap["macro"].get("hlOi")),
            "hl_vol_24h": fmt_usd(snap["macro"].get("hlVol24h")),
        },
        "four_chains": {
            "robinhood": {
                "tvl": fmt_usd(snap["chains4"]["robinhood"].get("tvl")),
                "dex24h": fmt_usd(snap["chains4"]["robinhood"].get("dex24h")),
                "fees24h": fmt_usd(snap["chains4"]["robinhood"].get("fees24h")),
                "stables": fmt_usd(snap["chains4"]["robinhood"].get("stableTotal")),
            },
            "arc": {
                "tvl": fmt_usd(snap["chains4"]["arc"].get("tvl")),
                "dex24h": fmt_usd(snap["chains4"]["arc"].get("dex24h")),
                "stables": fmt_usd(snap["chains4"]["arc"].get("stableTotal")),
            },
            "tempo": {
                "tvl": fmt_usd(snap["chains4"]["tempo"].get("tvl")),
                "dex24h": fmt_usd(snap["chains4"]["tempo"].get("dex24h")),
                "stables": fmt_usd(snap["chains4"]["tempo"].get("stableTotal")),
            },
            "hyperliquid": {
                "tvl": fmt_usd(snap["chains4"]["hyperliquid"].get("tvl")),
                "perp24h": fmt_usd(snap["chains4"]["hyperliquid"].get("perp24h")),
                "rev24h": fmt_usd(snap["chains4"]["hyperliquid"].get("rev24h")),
                "hip3_vol24h": fmt_usd(hip3_vol),
                "xyz_share": xyz_share,
            },
        },
        "pqc": {
            "tokens_count": len(pqc_toks),
            "sector_mcap": fmt_usd((snap["pqc"].get("category") or {}).get("market_cap") or pqc_tot_mcap),
            "ex_zec_mcap": fmt_usd(pqc_ex_zec),
            "pure_equities": " | ".join(pqc_pure_eq) if pqc_pure_eq else "N/A",
        },
    }

    # Atomic JSON write
    snapshot_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = snapshot_path.with_name(f".{snapshot_path.name}.tmp.{os.getpid()}")
    tmp_path.write_text(json.dumps(snap, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    os.replace(tmp_path, snapshot_path)

    print(
        f"[Update] cutoff={hkt_str} | spot={spot_ok} hl={hl_ok} llama={llama_ok} "
        f"cg={cg_ok} pqc_tokens={len(pqc_toks)}({pqc_tok_ok}) "
        f"pqc_eq={pqc_eq_res.get('ok_count')}/{pqc_eq_res.get('count')} "
        f"(fundamentals={pqc_eq_res.get('fundamentals_count')}, crumb={pqc_eq_res.get('crumb_ready')})"
    )

    valid_ok = bool(
        snap["prices"].get("BTC", {}).get("price")
        and len(snap["charts1y"].get("BTC") or []) >= 100
        and len(snap["sectors"] or []) >= 5
        and len(snap["pqc"].get("equities") or []) >= 3
    )
    if not valid_ok:
        raise RuntimeError("Updated snapshot is missing core datasets (prices / charts1y / sectors / pqc.equities)")
    return snap


def main() -> int:
    parser = argparse.ArgumentParser(description="Update public Crypto Panorama + PQC snapshot JSON")
    parser.add_argument(
        "--snapshot",
        default=str(SCRIPT_DIR.parent / "data" / "snapshot.json"),
        help="Target snapshot JSON path",
    )
    args = parser.parse_args()
    update_snapshot(Path(args.snapshot).resolve())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
