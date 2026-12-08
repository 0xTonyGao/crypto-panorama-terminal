#!/usr/bin/env python3
"""
Standalone Yahoo Finance PQC & Quantum equity metrics fetcher.
Zero external dependencies (Python 3 standard library only).
Used by update_snapshot.py during scheduled GitHub Actions builds.
"""

import datetime
import http.cookiejar
import json
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor

TZ_HKT = datetime.timezone(datetime.timedelta(hours=8))

PQC_EQUITY_UNIVERSE = [
    {"symbol": "LAES", "name": "SEALSQ Corp", "group": "pqc_pure", "groupLabel": "纯正 PQC 安全", "focus": "PQC 安全芯片/固件 · 拟购 QuintessenceLabs"},
    {"symbol": "ARQQ", "name": "Arqit Quantum", "group": "pqc_pure", "groupLabel": "纯正 PQC 安全", "focus": "对称密钥 PQC / Encryption Intelligence"},
    {"symbol": "BTQ", "name": "BTQ Technologies", "group": "pqc_pure", "groupLabel": "纯正 PQC 安全", "focus": "链上共识与后量子密码安全基础设施"},
    {"symbol": "IONQ", "name": "IonQ, Inc.", "group": "quantum_hw", "groupLabel": "量子算力威胁侧", "focus": "离子阱量子算力龙头 · 收购零信任 Elisity"},
    {"symbol": "RGTI", "name": "Rigetti Computing", "group": "quantum_hw", "groupLabel": "量子算力威胁侧", "focus": "超导量子芯片与云算力平台"},
    {"symbol": "QBTS", "name": "D-Wave Quantum", "group": "quantum_hw", "groupLabel": "量子算力威胁侧", "focus": "量子退火与门模型硬件"},
    {"symbol": "QUBT", "name": "Quantum Computing", "group": "quantum_hw", "groupLabel": "量子算力威胁侧", "focus": "光子量子计算与安全应用"},
    {"symbol": "IBM", "name": "IBM", "group": "infra_tech", "groupLabel": "大厂/网安基建", "focus": "NIST ML-KEM/ML-DSA 核心作者 & Quantum Safe"},
    {"symbol": "NET", "name": "Cloudflare", "group": "infra_tech", "groupLabel": "大厂/网安基建", "focus": "全球边缘 TLS PQC 迁移龙头 · 73% 流量覆盖"},
    {"symbol": "PANW", "name": "Palo Alto Networks", "group": "infra_tech", "groupLabel": "大厂/网安基建", "focus": "企业级量子安全与零信任网安平台"},
]


def hkt_now_str() -> str:
    """Return current Hong Kong Time (UTC+8) string."""
    return datetime.datetime.now(TZ_HKT).strftime("%Y-%m-%d %H:%M:%S HKT")


def _get_yahoo_opener_and_crumb():
    """Fetch Yahoo Finance session cookie (A3) and crumb without sending Accept: application/json."""
    cj = http.cookiejar.CookieJar()
    opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(cj))
    # Do NOT set Accept: application/json here; Yahoo getcrumb rejects it with HTTP 406.
    opener.addheaders = [
        (
            "User-Agent",
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36",
        ),
    ]
    try:
        opener.open("https://fc.yahoo.com", timeout=8).read()
    except Exception:
        pass
    crumb = ""
    try:
        crumb = opener.open("https://query1.finance.yahoo.com/v1/test/getcrumb", timeout=8).read().decode("utf-8").strip()
    except Exception:
        crumb = ""
    return opener, crumb


def _fetch_single_pqc_equity(meta_item: dict, opener, crumb: str) -> dict:
    """Fetch 1Y chart price momentum metrics + quoteSummary fundamentals for one ticker."""
    sym = meta_item["symbol"]
    row = {
        "symbol": sym,
        "name": meta_item["name"],
        "group": meta_item["group"],
        "groupLabel": meta_item["groupLabel"],
        "focus": meta_item["focus"],
        "exchange": None,
        "price": None,
        "chg1dPct": None,
        "chg5dPct": None,
        "chg1mPct": None,
        "chgYtdPct": None,
        "marketCap": None,
        "enterpriseValue": None,
        "totalRevenue": None,
        "revenueGrowthPct": None,
        "totalCash": None,
        "evSales": None,
        "high52w": None,
        "low52w": None,
        "drawdown52wPct": None,
        "volume": None,
    }

    # 1. Chart 1Y
    try:
        chart_url = f"https://query1.finance.yahoo.com/v8/finance/chart/{urllib.parse.quote(sym)}?range=1y&interval=1d"
        req = urllib.request.Request(chart_url, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=12) as resp:
            cdata = json.loads(resp.read().decode("utf-8"))
        res0 = (cdata.get("chart") or {}).get("result", [None])[0] or {}
        cmeta = res0.get("meta") or {}
        ts = res0.get("timestamp") or []
        closes_raw = (((res0.get("indicators") or {}).get("quote") or [{}])[0]).get("close") or []
        valid = [(t, float(c)) for t, c in zip(ts, closes_raw) if t is not None and c is not None and c > 0]

        px = cmeta.get("regularMarketPrice")
        if px is None and valid:
            px = valid[-1][1]
        if px is not None:
            px = float(px)
            row["price"] = px
        row["exchange"] = cmeta.get("fullExchangeName") or cmeta.get("exchangeName")
        row["volume"] = cmeta.get("regularMarketVolume")
        hi52 = cmeta.get("fiftyTwoWeekHigh")
        lo52 = cmeta.get("fiftyTwoWeekLow")
        if hi52 is not None:
            row["high52w"] = float(hi52)
            if px is not None and row["high52w"] > 0:
                row["drawdown52wPct"] = ((px / row["high52w"]) - 1.0) * 100.0
        if lo52 is not None:
            row["low52w"] = float(lo52)

        if px is not None and valid:
            reg_t = cmeta.get("regularMarketTime") or valid[-1][0]
            last_day = datetime.datetime.fromtimestamp(valid[-1][0], datetime.timezone.utc).date()
            reg_day = datetime.datetime.fromtimestamp(reg_t, datetime.timezone.utc).date()
            prev1 = valid[-2][1] if (last_day == reg_day and len(valid) >= 2) else valid[-1][1]
            if prev1 > 0:
                row["chg1dPct"] = ((px / prev1) - 1.0) * 100.0
            if len(valid) >= 6 and valid[-6][1] > 0:
                row["chg5dPct"] = ((px / valid[-6][1]) - 1.0) * 100.0
            if len(valid) >= 22 and valid[-22][1] > 0:
                row["chg1mPct"] = ((px / valid[-22][1]) - 1.0) * 100.0
            ytd_year = datetime.datetime.now(datetime.timezone.utc).year
            ytd_start = datetime.datetime(ytd_year, 1, 1, tzinfo=datetime.timezone.utc).timestamp()
            ytd_pts = [c for t, c in valid if t >= ytd_start]
            if ytd_pts and ytd_pts[0] > 0:
                row["chgYtdPct"] = ((px / ytd_pts[0]) - 1.0) * 100.0
    except Exception:
        pass

    # 2. quoteSummary fundamentals (marketCap, EV, Revenue, RevGrowth, Cash)
    if opener is not None and crumb:
        try:
            qs_url = (
                f"https://query1.finance.yahoo.com/v10/finance/quoteSummary/{urllib.parse.quote(sym)}"
                f"?modules=price,financialData,defaultKeyStatistics&crumb={urllib.parse.quote(crumb)}"
            )
            qdata = json.loads(opener.open(qs_url, timeout=12).read().decode("utf-8"))
            qres = (qdata.get("quoteSummary") or {}).get("result", [None])[0] or {}
            pr = qres.get("price") or {}
            fd = qres.get("financialData") or {}
            ks = qres.get("defaultKeyStatistics") or {}

            if row["price"] is None and (pr.get("regularMarketPrice") or {}).get("raw") is not None:
                row["price"] = float(pr["regularMarketPrice"]["raw"])
            chg_raw = (pr.get("regularMarketChangePercent") or {}).get("raw")
            if chg_raw is not None:
                row["chg1dPct"] = float(chg_raw) * 100.0
            if pr.get("shortName"):
                row["name"] = pr["shortName"]
            if pr.get("exchangeName"):
                row["exchange"] = pr["exchangeName"]

            mc = (pr.get("marketCap") or {}).get("raw")
            ev = (ks.get("enterpriseValue") or {}).get("raw")
            rev = (fd.get("totalRevenue") or {}).get("raw")
            rg = (fd.get("revenueGrowth") or {}).get("raw")
            cash = (fd.get("totalCash") or {}).get("raw")
            if mc is not None:
                row["marketCap"] = float(mc)
            if ev is not None:
                row["enterpriseValue"] = float(ev)
            if rev is not None:
                row["totalRevenue"] = float(rev)
            if rg is not None:
                row["revenueGrowthPct"] = float(rg) * 100.0
            if cash is not None:
                row["totalCash"] = float(cash)
            if row["enterpriseValue"] is not None and row["totalRevenue"] is not None and row["totalRevenue"] > 0:
                row["evSales"] = row["enterpriseValue"] / row["totalRevenue"]
        except Exception:
            pass

    return row


def fetch_pqc_equities_live(force: bool = True) -> dict:
    """Fetch live PQC & Quantum equity metrics for all configured US-listed names."""
    opener, crumb = _get_yahoo_opener_and_crumb()
    if not crumb:
        time.sleep(0.5)
        opener, crumb = _get_yahoo_opener_and_crumb()

    with ThreadPoolExecutor(max_workers=5) as ex:
        items = list(ex.map(lambda m: _fetch_single_pqc_equity(m, opener, crumb), PQC_EQUITY_UNIVERSE))

    ok_count = sum(1 for it in items if it.get("price") is not None)
    fund_count = sum(1 for it in items if it.get("marketCap") is not None)
    return {
        "status": "ok" if ok_count > 0 else "error",
        "source": "Yahoo Finance (Live)",
        "hkt_time": hkt_now_str(),
        "fetched_at": int(time.time()),
        "count": len(items),
        "ok_count": ok_count,
        "fundamentals_count": fund_count,
        "crumb_ready": bool(crumb),
        "items": items,
    }


if __name__ == "__main__":
    res = fetch_pqc_equities_live(force=True)
    print(
        f"[PQC Equities] ok={res['ok_count']}/{res['count']} "
        f"fundamentals={res['fundamentals_count']} crumb={res['crumb_ready']}"
    )
