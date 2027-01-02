#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""游资六式胜率回测（与实盘同一套判定代码）。

设计要点（防偏差）：
  · 信号判定直接 import trade_sim.buy_setup / _intraday_track，与实盘完全同源；
  · 股票池逐日取自 archive.json 当日「核心层 ∪ 人气层 ∪ 涨停池」（point-in-time，
    不用今日热榜反选历史股，避免选股前视偏差）；
  · 分时按 --step 分钟一轮重建快照（默认 3，与实盘全量抓取同频），信号只用到当时为止的数据；
  · MA10 / ATR 只用回测日之前已收盘的日K；昨收用分时接口自带的真实 prec；
  · 买入按信号后下一分钟价 + 0.15% 滑点；该分钟已涨停则按买不到处理；
  · T+1：买入当日不可卖；卖出按初始止损 / 保本(+1R) / 分批(+1.5R 卖半) /
    棘轮(高点-0.75R) / 时间止损(3日亏损/5日) 分钟级回放；跌停封死按卖不出排队；
  · 费用与实盘一致：佣金万1免五、过户费万0.1、印花税万5(卖)、滑点0.15%/边。

数据限制（报告中如实披露）：
  · 腾讯历史分时接口只返回最近 5 个交易日 → 首跑样本窗口小；脚本把分时/日K缓存到
    bt_data/，每日跑一次即可滚动积累到 60 个交易日（≈3 个月，--update-only 只抓数据不回测）；
    缓存只保留最近 60 个交易日（≈3 个月），更早日期循环删除，控制缓存体积；
  · 历史主力净入/人气榜名次无法重建 → 实盘的资金/热度过滤未纳入（回测口径比实盘宽松，
    胜率应视为该买点的「上限估计」）；
  · 06 尾盘突袭的「板块走强」用同主线股票池同时刻平均涨幅 >0.5% 代理；
  · 情绪档位按归档 kp 简化映射（强/中性/弱），不含新闻/外盘项。

用法：
  python3 backtest_setups.py                # 抓数据 + 回测 + 出报告
  python3 backtest_setups.py --step 1       # 分钟级全回放（信号更多，敏感性对照）
  python3 backtest_setups.py --update-only  # 只积累数据（可挂每日工作流）
"""
import argparse
import csv
import json
import math
import os
import sys
from concurrent.futures import ThreadPoolExecutor

import requests

import trade_sim as ts

BT_DIR = "bt_data"
KEEP_DAYS = 60  # 分时缓存只保留最近 N 个交易日（≈3 个月；与 archive 归档 60 日同步，够做档位校准）
OFFLINE = False
UA = {"User-Agent": "Mozilla/5.0", "Referer": "https://gu.qq.com/"}
SLIP = ts.SLIP
ENTRY_WINDOWS = ((938, 1130), (1300, 1457))   # 与 trade_sim.ENTRY_START=938 同源
Z = 1.96  # Wilson 95%


# ---------- 数据 ----------

def _get_json(url, timeout=15):
    r = requests.get(url, headers=UA, timeout=timeout)
    r.raise_for_status()
    return r.json()


def trim_minutes(cache, keep=KEEP_DAYS):
    """只保留最近 keep 个交易日（date 为 YYYYMMDD，字符串序即时间序）。"""
    if len(cache) > keep:
        for d in sorted(cache)[:-keep]:
            cache.pop(d, None)
    return cache


def fetch_minutes(code):
    """腾讯历史分时（最近 5 个交易日）。返回 {date: {"prec":float,"mins":[[hm,px,cv_lots,ca_yuan],...]}}，
    与本地缓存合并后只保留最近 KEEP_DAYS 个交易日（滚动替换）。"""
    sym = ts._sym(code)
    path = os.path.join(BT_DIR, "min_%s.json" % code)
    cache = {}
    if os.path.exists(path):
        try:
            cache = json.load(open(path)).get("days") or {}
        except Exception:
            cache = {}
    try:
        j = _get_json("https://web.ifzq.gtimg.cn/appstock/app/day/query?code=" + sym)
        days = j.get("data", {}).get(sym, {}).get("data") or []
        for d in days:
            dt = str(d.get("date") or "")
            rows = d.get("data") or []
            if not dt or not rows:
                continue
            mins = []
            for s in rows:
                p = s.split()
                if len(p) >= 4:
                    try:
                        mins.append([int(p[0]), float(p[1]), float(p[2]), float(p[3])])
                    except ValueError:
                        continue
            if mins:
                cache[dt] = {"prec": float(d.get("prec") or 0), "mins": mins}
    except Exception as e:
        print("  [warn] 分时 %s: %s" % (code, e))
    if cache:
        cache = trim_minutes(cache)
        os.makedirs(BT_DIR, exist_ok=True)
        json.dump({"code": code, "days": cache}, open(path, "w"))
    return cache


def fetch_kline(code, need=160):
    """腾讯前复权日K（与 trade_sim 同源接口），含成交量(手)。缓存当日复用。"""
    sym = ts._sym(code)
    path = os.path.join(BT_DIR, "kline_%s.json" % code)
    today = ts.now_bj().strftime("%Y%m%d")
    if os.path.exists(path):
        try:
            c = json.load(open(path))
            if c.get("day") == today and c.get("bars"):
                return c["bars"]
        except Exception:
            pass
    bars = []
    try:
        j = _get_json("https://proxy.finance.qq.com/ifzqgtimg/appstock/app/newfqkline/get"
                     "?param=%s,day,,,%d,qfq" % (sym, need))
        node = j["data"][sym]
        for x in (node.get("qfqday") or node.get("day") or []):
            if len(x) >= 6:
                try:
                    bars.append({"d": x[0].replace("-", ""), "o": float(x[1]), "c": float(x[2]),
                                 "h": float(x[3]), "l": float(x[4]), "v": float(x[5])})
                except (TypeError, ValueError):
                    continue
    except Exception as e:
        print("  [warn] 日K %s: %s" % (code, e))
    if bars:
        os.makedirs(BT_DIR, exist_ok=True)
        json.dump({"code": code, "day": today, "bars": bars}, open(path, "w"))
    return bars


def build_pool(archive):
    """逐日股票池（point-in-time）：核心层(t[8]) ∪ 人气层(t[10]) ∪ 涨停池(zt_codes)。
    返回 (all_codes, per_day{date:{code:{name,theme,layer}}}, names)。"""
    per_day, names = {}, {}
    for date in sorted(archive.keys()):
        d = archive[date] or {}
        pool = {}
        for t in (d.get("th") or []):
            theme = str(t[0]) if t else ""
            for idx, layer in ((8, 0), (10, 1)):
                if len(t) > idx and isinstance(t[idx], list):
                    for r in t[idx]:
                        if len(r) > 6 and r[6]:
                            c = str(r[6])
                            names[c] = str(r[0])
                            if c not in pool or layer < pool[c]["layer"]:
                                pool[c] = {"name": str(r[0]), "theme": theme, "layer": layer}
        for c in (d.get("zt_codes") or []):
            c = str(c)
            if c not in pool:
                pool[c] = {"name": names.get(c, c), "theme": "", "layer": 0}  # 涨停基因=核心层
        per_day[date] = {c: v for c, v in pool.items() if c[:2] in ("60", "00", "30")}
    all_codes = sorted({c for p in per_day.values() for c in p})
    return all_codes, per_day, names


def regime_of_day(d):
    """按归档 kp 简化情绪映射（不含新闻/外盘，报告已披露）。"""
    kp = (d or {}).get("kp") or {}
    zt = int(kp.get("zt") or 0)
    dt = int(kp.get("dt") or 0)
    zb = int(kp.get("zb") or 0)
    zbl = zb / max(zt + zb, 1) * 100
    if zt < 35 or zbl >= 35 or dt >= 42:
        return "弱"
    if zt >= 60 and zbl < 25:
        return "强"
    return "中性"


# ---------- 指标（只用回测日之前的日K，防前视） ----------

def bars_before(bars, date):
    return [b for b in bars if b["d"] < date]


def ma10_on(bars, date, px):
    prev = bars_before(bars, date)
    if len(prev) < 9 or px <= 0:
        return None
    return (sum(b["c"] for b in prev[-9:]) + px) / 10


def atr_R_on(bars, date, px, code):
    prev = bars_before(bars, date)
    if len(prev) < ts.ATR_N + 1 or px <= 0:
        return 0.05 if code[:2] in ("60", "00") else 0.075
    trs = []
    for i in range(1, len(prev)):
        h, l, pc = prev[i]["h"], prev[i]["l"], prev[i - 1]["c"]
        trs.append(max(h - l, abs(h - pc), abs(l - pc)))
    atr = sum(trs[-ts.ATR_N:]) / ts.ATR_N
    r = ts.ATR_MULT * atr / px
    lo, hi = (ts.ATR_STOP_MIN_20CM, ts.ATR_STOP_MAX_20CM) if code.startswith("30") \
        else (ts.ATR_STOP_MIN, ts.ATR_STOP_MAX)
    return round(min(max(r, lo), hi), 4)


def avg_vol_per_min(bars, date):
    """近5个交易日平均每分钟成交量(手)，用于重建量比。"""
    prev = bars_before(bars, date)[-5:]
    if not prev:
        return None
    return sum(b["v"] for b in prev) / len(prev) / 240.0


def elapsed_min(hm):
    h, m = hm // 100, hm % 100
    if hm <= 1130:
        return max(1, (h - 9) * 60 + m - 30)
    return 120 + max(0, (h - 13) * 60 + m)


def in_window(hm):
    return any(a <= hm <= b for a, b in ENTRY_WINDOWS)


def limit_prices(code, prev):
    ratio = 1.2 if code.startswith("30") else 1.1
    return round(prev * ratio, 2), round(prev * (2 - ratio), 2)


# ---------- 信号回放 ----------

# ---------- T+1 卖出回放 ----------

def buy_fee(amt):
    return amt * (ts.FEE_COMM_RATE + ts.FEE_TRANSFER)


def sell_fee(amt):
    return amt * (ts.FEE_COMM_RATE + ts.FEE_TRANSFER + ts.FEE_STAMP)


def simulate_exit(trade, days, bars, dates):
    """买入次日起分钟级回放卖出。返回更新后的 trade（含平仓信息或盯市标记）。"""
    buy, R = trade["buy_px"], trade["R"]
    stop = buy * (1 - R)
    peak = buy
    # 买入当日（买入分钟之后）的日内高点计入浮盈跟踪，与实盘一致
    bday = days.get(trade["date"])
    if bday:
        for hm0, px0, _cv, _ca in bday["mins"]:
            if hm0 >= trade["buy_hm"]:
                peak = max(peak, px0)
    shares = 10000.0 / buy                      # 每笔按 1 万元名义本金归一
    realized = 0.0                            # 已卖出净回款（扣费）
    sold_shares = 0.0
    half_done = False
    cost = 10000.0 + buy_fee(10000.0)
    di = dates.index(trade["date"])
    status, reason, sell_date, sell_hm, sell_px = "open", "", "", 0, 0.0
    for j in range(di + 1, len(dates)):
        d = dates[j]
        day = days.get(d)
        if not day:
            continue
        hold_days = j - di
        prev = day["prec"]
        lu, ld = limit_prices(trade["code"], prev)
        mins = day["mins"]
        for k, (hm, px, cv, ca) in enumerate(mins):
            if hm < 930:
                continue
            peak = max(peak, px)
            # 止损线上移：保本 +BREAKEVEN_R×R / 棘轮 +RATCHET_R×R（只上移不下移；与实盘 effective_stop 同源）
            if peak >= buy * (1 + ts.BREAKEVEN_R * R):
                stop = max(stop, buy * (1 + ts.BE_COST))
            if peak >= buy * (1 + ts.RATCHET_R * R):
                stop = max(stop, peak - ts.RATCHET_GIVEBACK_R * R * buy)
                if not half_done:
                    half = shares / 2
                    realized += half * px * (1 - SLIP) - sell_fee(half * px * (1 - SLIP))
                    sold_shares += half
                    half_done = True
            exit_now, why = False, ""
            if px <= stop:
                exit_now, why = True, "止损/移动止盈触发"
            elif hold_days >= ts.MAX_HOLD_DAYS and hm >= 1430:
                exit_now, why = True, "时间止损(满5交易日)"
            elif hold_days >= ts.MAX_HOLD_DAYS_LOSS and hm >= 1430:
                ma = ma10_on(bars, d, px)
                if px < buy and ma is not None and px < ma:
                    exit_now, why = True, "时间止损(3日亏损且破10日线)"
            if not exit_now:
                continue
            if px <= ld * 1.001:                # 跌停封死卖不出，排队等打开
                continue
            sp = px * (1 - SLIP)
            left = shares - sold_shares
            realized += left * sp - sell_fee(left * sp)
            sold_shares = shares
            status, reason = "closed", why
            sell_date, sell_hm, sell_px = d, hm, round(sp, 3)
            break
        if status == "closed":
            break
    left = shares - sold_shares
    if status == "closed":
        pnl = realized - cost
    else:
        last_day = days.get(dates[-1])
        mp = last_day["mins"][-1][1] if last_day else buy
        pnl = realized + left * mp - cost     # 未平仓按最新分钟价盯市（不计卖出费用）
        reason = "未平仓(数据窗口截止,盯市)"
        sell_px = mp
    trade.update({"status": status, "reason": reason, "sell_date": sell_date,
                  "sell_hm": sell_hm, "sell_px": round(sell_px, 3),
                  "pnl_amt": round(pnl, 2), "pnl_pct": round(pnl / cost * 100, 2),
                  "hold_days": (dates.index(sell_date) - di) if sell_date else (len(dates) - 1 - di)})
    return trade


# ---------- 统计 ----------

def wilson(win, n):
    if n == 0:
        return (0.0, 0.0)
    p = win / n
    den = 1 + Z * Z / n
    mid = (p + Z * Z / (2 * n)) / den
    half = Z * math.sqrt(p * (1 - p) / n + Z * Z / (4 * n * n)) / den
    return (max(0.0, mid - half) * 100, min(1.0, mid + half) * 100)


def stat_group(trades):
    closed = [t for t in trades if t["status"] == "closed"]
    n = len(closed)
    wins = [t for t in closed if t["pnl_amt"] > 0]
    losses = [t for t in closed if t["pnl_amt"] <= 0]
    aw = sum(t["pnl_pct"] for t in wins) / len(wins) if wins else 0.0
    al = sum(t["pnl_pct"] for t in losses) / len(losses) if losses else 0.0
    lo, hi = wilson(len(wins), n)
    return {"n": len(trades), "closed": n, "open": len(trades) - n,
            "win": len(wins), "win_rate": len(wins) / n * 100 if n else 0.0,
            "ci": (lo, hi), "avg_win": aw, "avg_loss": al,
            "pl_ratio": (aw / abs(al)) if al else None,
            "expectancy": sum(t["pnl_pct"] for t in closed) / n if n else 0.0,
            "total_pnl": sum(t["pnl_amt"] for t in trades)}


def fmt_row(label, s):
    pl = "%.2f" % s["pl_ratio"] if s["pl_ratio"] else "—"
    return "| %s | %d | %d | %d | %.1f%% (%.0f–%.0f%%) | %+.2f%% | %.2f%% | %s | %+.2f%% |" % (
        label, s["n"], s["closed"], s["win"], s["win_rate"], s["ci"][0], s["ci"][1],
        s["avg_win"], s["avg_loss"], pl, s["expectancy"])


HEADER = "| 分组 | 信号数 | 已平仓 | 盈利笔 | 胜率(95%CI) | 平均盈利 | 平均亏损 | 盈亏比 | 单笔期望 |\n" \
         "|---|---|---|---|---|---|---|---|---|"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--step", type=int, default=3, help="快照回放间隔分钟（默认3，与实盘全量同频）")
    ap.add_argument("--update-only", action="store_true", help="只抓数据积累样本，不回测")
    ap.add_argument("--max-codes", type=int, default=400)
    ap.add_argument("--offline", action="store_true", help="只用本地缓存数据，不请求网络")
    args = ap.parse_args()
    global OFFLINE
    OFFLINE = args.offline

    archive = json.load(open("archive.json"))
    codes, per_day, names = build_pool(archive)
    codes = codes[:args.max_codes]
    print("股票池 %d 只（逐日核心层∪人气层∪涨停池），归档 %d 天" % (len(codes), len(per_day)))

    print("抓取分时/日K（并发4，缓存到 %s/）..." % BT_DIR)
    minutes, klines = {}, {}

    def work(c):
        return c, fetch_minutes(c), fetch_kline(c)

    with ThreadPoolExecutor(max_workers=4) as ex:
        for c, m, k in ex.map(work, codes):
            minutes[c], klines[c] = m, k
    have = sorted({d for m in minutes.values() for d in m})
    print("分时覆盖交易日:", have)
    if args.update_only:
        print("仅积累数据完成。")
        return
    dates = [d for d in have if d in per_day]
    if len(dates) < 2:
        print("可回测交易日不足（需要至少2天分时），请先积累数据。")
        return

    trades, skips = [], []
    for date in dates:
        pool_day = per_day[date]
        regime = regime_of_day(archive.get(date))
        # 同主线同时刻平均涨幅（06 尾盘突袭「板块走强」代理）：按主题×分钟预计算一次
        day_minutes = {c: minutes[c].get(date) for c in pool_day if minutes[c].get(date)}
        theme_series = {}
        for c, day in day_minutes.items():
            th = pool_day[c].get("theme") or ""
            if not th or day["prec"] <= 0:
                continue
            arr = theme_series.setdefault(th, {})
            for hm, px, cv, ca in day["mins"]:
                arr.setdefault(hm, []).append((px / day["prec"] - 1) * 100)
        theme_avg = {th: {hm: sum(v) / len(v) for hm, v in arr.items()}
                     for th, arr in theme_series.items()}
        for c in sorted(day_minutes):
            day = day_minutes[c]
            bars = klines.get(c) or []
            px_map = theme_avg.get(pool_day[c].get("theme") or "", {})
            sig = replay_signals_peers(c, date, day, bars, pool_day, px_map, args.step)
            if not sig:
                continue
            if sig.get("skip"):
                skips.append((date, c, sig["skip"]))
                continue
            sig["regime"] = regime
            trades.append(sig)
        print("  %s 情绪[%s] 候选%d只 → 累计信号%d" % (date, regime, len(day_minutes), len(trades)))

    # 卖出回放
    for t in trades:
        simulate_exit(t, minutes[t["code"]], klines.get(t["code"]) or [], dates)

    # 统计
    by_setup, by_n, by_reg = {}, {}, {}
    for t in trades:
        for s in t["setups"]:
            by_setup.setdefault(s, []).append(t)
        k = "%d式共振" % len(t["setups"]) if len(t["setups"]) < 3 else "3式及以上"
        by_n.setdefault(k, []).append(t)
        by_reg.setdefault(t["regime"], []).append(t)

    lines = []
    lines.append("# 游资六式胜率回测报告")
    lines.append("")
    lines.append("- 生成时间：%s（北京时间）" % ts.now_bj().strftime("%Y-%m-%d %H:%M"))
    lines.append("- 信号判定：与实盘同源（trade_sim.buy_setup / _intraday_track），快照回放间隔 %d 分钟" % args.step)
    lines.append("- 回测窗口：%s ～ %s（共 %d 个交易日；缓存滚动保留最近 %d 个交易日）" % (dates[0], dates[-1], len(dates), KEEP_DAYS))
    lines.append("- 股票池：逐日 archive 核心层∪人气层∪涨停池（point-in-time，共 %d 只去重）" % len(codes))
    lines.append("- 成交假设：信号后下一分钟价+0.15%%滑点买入；涨停买不到跳过 %d 笔；T+1 卖出；跌停封死排队" % len(skips))
    lines.append("- 费用：佣金万1免五 + 过户费万0.1 + 印花税万5(卖) + 滑点0.15%/边；每笔按1万元名义本金归一")
    lines.append("- 仓位/风控：ATR(14)动态止损（主板4–9%/20cm5–12%），+1R保本、+1.5R卖半+棘轮(高点-0.75R)、3/5日时间止损")
    lines.append("")
    lines.append("## 总体")
    lines.append("")
    lines.append(HEADER)
    lines.append(fmt_row("全部买点", stat_group(trades)))
    lines.append("")
    lines.append("## 分买点（一笔多式会分别计入各式）")
    lines.append("")
    lines.append(HEADER)
    for s in ("竞价抢筹", "弱转强", "均线承接", "横盘蓄势", "二次突破", "尾盘突袭"):
        if by_setup.get(s):
            lines.append(fmt_row(s, stat_group(by_setup[s])))
    lines.append("")
    lines.append("## 按共振式数（检验「多式加仓」是否成立）")
    lines.append("")
    lines.append(HEADER)
    for k in ("1式共振", "2式共振", "3式及以上"):
        if by_n.get(k):
            lines.append(fmt_row(k, stat_group(by_n[k])))
    lines.append("")
    lines.append("## 按开仓日情绪档位（简化映射）")
    lines.append("")
    lines.append(HEADER)
    for k in ("强", "中性", "弱"):
        if by_reg.get(k):
            lines.append(fmt_row(k, stat_group(by_reg[k])))
    lines.append("")
    lines.append("## 口径与局限（必读）")
    lines.append("")
    lines.append("1. **样本量小**：首跑仅最近5个交易日分时，胜率置信区间宽，只做方向参考，不做参数定论；每日运行本脚本可滚动积累，bt_data/ 缓存只保留最近 %d 个交易日（更早日期循环替换）。" % KEEP_DAYS)
    lines.append("2. **未含资金/热度过滤**：历史主力净入与人气榜名次无法重建，实盘「主力净入≥500万/热榜加分」等过滤未纳入 → 本回测胜率是该买点的上限估计，实盘通常更高或更低取决于过滤有效性。")
    lines.append("3. **06 尾盘突袭**的板块走强用同主线股票池同时刻平均涨幅>0.5%代理；情绪档位为 kp 简化映射（不含新闻/外盘）。")
    lines.append("4. 日K为前复权，若窗口内除权除息，MA10/ATR 与真实分时价存在口径差（30日窗口内概率低）。")
    lines.append("5. 未平仓笔按窗口末分钟价盯市计入总盈亏，但**不计入胜率**（胜率只统计已平仓）。")
    lines.append("6. 本回测统计单笔收益，不模拟账户级复利/仓位竞争；与模拟盘权益曲线不可直接对比。")
    lines.append("")
    report = "\n".join(lines)
    open("六式胜率回测报告.md", "w").write(report)

    with open("回测交易明细.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["买入日", "代码", "名称", "主线", "买点", "式数", "情绪", "信号时间", "买入时间",
                    "买入价", "止损距离R", "卖出日", "卖出时间", "卖出价", "持有交易日",
                    "盈亏(元/万元本金)", "盈亏%", "状态", "原因"])
        for t in sorted(trades, key=lambda x: (x["date"], x["code"])):
            w.writerow([t["date"], t["code"], t["name"], t["theme"], "/".join(t["setups"]),
                        len(t["setups"]), t["regime"], t["sig_hm"], t["buy_hm"], t["buy_px"],
                        "%.2f%%" % (t["R"] * 100), t.get("sell_date", ""), t.get("sell_hm", ""),
                        t.get("sell_px", ""), t.get("hold_days", ""), t["pnl_amt"], t["pnl_pct"],
                        t["status"], t["reason"]])
    print(report)
    print("\n报告已写入 六式胜率回测报告.md / 回测交易明细.csv（信号 %d 笔，涨停买不到跳过 %d 笔）" % (len(trades), len(skips)))


def replay_signals_peers(code, date, day, bars, pool_day, px_map, step):
    """replay_signals 的包装：把按分钟索引的同主题平均涨幅传入 sector_up 判定。"""
    mins, prev = day["mins"], day["prec"]
    if prev <= 0 or len(mins) < 10:
        return None
    info = pool_day.get(code) or {}
    layer, theme = info.get("layer", 2), info.get("theme") or ""
    lu, ld = limit_prices(code, prev)
    op = mins[0][1]
    vpm = avg_vol_per_min(bars, date)
    st = {}
    hi = lo = mins[0][1]
    n = len(mins)
    # 14:30 基准（全量分钟定位，避免 step 跳采漏掉基准点）：与 trade_sim.minute_buy_setup 同源
    tail_base = None
    for (mhm, mpx, mcv, mca) in mins:
        if mhm >= 1430:
            tail_base = (mpx, mca / (mcv * 100) if mcv > 0 else 0, mca)
            break
    ts_layer = {0: "核心", 1: "人气", 2: "涨幅", 3: "资金"}.get(layer, "涨幅")
    for i in range(0, n, step):
        hm, px, cv, ca = mins[i]
        if hm < 930 or hm > 1500:
            continue
        hi, lo = max(hi, px), min(lo, px)
        vwap = ca / (cv * 100) if cv > 0 else 0
        vr = cv / (vpm * elapsed_min(hm)) if vpm else 0
        chg = (px / prev - 1) * 100
        q = {"price": px, "open": op, "high": hi, "low": lo, "prev": prev,
             "vwap": vwap, "vol_ratio": round(vr, 2), "amount": round(ca / 1e4, 1), "chg": chg}
        ps = ts._intraday_track(st, code, q, date, hm)
        if hm > 1430 and tail_base:
            bpx, bvwap, bca = tail_base
            ps["tail"] = {
                "chg30": round((px / bpx - 1) * 100, 2) if bpx > 0 else 0.0,
                "share30": round((ca - bca) / ca * 100, 1) if ca > 0 else 0.0,
                "vwap_up": round((vwap - bvwap) / bvwap * 100, 3) if bvwap > 0 else 0.0,
            }
        sector_up = hm >= 1430 and px_map.get(hm, 0) > 0.5
        setups = ts.buy_setup({"layer_order": layer, "layer": ts_layer}, q, hm, ps, sector_up)
        if not setups or not in_window(hm) or any(s in ts.PROMPT_ONLY_SETUPS for s in setups):
            continue
        is_bk = any(s in ts.BREAKOUT_SETUPS for s in setups)
        cap = (7.0 if is_bk else 5.0) if not code.startswith("30") else (12.0 if is_bk else 10.0)
        if chg < 0.8 or chg > cap or px >= lu * 0.996 or q["amount"] < ts.amt_floor(hm):
            continue
        ma = ma10_on(bars, date, px)
        if ma is not None and px <= ma:
            continue
        if i + 1 >= n:
            continue
        nhm, npx = mins[i + 1][0], mins[i + 1][1]
        if npx >= lu * 0.999:
            return {"skip": "涨停买不到", "hm": hm, "setups": setups}
        buy = round(npx * (1 + SLIP), 3)
        if buy >= lu:
            return {"skip": "滑点后触涨停", "hm": hm, "setups": setups}
        return {"date": date, "code": code, "name": info.get("name", code), "theme": theme,
                "setups": setups, "sig_hm": hm, "buy_hm": nhm, "buy_px": buy,
                "R": atr_R_on(bars, date, buy, code), "prev": prev, "lu": lu, "ld": ld}
    return None


if __name__ == "__main__":
    main()
