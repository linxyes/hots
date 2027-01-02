#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""低位补涨龙（同题材成分内版）历史回测。

与 trade_sim.dip_laggard_notify 同源口径：
  ① 主线连续 ≥ DIP_THEME_DAYS 日（逐日 archive["th"][0][0] 重建，point-in-time）
  ② 同题材成分内：当日涨幅 ≥ DIP_MIN_CHG、非涨停、成交额 ≥ DIP_MIN_AMT
  ③ 60 日区间位置 ≤ DIP_LOW_POS 且距 60 日高点回撤 ≥ DIP_MIN_DD（只用信号日之前收盘的日K）

数据可得性说明：
  · 与竞价弱转强不同，本策略不需要 9:20–9:25 集合竞价明细，日K即可重建全部核心条件和后验收益；
  · 唯一缺失项为「主力净入 > 0」（历史无法重建），故本回测胜率是放宽资金过滤后的上限估计；
  · 成交额由日K「均价×成交量×100」近似；主线连续性受 archive 归档天数限制（当前 6 日，滚存 60 日）。

用法：python3 backtest_dip_laggard.py [--offline]
"""
import argparse
import json
import math
import os
from concurrent.futures import ThreadPoolExecutor

import backtest_setups as bt
import trade_sim as ts

BT_DIR = bt.BT_DIR
LEDGER = "dip_signal_ledger.json"   # 前向信号台账：每日累积信号并回填后验收益，随归档滚存出统计


def theme_streak_of(archive, date):
    """与 trade_sim.theme_streak 一致：主线在归档里连续出现天数（含 date）。"""
    keys = sorted((k for k in archive if len(k) == 8 and k.isdigit() and k <= date), reverse=True)
    if not keys:
        return "", 0
    first = (archive.get(keys[0]) or {}).get("th") or []
    if not first or not first[0]:
        return "", 0
    name = str(first[0][0])
    n = 0
    for k in keys[:8]:
        a = (archive.get(k) or {}).get("th") or []
        if a and str(a[0][0]) == name:
            n += 1
        else:
            break
    return name, n


def day_components(archive, date):
    """当日题材成分（核心层 idx8 ∪ 人气层 idx10 ∪ 资金榜 fn），与盘中候选池同向。"""
    d = archive.get(date) or {}
    out = {}
    for t in (d.get("th") or []):
        theme = str(t[0]) if t else ""
        for idx, layer in ((8, 0), (10, 1)):
            if len(t) > idx and isinstance(t[idx], list):
                for r in t[idx]:
                    if len(r) > 6 and r[6]:
                        c = str(r[6])
                        if c[:2] in ("60", "00", "30") and c not in out:
                            out[c] = {"name": str(r[0]), "theme": theme, "layer": layer}
    for r in (d.get("fn") or []):
        if len(r) > 8 and str(r[8])[:2] in ("60", "00", "30"):
            c = str(r[8])
            th = str(r[9]) if len(r) > 9 else ""
            if c not in out:
                out[c] = {"name": str(r[0]), "theme": th, "layer": 3}
    return out


def day_bar(bars, date):
    for b in bars:
        if b["d"].replace("-", "") == date:
            return b
    return None


def fwd_returns(bars, date, entry_px):
    """信号日之后 T+1/T+3/T+5 的收益（最高、收盘）与最大回撤，只用未来日K。"""
    fut = [b for b in bars if b["d"].replace("-", "") > date][:5]
    if not fut or entry_px <= 0:
        return None
    r = {"d1_c": (fut[0]["c"] / entry_px - 1) * 100,
         "d1_h": (fut[0]["h"] / entry_px - 1) * 100,
         "max_h": (max(b["h"] for b in fut) / entry_px - 1) * 100,
         "max_dd": (min(b["l"] for b in fut) / entry_px - 1) * 100,
         "n": len(fut)}
    if len(fut) >= 3:
        r["d3_c"] = (fut[2]["c"] / entry_px - 1) * 100
    if len(fut) >= 5:
        r["d5_c"] = (fut[4]["c"] / entry_px - 1) * 100
    return r


def summarize(rows, key):
    v = [r[key] for r in rows if r.get(key) is not None]
    if not v:
        return "—"
    win = sum(1 for x in v if x > 0)
    return "%d笔 均值%+.2f%% 胜率%.0f%%" % (len(v), sum(v) / len(v), 100.0 * win / len(v))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--offline", action="store_true")
    args = ap.parse_args()
    bt.OFFLINE = args.offline

    archive = json.load(open("archive.json"))
    dates = sorted(archive)
    all_codes, _, _ = bt.build_pool(archive)
    comp = {}
    for d in dates:
        for c in day_components(archive, d):
            all_codes.append(c)
    codes = sorted(set(all_codes))
    print("成分池 %d 只，归档 %s ～ %s" % (len(codes), dates[0], dates[-1]))

    klines = {}

    def work(c):
        return c, bt.fetch_kline(c)

    with ThreadPoolExecutor(max_workers=4) as ex:
        for c, k in ex.map(work, codes):
            klines[c] = k

    signals, baselines = [], []
    for date in dates:
        th, n = theme_streak_of(archive, date)
        if n < ts.DIP_THEME_DAYS:
            print("  %s 主线「%s」连续 %d 日 < %d，跳过" % (date, th, n, ts.DIP_THEME_DAYS))
            continue
        comp_day = day_components(archive, date)
        peers = [c for c, v in comp_day.items() if v["theme"] == th]
        print("  %s 主线「%s」连续 %d 日，同题材成分 %d 只" % (date, th, n, len(peers)))
        for c in peers:
            bars = klines.get(c) or []
            b = day_bar(bars, date)
            if not b or b["c"] <= 0 or b["v"] <= 0:
                continue
            prev = [x for x in bars if x["d"].replace("-", "") < date]
            if not prev:
                continue
            prec = prev[-1]["c"]
            chg = (b["c"] / prec - 1) * 100
            amt = (b["h"] + b["l"] + b["c"]) / 3.0 * b["v"] * 100 / 1e8  # 亿元
            lu = prec * (1.2 if c.startswith("30") else 1.1)
            win = prev[-60:]
            if len(win) < 30:
                continue
            lo = min(x["l"] for x in win)
            hi = max(x["h"] for x in win)
            pos = (b["c"] - lo) / (hi - lo) if hi > lo else 1.0
            dd = (hi - b["c"]) / hi * 100 if hi > 0 else 0.0
            rec = {"date": date, "code": c, "name": comp_day[c]["name"], "theme": th,
                   "streak": n, "chg": round(chg, 2), "amt": round(amt, 2),
                   "pos": round(pos * 100, 1), "dd": round(dd, 1)}
            f_close = fwd_returns(bars, date, b["c"])
            f_open = fwd_returns(bars, date, b["o"])
            if f_close:
                rec.update({"entry": "当日收盘", "px": b["c"], **f_close})
                baselines.append(rec)
            if f_open:
                r2 = dict(rec)
                r2.update({"entry": "次日开盘", "px": b["o"], **f_open})
                baselines.append(r2)
            if (chg >= ts.DIP_MIN_CHG and b["c"] < lu * 0.999
                    and amt >= ts.DIP_MIN_AMT / 1e4 and pos <= ts.DIP_LOW_POS
                    and dd >= ts.DIP_MIN_DD):
                # 信号与后验收益解耦：窗口末日尚无未来日K也要落台账，待后续交易日回填
                signals.append({**rec, "entry": "当日收盘", "px": b["c"], **(f_close or {})})
                signals.append({**rec, "entry": "次日开盘", "px": b["o"], **(f_open or {})})

    lines = ["# 低位补涨龙（同题材成分内）历史回测报告", "",
             "- 窗口：%s ～ %s（归档 %d 日；受归档天数限制，主线连续≥%d日的可判日有限）" % (
                 dates[0], dates[-1], len(dates), ts.DIP_THEME_DAYS),
             "- 口径：同源阈值 涨幅≥%.1f%%、非涨停、成交额≥%.0f亿、60日位置≤%.0f%%、回撤≥%.0f%%" % (
                 ts.DIP_MIN_CHG, ts.DIP_MIN_AMT / 1e4, ts.DIP_LOW_POS * 100, ts.DIP_MIN_DD),
             "- 缺失过滤：历史主力净入无法重建（实盘要求 >0），故为放宽版的胜率上限估计",
             "- 成交额为日K均价×成交量近似；无 9:20–9:25 竞价依赖，日K可独立验证", "",
             "## 信号 vs 同题材成分基准", ""]
    for entry in ("当日收盘", "次日开盘"):
        sg = [r for r in signals if r["entry"] == entry]
        bs = [r for r in baselines if r["entry"] == entry]
        lines.append("### %s买入" % entry)
        lines.append("")
        lines.append("| 分组 | 笔数 | 次日收盘 | 3日收盘 | 5日收盘 | 5日最高 | 5日最大回撤 |")
        lines.append("|---|---|---|---|---|---|---|")
        for label, rows in (("补涨龙信号", sg), ("同题材成分基准", bs)):
            lines.append("| %s | %d | %s | %s | %s | %s | %s |" % (
                label, len(rows), summarize(rows, "d1_c"), summarize(rows, "d3_c"),
                summarize(rows, "d5_c"), summarize(rows, "max_h"), summarize(rows, "max_dd")))
        lines.append("")
    lines.append("## 信号明细")
    lines.append("")
    lines.append("| 日期 | 代码 | 名称 | 主线(连日) | 涨幅% | 成交额亿 | 60日位置% | 回撤% | 次日收盘% | 5日最高% |")
    lines.append("|---|---|---|---|---|---|---|---|---|---|")
    for r in sorted(signals, key=lambda x: (x["date"], x["code"])):
        if r["entry"] != "当日收盘":
            continue
        f1 = ("%+.2f" % r["d1_c"]) if r.get("d1_c") is not None else "—"
        fh = ("%+.2f" % r["max_h"]) if r.get("max_h") is not None else "—"
        lines.append("| %s | %s | %s | %s(%d) | %+.2f | %.2f | %.0f | %.0f | %s | %s |" % (
            r["date"], r["code"], r["name"], r["theme"], r["streak"], r["chg"],
            r["amt"], r["pos"], r["dd"], f1, fh))
    lines.append("")

    # 前向台账：把当日信号落盘，并对每条信号按已到位的未来日K回填收益（随交易日推进自然累积样本）
    ledger = json.load(open(LEDGER)) if os.path.exists(LEDGER) else {}
    for r in signals:
        if r["entry"] != "当日收盘":
            continue
        key = r["date"]
        item = {k: r[k] for k in ("date", "code", "name", "theme", "streak", "chg", "amt", "pos", "dd")}
        item["px"] = r["px"]
        item.setdefault("fwd", {})
        ledger.setdefault(key, {})
        ledger[key].setdefault(r["code"], item)
    for date, items in ledger.items():
        for code, item in items.items():
            bars = klines.get(code) or []
            f = fwd_returns(bars, date, item["px"])
            if f:
                item["fwd"] = f
    json.dump(ledger, open(LEDGER, "w"), ensure_ascii=False, indent=1)
    filled = [v for items in ledger.values() for v in items.values() if v.get("fwd")]
    lines.append("## 前向信号台账（%s，累计 %d 条，已回填 %d 条）" % (LEDGER,
                 sum(len(x) for x in ledger.values()), len(filled)))
    lines.append("")
    lines.append("| 信号日 | 代码 | 名称 | 主线 | 60日位置% | 回撤% | 次日收盘% | 3日收盘% | 5日最高% |")
    lines.append("|---|---|---|---|---|---|---|---|---|")
    for item in sorted((v for items in ledger.values() for v in items.values()),
                       key=lambda x: (x["date"], x["code"])):
        f = item.get("fwd") or {}
        g = lambda k: ("%+.2f" % f[k]) if f.get(k) is not None else "—"
        lines.append("| %s | %s | %s | %s | %.0f | %.0f | %s | %s | %s |" % (
            item["date"], item["code"], item["name"], item["theme"],
            item["pos"], item["dd"], g("d1_c"), g("d3_c"), g("max_h")))
    lines.append("")

    report = "\n".join(lines)
    open("低位补涨龙回测报告.md", "w").write(report)
    print(report)
    print("\n报告已写入 低位补涨龙回测报告.md / %s" % LEDGER)


if __name__ == "__main__":
    main()
