#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""10 万模拟盘 v2：对齐《小林交易执行手册》V1.1 的 A 股 T+1 交易引擎。

每轮由 GitHub Actions 在交易时段调用：
  1. 读取 market_latest.json（主线/情绪/涨停跌停/资金透视）与 archive.json（历史快照）
  2. 主动查询腾讯实时行情、新浪主力资金、开盘啦情绪、东财快讯、隔夜外盘、腾讯日K(MA10)
  3. 先处理持仓卖出（低开/止损/分批止盈/移动止盈/主线退潮/时间止损），形成闭环
  4. 再按严格条件决定是否开新仓：
       · 单笔风险 2% 反推仓位（主板 5% 止损 → 40%、创业板 7.5% 止损 → 26.7%），单票 ≤50%，
         总仓 ≤ 情绪档位上限（强 100% / 中性 80% / 弱 50%）
       · 情绪/趋势/赚钱效应只做「降杠杆系数」不禁止开仓（仅账户极端回撤熔断）
       · 涨幅额度 ≤ 涨停幅度 1/2、连板过滤、板块可买池前 3、同主线只做一只（含重叠主线不叠加）
       · 止盈/回撤阈值按止损距离 R 等比缩放（主板 +4% 减半，创业板 +6% 减半）
  5. 持久化 trade_state.json（自动备份 .bak）供前端展示
"""
import json
import os
import re
import shutil
import sys
from datetime import datetime, timedelta, timezone

import requests

import fetch_market as fm

TZ = timezone(timedelta(hours=8))
INIT_CAPITAL = 100000.0
STATE_PATH = "trade_state.json"
STATE_VER = 3

# ---- 成本：佣金万 1（无最低 5 元）；过户费万 0.1；印花税万 5（卖出）；滑点 0.15%/边 ----
FEE_COMM_RATE = 0.0001
FEE_MIN_COMM = 0.0
FEE_TRANSFER = 0.00001
FEE_STAMP = 0.0005
SLIP = 0.0015

# ---- 仓位与风控：单笔风险 2% 反推仓位，可满仓可空仓 ----
RISK_PER_TRADE = 0.02       # 单笔最大风险（成本价到止损价的亏损上限）
MAX_POS_PCT = 0.50          # 单票仓位上限
MAX_TOTAL_PCT = 1.00        # 总仓可满仓
MAX_POSITIONS = 4           # 最多同时持有
MAX_DAY_PICKS = 4
MAX_HOLD_DAYS = 5           # 时间止损：交易日
MAX_HOLD_DAYS_TREND = 10    # 趋势未破（站上 10 日线且浮盈）可延长持有
STOP_LOSS = -0.05           # 主板硬止损 -5%（创业板 20cm 见 stop_pct_for：-7.5%）
TRAIL_ON = 0.04             # 曾涨到 +4% 才启用回撤止盈
TRAIL_TIERS = ((0.15, 0.05), (0.08, 0.035), (0.04, 0.025))  # 最大浮盈 → 允许回撤
TAKE_HALF = 0.04            # 涨到 +4% 先卖一半落袋（3 分钟轮询防不住急跌）
GIVEBACK_PCT = 0.5          # 回吐掉峰值利润的 50% 就清剩余仓
STAGNANT_MIN = 45           # 见过 +4% 后在高位横 ≥45 交易分钟且走弱 → 离场
TRAIL_FLOOR = 0.01          # 回撤止盈价不得低于成本 +1%，否则不触发（交给趋势/止损）
STOP_COOLDOWN_DAYS = 3      # 止损后 3 个交易日冷却
MAX_DAILY_STOPS = 2         # 当日止损 2 次后降杠杆
DD_HALF = 0.05              # 账户回撤 5% 降杠杆
DD_HALT = 0.12              # 账户回撤 12% 熔断
OPEN_HINT_FROM = 930                 # 9:30–9:36 开盘观察期：只做机会提示、不自动开仓
ENTRY_START, ENTRY_END = 936, 1500   # 9:36 起才允许开仓（9:36–9:45 仍校验不破 9:25 竞价开盘价）；含 14:57–15:00 收盘集合竞价
AFTER_START, AFTER_END = 1505, 1530  # 盘后固定价格交易（15:05–15:30，按收盘价成交）
POST_CLOSE_START, POST_CLOSE_END = 1500, 1530  # 收盘后候选机会提示窗口（15:00–15:30，只提示不下单）
SNAP_MAX_AGE = 20           # 快照超过 20 分钟视为过期
TOPN_THEME = 3              # 板块可买池前 3
CHASE_RATIO = 0.5           # 追涨额度上限 = 当日涨停幅度 × 0.5（主板约 5%、创业板约 10%）

# ---- 开盘集合竞价（9:15–9:25）----
AUCTION_OPEN = 915                      # 9:15 起有竞价行情（9:15–9:20 可撤单，仅作行情接收下限）
AUCTION_START, AUCTION_END = 920, 925   # 9:20:00–9:24:59 不可撤单期：竞价数据才真实，核心判定窗口
AUCTION_ORDER_FROM = 922                # 9:22 起以涨停价申报打板（竞价阶段无价格笼子，越早挂排位越前）
PRICE_CAGE_FROM = 925                   # 9:25 后（含 9:25–9:30 暂存单）申报受 ±2% 价格笼子约束，涨停价报单无效
AUCTION_SLOTS = 2                       # 竞价打板最多 2 只
AUCTION_MIN_CHG = 2.0                   # 龙头竞价涨幅下限 %
AUCTION_BOARDS_MAX = 3                  # 竞价打板不做 4 板及以上
AUCTION_STOP_MAIN, AUCTION_STOP_20 = 0.08, 0.12   # 打板止损距离，仓位按 2% 风险反推
AUCTION_AUTO_ORDER = False               # False=9:20 有数据后只做「开盘机会提示」+ 隔夜止损判断，不自动申报/成交；True=9:22 起涨停价自动申报
ALL_CODES_CACHE = "all_codes.json"       # 全市场代码表缓存（腾讯排行接口分页，一日一次）
MKT_OPEN_END = 930                       # 9:25–9:30 撮合等待段（全市场开盘价快照取数窗口上界）

NEWS_POS = ("利好", "增持", "回购", "降准", "降息", "稳市", "支持", "获批", "超预期",
            "回暖", "净流入", "政策", "反弹", "提振", "签约", "中标")
NEWS_NEG = ("利空", "减持", "监管", "处罚", "风险", "下滑", "不及预期", "制裁",
            "退市", "亏损", "降温", "承压", "调查", "违约")

_MA_CACHE = {}


# ---------------- 基础工具 ----------------

def now_bj():
    return datetime.now(TZ)


def day_key(dt=None):
    return (dt or now_bj()).strftime("%Y%m%d")


def hhmm(dt=None):
    d = dt or now_bj()
    return d.hour * 100 + d.minute


def load_json(path, default):
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return default


def save_json(path, obj):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, separators=(",", ":"))
    try:
        if os.path.exists(path):
            shutil.copyfile(path, path + ".bak")
    except Exception:
        pass
    os.replace(tmp, path)


def push_alert(st, dt, kind, text, key):
    """盘中研判/机会提示留痕：同日同 key 同内容不重复写入，标注具体时间。"""
    key = day_key(dt) + ":" + key
    sigs = st.setdefault("alert_sig", {})
    if sigs.get(key) == text:
        return
    sigs[key] = text
    al = st.setdefault("alerts", [])
    al.append({"t": dt.strftime("%m-%d %H:%M:%S"), "k": kind, "s": text})
    st["alerts"] = al[-80:]


_REG_RANK = {"弱": 0, "中性": 1, "强": 2}
_TREND_TXT = {"allow": "指数10日线上方", "mixed": "指数多空各半", "below": "指数10日线下方", "unknown": "指数趋势不可用"}


def _cross_level(a, b, levels):
    """a→b 是否跨过给定档位（不含 a、含 b）。"""
    lo, hi = (a, b) if a <= b else (b, a)
    return any(lo < x <= hi for x in levels)


def _chg_push(st, dt, today, cool_key, cool_sec, kind, text):
    """变动提示：同 key 冷却期内不重复；同文本不重复。
    9:20–9:40 竞价/开盘阶段冷却压到 90 秒，保证昨日→竞价→开盘三段变化都能记录；
    并加【竞价】/【开盘】阶段标签，便于回看早盘演变。"""
    cool = st.setdefault("chg_cool", {})
    now = int(dt.timestamp())
    hm = hhmm(dt)
    if 920 <= hm < 940:
        cool_sec = min(cool_sec, 90)
    if 920 <= hm < 930:
        text = "【竞价】" + text
    elif 930 <= hm < 936:
        text = "【开盘】" + text
    ck = today + ":" + cool_key
    if now - int(cool.get(ck) or 0) < cool_sec:
        return False
    if (st.get("alert_sig") or {}).get(today + ":chg:" + cool_key) == text:
        return False
    push_alert(st, dt, kind, text, "chg:" + cool_key)
    cool[ck] = now
    return True


def update_watch(st, dt, snap, reg, trend, trend_desc, earning, quotes, today):
    """当前研判状态行（每轮覆盖）+ 多维度变动提示（只在变化时追加，不再每 30 分钟复读）。
    维度：情绪 / 主线 / 指数（含赚钱效应）/ 候选 TOP3 / 持仓 / 板块（领涨概念）。
    9:20 前只建基线不推事件；9:20 起开始推送：9:20 的基线代表昨日/盘前热点方向，
    9:25 前后代表竞价方向，9:32 后代表开盘方向，按真实变化逐条记录昨日→竞价→开盘的演变。
    跨日首轮若落在 9:20 后，则直接用昨日收盘状态作为对比基准。"""
    hm = hhmm(dt)
    ths = (snap.get("th") or [])[:3]
    themes = [str(t[0] or "") for t in ths if t]
    tstr = [int(t[1] or 0) for t in ths if t]
    ctop = [str(x[0]) for x in (snap.get("ctop") or [])[:3] if x]
    pos = st.get("positions") or []
    earn_txt = ("均涨%+.2f%%/晋级%.0f%%" % (earning["avg"], earning["adv_rate"])) if earning else "--"
    theme_txt = "、".join("%s%d" % (n, s) for n, s in zip(themes, tstr) if n) or "--"
    tend = trend_desc or _TREND_TXT.get(trend, "--")
    st["status"] = {
        "t": dt.strftime("%m-%d %H:%M:%S"),
        "txt": "情绪%s（分%d）· 涨停%d/跌停%d 炸板率%.0f%% · 主线 %s · %s · 赚钱效应 %s · 持仓%d只" % (
            reg["name"], reg["score"], reg["zt"], reg["dt"], reg["zbl"], theme_txt, tend, earn_txt, len(pos)),
        "regime": reg["name"], "score": reg["score"],
        "zt": reg["zt"], "dt": reg["dt"], "zbl": reg["zbl"],
        "trend": trend, "themes": themes, "theme_strength": tstr, "concept": ctop,
    }
    pstate = {}
    for p in pos:
        q = quotes.get(p["code"]) or {}
        cost = float(p.get("open_price") or 0)
        pr = float(q.get("price") or p.get("mark_price") or cost or 0)
        stop = cost * (1 - float(p.get("stop_pct") or stop_pct_for(p.get("code"))))
        high = float(p.get("high") or cost)
        vwap = float(q.get("vwap") or 0)
        pstate[p["code"]] = {
            "name": p.get("name"), "theme": p.get("theme"), "cost": round(cost, 3),
            "px": round(pr, 3),
            "stop_gap": round((pr / stop - 1) * 100, 2) if stop else None,
            "dd": round((high - pr) / high * 100, 2) if high else 0,
            "peak": round((high / cost - 1) * 100, 2) if cost else 0,
            "below_vwap": bool(vwap and pr < vwap * 0.998),
        }
    top3 = (st.get("top3") or {}).get("items") or []
    cur = {
        "day": today, "regime": reg["name"], "score": reg["score"],
        "zt": reg["zt"], "dt": reg["dt"], "zbl": reg["zbl"],
        "themes": themes, "theme_strength": tstr, "concept": ctop, "trend": trend,
        "earn": round(earning["avg"], 2) if earning else None,
        "adv": round(earning["adv_rate"], 1) if earning else None,
        "top3": [x["code"] for x in top3],
        "top_name": {x["code"]: x["name"] for x in top3},
        "top_theme": {x["code"]: x.get("theme") or "" for x in top3},
        "top_score": {x["code"]: x["score"] for x in top3},
        "pos": pstate,
    }
    old = st.get("chg_state") or {}
    gap = 999
    if old.get("day"):
        try:
            gap = (datetime.strptime(today, "%Y%m%d")
                   - datetime.strptime(str(old.get("day")), "%Y%m%d")).days
        except Exception:
            gap = 999
    # 9:16 盘前基线：把昨日热点方向概况写入记录（每日一次；优先取昨日收盘 chg_state，否则取盘前快照）
    if hm < 930 and st.get("prebase_day") != today:
        src = old if (old and 0 < gap <= 10) else cur
        th_txt = "、".join("%s%d" % (n, int(sv or 0)) for n, sv in
                           zip(src.get("themes") or [], src.get("theme_strength") or [])) or "--"
        con_txt = "、".join((src.get("concept") or [])[:3]) or "--"
        ea = ""
        if src.get("earn") is not None:
            ea = "；赚钱效应 均涨%+.2f%%" % float(src["earn"])
            if src.get("adv") is not None:
                ea += "/晋级%.0f%%" % float(src["adv"])
        pb_text = ("昨日热点方向（盘前基线 %s）：主线 %s；领涨概念 %s；涨停%d/跌停%d 炸板率%.0f%%；情绪%s（分%d）%s" % (
            dt.strftime("%H:%M"), th_txt, con_txt,
            int(src.get("zt") or 0), int(src.get("dt") or 0), float(src.get("zbl") or 0),
            src.get("regime") or "--", int(src.get("score") or 0), ea))
        push_alert(st, dt, "盘前", pb_text, "prebase")
        st["prebase"] = {"t": dt.strftime("%m-%d %H:%M:%S"), "k": "盘前", "s": pb_text}
        st["prebase_day"] = today
        # 盘前清掉昨日遗留的 TOP3/主线板块卡片，避免开盘前页面拿昨日候选当今日机会提示
        st["top3"] = {"t": "", "items": []}
        st["theme_top3"] = {"t": "", "items": []}

    # 9:20 前只建基线；跨日首轮若已在 9:20 后，则用昨日状态作「昨日→竞价」的对比基准（超过 10 天视为过期只建基线）
    if not old or hm < 920 or gap < 0 or gap > 10:
        st["chg_state"] = cur
        st["chg_cool"] = st.get("chg_cool") or {}
        return

    # 1) 情绪
    seg, down, up = [], 0, 0
    r0, r1 = old.get("regime") or "", cur["regime"]
    if r0 != r1:
        seg.append("档位%s→%s" % (r0 or "--", r1))
        if _REG_RANK.get(r1, 1) < _REG_RANK.get(r0, 1):
            down += 1
        elif _REG_RANK.get(r1, 1) > _REG_RANK.get(r0, 1):
            up += 1
    s0, s1 = int(old.get("score") or 0), int(cur["score"] or 0)
    if abs(s1 - s0) >= 10:
        seg.append("情绪分%d→%d" % (s0, s1))
        if s1 < s0: down += 1
        else: up += 1
    z0, z1 = int(old.get("zt") or 0), int(cur["zt"] or 0)
    if z0 and (abs(z1 - z0) >= 15 or abs(z1 - z0) / max(z0, 1) >= 0.2):
        seg.append("涨停%d→%d" % (z0, z1))
        if z1 < z0: down += 1
        else: up += 1
    d0, d1 = int(old.get("dt") or 0), int(cur["dt"] or 0)
    if _cross_level(d0, d1, (20, 30, 42)):
        seg.append("跌停%d→%d" % (d0, d1))
        if d1 > d0: down += 1
        else: up += 1
    b0, b1 = float(old.get("zbl") or 0), float(cur["zbl"] or 0)
    if _cross_level(b0, b1, (25, 35, 45)):
        seg.append("炸板率%.0f%%→%.0f%%" % (b0, b1))
        if b1 > b0: down += 1
        else: up += 1
    if seg:
        head = "情绪转弱" if down > up else ("情绪回暖" if up > down else "情绪变化")
        _chg_push(st, dt, today, "emo", 900, "情绪", "%s：%s" % (head, "、".join(seg)))

    # 2) 主线
    h0, h1 = old.get("themes") or [], themes
    seg = []
    if h0 or h1:
        if h0 and h1 and h0[0] != h1[0]:
            o_s = (old.get("theme_strength") or [0])[0]
            seg.append("第一 %s→%s（强度%d→%d）" % (h0[0] or "--", h1[0] or "--", o_s, tstr[0] if tstr else 0))
        elif h0 != h1:
            seg.append("前3 %s → %s" % ("、".join(h0) or "空", "、".join(h1) or "空"))
        else:
            for i, n in enumerate(h1):
                if i < len(old.get("theme_strength") or []):
                    o_s = old["theme_strength"][i]
                    c_s = tstr[i] if i < len(tstr) else 0
                    if abs(c_s - o_s) >= 15:
                        seg.append("%s强度%d→%d" % (n, o_s, c_s))
        if seg:
            _chg_push(st, dt, today, "theme", 900, "主线", "主线变化：" + "；".join(seg))

    # 3) 指数 / 赚钱效应
    seg = []
    if old.get("trend") != cur["trend"]:
        seg.append("指数 %s→%s" % (_TREND_TXT.get(old.get("trend") or "", "--"), _TREND_TXT.get(cur["trend"], "--")))
    e0, e1 = old.get("earn"), cur.get("earn")
    ea = []
    if e0 is not None and e1 is not None and ((e0 >= 0) != (e1 >= 0) or abs(e1 - e0) >= 1.5):
        ea.append("均涨 %+.2f%%→%+.2f%%" % (e0, e1))
    a0, a1 = old.get("adv"), cur.get("adv")
    if a0 is not None and a1 is not None and abs(a1 - a0) >= 15:
        ea.append("晋级率 %.0f%%→%.0f%%" % (a0, a1))
    if ea:
        seg.append("赚钱效应 " + "、".join(ea))
    if seg:
        _chg_push(st, dt, today, "idx", 1800, "指数", "；".join(seg))

    # 4) 候选 TOP3
    o3, n3 = old.get("top3") or [], cur["top3"]
    if o3 or n3:
        seg = []
        added = [c for c in n3 if c not in o3]
        removed = [c for c in o3 if c not in n3]
        if added:
            seg.append("新进 " + "、".join("%s（%s %.1f）" % (
                cur["top_name"].get(c, c), cur["top_theme"].get(c, "") or "--", cur["top_score"].get(c) or 0)
                for c in added))
        if removed:
            seg.append("掉出 " + "、".join((old.get("top_name") or {}).get(c, c) for c in removed))
        if o3 and n3 and o3[0] != n3[0]:
            seg.append("第一 %s→%s" % ((old.get("top_name") or {}).get(o3[0], o3[0]),
                                         cur["top_name"].get(n3[0], n3[0])))
        for c in n3:
            os_ = (old.get("top_score") or {}).get(c)
            if os_ is not None and abs(float(cur["top_score"].get(c) or 0) - float(os_)) >= 8:
                seg.append("%s评分%.1f→%.1f" % (cur["top_name"].get(c, c), float(os_), float(cur["top_score"].get(c) or 0)))
        if seg:
            _chg_push(st, dt, today, "top3", 300, "候选", "候选TOP3：" + "；".join(seg))

    # 5) 持仓预警
    pe = []
    opos = old.get("pos") or {}

    def _band(g):
        if g is None:
            return None
        return 0 if g <= 1 else (1 if g <= 2 else 2)

    for code, c in pstate.items():
        o = opos.get(code)
        if not o:
            continue
        nm = c.get("name") or code
        if _band(c.get("stop_gap")) is not None and _band(o.get("stop_gap")) is not None \
                and _band(c.get("stop_gap")) < _band(o.get("stop_gap")):
            pe.append("%s 距止损线%.1f%%（现价%.2f/成本%.2f）" % (nm, c["stop_gap"], c["px"], c["cost"]))
        if float(c.get("peak") or 0) >= TAKE_HALF * float(p.get("stop_pct") or stop_pct_for(p["code"])) / 0.05 * 100 \
                and float(o.get("peak") or 0) >= TAKE_HALF * float(p.get("stop_pct") or stop_pct_for(p["code"])) / 0.05 * 100 \
                and float(c.get("dd") or 0) >= 2 and float(o.get("dd") or 0) < 2:
            pe.append("%s 自高点回撤%.1f%%（浮盈%+.1f%%）" % (nm, c["dd"], c["peak"]))
        if c.get("below_vwap") and not o.get("below_vwap"):
            pe.append("%s 跌破分时均价" % nm)
        th = c.get("theme")
        if th and th in h0 and th not in h1:
            pe.append("%s 所属主线「%s」掉出前3" % (nm, th))
    if pe:
        _chg_push(st, dt, today, "pos:" + "|".join(sorted(pe))[:80], 600, "持仓", "持仓预警：" + "；".join(pe[:3]))

    # 6) 板块 / 领涨概念
    c0, c1 = old.get("concept") or [], ctop
    if c0 and c1 and c0[:3] != c1[:3]:
        _chg_push(st, dt, today, "ctop", 1200, "板块",
                  "领涨概念 %s → %s" % ("、".join(c0[:3]), "、".join(c1[:3])))

    st["chg_state"] = cur
    now = int(dt.timestamp())
    st["chg_cool"] = {k: v for k, v in (st.get("chg_cool") or {}).items() if now - int(v or 0) < 8 * 3600}


def fresh_state():
    return {
        "init": INIT_CAPITAL, "cash": INIT_CAPITAL, "positions": [], "closed": [],
        "marks": {}, "daily": [], "news_brief": [], "global_brief": [],
        "alerts": [], "alert_sig": {}, "cool": {}, "peak": INIT_CAPITAL,
        "auction": [],
        "top3": {"t": "", "items": []}, "theme_top3": {"t": "", "items": []},
        "status": {}, "chg_state": {}, "chg_cool": {},
        "prebase_day": "", "prebase": {},
        "regime": "盘前待开", "last_run": "", "note": "", "ver": STATE_VER,
    }


def fee_buy(amount):
    return round(max(FEE_MIN_COMM, amount * FEE_COMM_RATE) + amount * FEE_TRANSFER, 2)


def fee_sell(amount):
    return round(max(FEE_MIN_COMM, amount * FEE_COMM_RATE) + amount * FEE_TRANSFER
                 + amount * FEE_STAMP, 2)


def round100(n):
    return int(n // 100 * 100)


def in_entry_window(hm):
    """开仓窗口：09:36–11:30、13:00–15:00（含 14:57–15:00 收盘集合竞价）。"""
    return (ENTRY_START <= hm <= 1130) or (1300 <= hm <= ENTRY_END)


def is_after_hours(hm=None):
    """盘后固定价格交易时段：15:05–15:30，全部 A 股（2026-07-06 起由科创板扩至全市场），按当日收盘价成交。"""
    hm = hm if hm is not None else hhmm()
    return AFTER_START <= hm <= AFTER_END


def profit_params(stop_pct):
    """止盈阈值按止损距离（R）等比缩放：主板 5% 止损对应 +4% 减半/回撤分档不变，
    创业板 20cm 止损 7.5%（1.5R）对应 +6% 减半、回撤分档同步放大，避免在 0.5R 就把强势票卖飞。"""
    k = (float(stop_pct) / 0.05) if stop_pct else 1.0
    return {
        "take_half": TAKE_HALF * k,
        "trail_on": TRAIL_ON * k,
        "tiers": tuple((g * k, r) for g, r in TRAIL_TIERS),
        "floor": max(0.01, 0.01 * k),
    }


def trailing_ratio(high, cost, stop_pct=None):
    """冲高回落止盈：按曾达到的最大浮盈给回撤容忍度，返回 (回撤比例, 触发价)。"""
    peak_gain = high / cost - 1 if cost else 0
    pp = profit_params(stop_pct)
    ratio = 0.0
    for g, r in pp["tiers"]:
        if peak_gain >= g:
            ratio = r
            break
    if peak_gain < pp["trail_on"] or ratio <= 0:
        return 0.0, 0.0
    trig = high * (1 - ratio)
    if trig < cost * (1 + pp["floor"]):
        return 0.0, 0.0          # 回撤价已落到成本附近，不按回撤止盈，交给趋势/止损
    return ratio, trig


def is_trading_session(hm=None):
    hm = hm if hm is not None else hhmm()
    return (930 <= hm <= 1130) or (1300 <= hm <= 1500)


def is_call_auction(hm=None):
    """开盘集合竞价有效窗口：9:20:00–9:24:59 不可撤单期（9:15–9:20 可撤单，数据可被撤回、不参与判定）。"""
    hm = hm if hm is not None else hhmm()
    return AUCTION_START <= hm <= AUCTION_END


def is_pre_open(hm=None):
    """9:25–9:30 撮合等待：申报只能暂存至 9:30，且按连续竞价 ±2% 价格笼子校验，涨停价报单无效。"""
    hm = hm if hm is not None else hhmm()
    return 925 < hm < 930


def _hm_min(hm):
    """把 HHMM 压成交易分钟（午休不计），用于比较行情新鲜度。"""
    h, m = divmod(int(hm), 100)
    x = h * 60 + m
    if h >= 13:
        x -= 90
    return x


def quote_time_ok(ts, today, hm=None):
    """盘中：行情时间须为当日交易时段内、不晚于当前且相差 ≤5 交易分钟；盘后：只认 15:00 之后刷新的收盘行情。"""
    if not ts or len(ts) != 14 or ts[:8] != today:
        return False
    qhm = int(ts[8:10]) * 100 + int(ts[10:12])
    cur = hm if hm is not None else hhmm()
    if is_after_hours(cur):
        return 1500 <= qhm <= cur + 1
    if AUCTION_OPEN <= cur <= 930:
        # 集合竞价 / 撮合等待：接受当日 9:15 之后、不晚于当前（+1 分钟容差）的竞价虚拟撮合行情
        return 915 <= qhm <= cur + 1
    if not is_trading_session(qhm):
        return False
    gap = _hm_min(cur) - _hm_min(qhm)
    return -1 <= gap <= 5


def last_trading_day(dt=None):
    dt = dt or now_bj()
    while dt.weekday() >= 5:
        dt -= timedelta(days=1)
    return dt.strftime("%Y%m%d")


def prev_archive_day(archive, today):
    ks = [k for k in archive if k < today]
    return sorted(ks)[-1] if ks else ""


def tdays_between(open_date, today, archive):
    """自然日 → 交易日：open_date 之后、截至 today 的交易日数（open_date 当日为 0）。"""
    if not open_date or open_date >= today:
        return 0
    ds = set(k for k in archive if open_date < k <= today)
    ds.add(today)
    return len(ds)


def snap_fresh(snap, dt):
    """主线快照必须是当日、且不早于 SNAP_MAX_AGE 分钟；解析不到时间时退回 td 校验。"""
    if snap.get("td") != dt.strftime("%m-%d"):
        return False
    m = re.match(r"^(\d{1,2})-(\d{1,2})\s+(\d{1,2}):(\d{2})$", (snap.get("u") or "").strip())
    if not m:
        return True
    try:
        t = datetime(dt.year, int(m.group(1)), int(m.group(2)),
                     int(m.group(3)), int(m.group(4)), tzinfo=TZ)
    except Exception:
        return True
    age = (dt - t).total_seconds() / 60
    if age < -60:
        try:                                   # 跨年首日：MM-DD 属于上一年
            t = t.replace(year=dt.year - 1)
            age = (dt - t).total_seconds() / 60
        except Exception:
            return True
    return 0 <= age <= SNAP_MAX_AGE + 5


def parse_boards(txt):
    """解析「3连板」「3天2板」「12天7板」等，返回板数（未知 0）。"""
    if not txt:
        return 0
    m = re.search(r"天(\d+)板", txt) or re.search(r"(\d+)连板", txt) or re.search(r"(\d+)板", txt)
    return int(m.group(1)) if m else 0


# ---------------- 主动查询：行情 / 资金 / 新闻 / 隔夜外盘 / 日K ----------------

def live_quotes(codes, batch=200):
    """腾讯实时行情：现价、涨幅、最高/最低、均价(vwap)、成交额、涨跌停价、行情时间。
    batch：常规 200 只/批；全市场快照 700 只/批（腾讯 URL 上限约 908 只，700 只约 6.3KB）。"""
    codes = list(dict.fromkeys(codes))
    out = {}
    for i in range(0, len(codes), batch):
        chunk = codes[i:i + batch]
        q = ",".join(("sh" if c[0] == "6" else "sz" if c[0] in "03" else "bj") + c for c in chunk)
        try:
            r = fm.get("https://qt.gtimg.cn/q=" + q, headers={"User-Agent": fm.UA}, timeout=8)
            r.encoding = "gbk"
            for line in r.text.split(";"):
                m = re.match(r'v_[a-z]{2}(\d{6})="([^"]+)"', line.strip())
                if not m:
                    continue
                f = m.group(2).split("~")
                if len(f) < 38:
                    continue
                code, name = m.group(1), f[1]

                def num(idx, default=0.0):
                    try:
                        return float(f[idx])
                    except (IndexError, ValueError):
                        return default

                price, prev, op, high, low = num(3), num(4), num(5), num(33), num(34)
                vol, amt = num(6), num(37)  # 手 / 万元
                if price <= 0 or prev <= 0:
                    continue
                vwap = (amt * 100 / vol) if vol > 0 else price  # 万元*1e4 / (手*100)
                out[code] = {
                    "name": name, "price": price, "prev": prev, "open": op,
                    "high": high or price, "low": low or price, "vwap": vwap,
                    "chg": round((price / prev - 1) * 100, 2),
                    "open_chg": round((op / prev - 1) * 100, 2) if op > 0 else 0,
                    "vol_ratio": num(49), "turnover": num(38),
                    "amount": amt, "volume": vol, "time": f[30],
                    "bid1": num(9), "bid1_vol": num(10), "ask1": num(19), "ask1_vol": num(20),
                    "limit_up": num(47), "limit_down": num(48),
                }
        except Exception:
            continue
    return out


def all_market_codes(path=ALL_CODES_CACHE):
    """全市场代码表：只取主板+创业板（60/00/30，约 4600 只，腾讯 aStock 排行即此范围，仍显式过滤，
    排除科创板/北交所）；当日缓存复用；首次用腾讯排行接口分页取（约 24 页）。抓不到返回空列表（不阻断）。"""
    today = now_bj().strftime("%Y%m%d")
    c = load_json(path, None)
    if isinstance(c, dict) and c.get("date") == today and len(c.get("codes") or []) >= 3000:
        return c["codes"]
    url = "https://proxy.finance.qq.com/cgi/cgi-bin/rank/hs/getBoardRankList"
    codes = []
    for off in range(0, 7000, 200):
        try:
            r = requests.get(url, params={"board_code": "aStock", "sort_type": "price",
                                          "direct": "down", "offset": off, "count": 200},
                             headers={"User-Agent": fm.UA}, timeout=6)
            lst = ((r.json() or {}).get("data") or {}).get("rank_list") or []
        except Exception:
            break
        if not lst:
            break
        for x in lst:
            cd = str(x.get("code") or "")
            if re.match(r"^(sh|sz|bj)\d{6}$", cd) and re.match(r"^(60|00|30)\d{4}$", cd[2:]):
                codes.append(cd[2:])
    codes = list(dict.fromkeys(codes))
    if len(codes) >= 3000:
        save_json(path, {"date": today, "codes": codes})
        return codes
    return []


def market_breadth(quotes):
    """全市场竞价宽度：高开/低开/平盘家数、±3% 家数、涨停/跌停家数、中位与平均涨幅、成交额合计(万元)。"""
    chgs, amt = [], 0.0
    up = down = flat = high3 = low3 = zt = dt_ = 0
    for q in quotes.values():
        px, prev = q.get("price") or 0, q.get("prev") or 0
        if px <= 0 or prev <= 0:
            continue
        chg = q.get("chg")
        if chg is None:
            chg = (px / prev - 1) * 100
        chgs.append(chg)
        if chg > 0.01:
            up += 1
        elif chg < -0.01:
            down += 1
        else:
            flat += 1
        if chg >= 3:
            high3 += 1
        elif chg <= -3:
            low3 += 1
        if q.get("limit_up") and px >= q["limit_up"] - 0.005:
            zt += 1
        if q.get("limit_down") and px <= q["limit_down"] + 0.005:
            dt_ += 1
        amt += q.get("amount") or 0
    n = len(chgs)
    if not n:
        return None
    chgs.sort()
    return {"n": n, "up": up, "down": down, "flat": flat, "high3": high3, "low3": low3,
            "zt": zt, "dt": dt_, "amt": round(amt, 0),
            "med": round(chgs[n // 2], 2), "avg": round(sum(chgs) / n, 2)}


def fetch_news(limit=25):
    """东财 7x24 快讯，输出新闻情绪分与要闻摘要。"""
    try:
        r = requests.get("https://newsapi.eastmoney.com/kuaixun/v1/getlist_102_ajaxResult_%d_1_.html" % limit,
                         headers={"User-Agent": fm.UA}, timeout=8)
        j = json.loads(r.text[r.text.index("{"):])
        items = j.get("LivesList") or []
    except Exception:
        return 0, []
    score, brief = 0, []
    for x in items:
        text = (x.get("title") or "") + " " + (x.get("digest") or "")
        s = sum(1 for k in NEWS_POS if k in text) - sum(1 for k in NEWS_NEG if k in text)
        score += s
        if s != 0 and len(brief) < 6:
            brief.append({"t": (x.get("showtime") or "")[5:16], "s": s,
                          "title": (x.get("title") or "")[:48]})
    return score, brief


def fetch_global():
    """隔夜外盘：纳指、A50 期指、恒指、原油、黄金、伦铜。"""
    try:
        rows, _, _ = fm.fetch_indices()
        keep = {"ndx", "a50", "hsi", "brent", "gold", "copper"}
        return [{"n": x["name"], "p": x["pct"]} for x in rows if x["key"] in keep]
    except Exception:
        return []


def fetch_ths_plates(timeout=6):
    """同花顺概念/行业板块榜（各前 20：涨幅、涨停家数）：9:25 后按开盘价重算，用于判断开盘领涨方向。
    只发 concept/industry 两个请求（不走 fetch_ths 的 6 个），失败返回 None。"""
    base = "https://dq.10jqka.com.cn/fuyao/hot_list_data/out/hot_list/v1/plate?type="
    out = {}
    for key in ("concept", "industry"):
        try:
            r = requests.get(base + key, headers=fm.THS_HEAD, timeout=timeout)
            rows = ((r.json().get("data") or {}).get("plate_list") or [])
        except Exception:
            return None
        arr = []
        for x in rows[:20]:
            m = re.search(r"(\d+)家涨停", x.get("tag") or "")
            try:
                arr.append({"name": x.get("name") or "",
                            "chg": round(float(x.get("rise_and_fall") or 0), 2),
                            "zt": int(m.group(1)) if m else 0})
            except Exception:
                continue
        out[key] = arr
    if not out.get("concept") and not out.get("industry"):
        return None
    return out


def fetch_ths_hot(timeout=6):
    """同花顺人气热榜（1h 榜 / 日榜，各前 100）：排名按用户行为实时计算，盘前/隔夜也会变（不是昨日收盘排名）；
    个股涨跌幅为行情派生字段（9:25 前=昨收）。返回压缩结构：h1/d1 各前 10（名次/代码/名称/涨幅/概念前3）、
    1h 榜 100 只的概念标签计数前 6（cx）。两个请求，失败返回 None。"""
    base = "https://dq.10jqka.com.cn/fuyao/hot_list_data/out/hot_list/v1/stock?stock_type=a&list_type=normal&type="
    out = {}
    for key, typ in (("h1", "hour"), ("d1", "day")):
        try:
            r = requests.get(base + typ, headers=fm.THS_HEAD, timeout=timeout)
            rows = ((r.json().get("data") or {}).get("stock_list") or [])
        except Exception:
            return None
        arr = []
        for x in rows[:100]:
            try:
                arr.append({"r": int(x.get("order") or 0), "c": x.get("code") or "",
                            "n": x.get("name") or "",
                            "chg": round(float(x.get("rise_and_fall") or 0), 2),
                            "cs": ((x.get("tag") or {}).get("concept_tag") or [])[:3]})
            except Exception:
                continue
        out[key] = arr
    if not out.get("h1") and not out.get("d1"):
        return None
    cnt = {}
    for x in out.get("h1") or []:
        for c in x["cs"]:
            cnt[c] = cnt.get(c, 0) + 1
    out["cx"] = [[k, v] for k, v in sorted(cnt.items(), key=lambda kv: (-kv[1], kv[0]))[:6]]
    out["h1"] = out["h1"][:10]
    out["d1"] = out["d1"][:10]
    return out


def live_emotion(snap):
    """开盘啦实时情绪（涨停/跌停/炸板/封板率/预测量能），失败则回退快照。"""
    mood = fm.kpl_mood() or {}
    rf = fm.kpl_rise_fall() or {}
    cap = fm.kpl_capacity() or {}
    kp = snap.get("kp") or {}
    return {
        "zt": mood.get("zt") if mood.get("zt") is not None else kp.get("zt"),
        "dt": rf.get("dt") if rf.get("dt") is not None else kp.get("dt"),
        "zb": rf.get("zb") if rf.get("zb") is not None else kp.get("zb"),
        "up": mood.get("up") if mood.get("up") is not None else kp.get("up"),
        "down": mood.get("down") if mood.get("down") is not None else kp.get("down"),
        "amt": mood.get("amt") if mood.get("amt") is not None else kp.get("amt"),
        "pred": cap.get("pred"),
        "pred_slot": cap.get("slot") or "",
    }


# ---------------- 10 日线（腾讯日K，失败自动跳过） ----------------

def _kline_closes(sym, need=15):
    url = ("https://proxy.finance.qq.com/ifzqgtimg/appstock/app/newfqkline/get"
           "?param=%s,day,,,%d,qfq" % (sym, need))
    try:
        r = requests.get(url, headers={"User-Agent": fm.UA}, timeout=8)
        j = r.json()
        node = j["data"][sym]
        rows = node.get("qfqday") or node.get("day") or []
        today = now_bj().strftime("%Y-%m-%d")
        return [float(x[2]) for x in rows if x[0] != today]
    except Exception:
        return []


def ma10(sym, price):
    """MA10 = (最近 9 个已收盘交易日收盘价 + 当前价) / 10；不足 9 日或接口失败返回 None。"""
    key = (sym, day_key())
    if key not in _MA_CACHE:
        _MA_CACHE[key] = _kline_closes(sym, 15)
    closes = _MA_CACHE[key]
    if len(closes) < 9 or price <= 0:
        return None
    return (sum(closes[-9:]) + price) / 10


def stock_above_ma10(code, price):
    sym = ("sh" if code[0] == "6" else "sz") + code
    ma = ma10(sym, price)
    return None if ma is None else price > ma


def index_state():
    """指数 10 日线状态：allow / mixed / below / unknown，附说明。"""
    syms = [("sh000001", "上证"), ("sz399006", "创业板")]
    px = {}
    try:
        r = requests.get("https://qt.gtimg.cn/q=" + ",".join(s[0] for s in syms),
                         headers={"User-Agent": fm.UA}, timeout=8)
        r.encoding = "gbk"
        for line in r.text.split(";"):
            m = re.match(r'v_([a-z]{2}\d{6})="([^"]+)"', line.strip())
            if not m:
                continue
            f = m.group(2).split("~")
            if len(f) > 3:
                px[m.group(1)] = float(f[3] or 0)
    except Exception:
        return "unknown", "指数行情不可用，趋势开关跳过", {}
    detail = {}
    above_n = known_n = 0
    for sym, nm in syms:
        p = px.get(sym) or 0
        ma = ma10(sym, p) if p else None
        if ma is None:
            detail[nm] = None
            continue
        ok = p > ma
        known_n += 1
        above_n += 1 if ok else 0
        detail[nm] = {"price": round(p, 2), "ma10": round(ma, 2), "above": ok}
    if known_n == 0:
        return "unknown", "指数10日线不可用，趋势开关跳过", detail
    if above_n == known_n:
        return "allow", "指数位于10日线上方", detail
    if above_n == 0:
        return "below", "指数位于10日线下方，只减不加", detail
    return "mixed", "指数多空各半，降低总仓", detail


# ---------------- 市场情绪分级与仓位 ----------------

def regime_of(emo, snap, news_score, global_rows, archive):
    """综合情绪、主线强度、隔夜外盘、新闻，给出 strong/neutral/weak。"""
    zt, dt, zb = emo.get("zt") or 0, emo.get("dt") or 0, emo.get("zb") or 0
    zbl = round(zb / (zt + zb) * 100, 1) if (zt + zb) else 0
    th = snap.get("th") or []
    top_score = th[0][1] if th else 0
    top_limits = th[0][3] if th else 0
    keys = [k for k in sorted(archive) if k < day_key()]
    hist = [archive[k] for k in keys[-4:] if (archive[k].get("kp") or {}).get("zt") is not None]
    prev_zt = sum((e.get("kp") or {}).get("zt") or 0 for e in hist) / len(hist) if hist else zt
    prev_dt = sum((e.get("kp") or {}).get("dt") or 0 for e in hist) / len(hist) if hist else dt
    a50 = next((x["p"] for x in global_rows if x["n"] == "富时中国A50期指"), 0)
    ndx = next((x["p"] for x in global_rows if x["n"] == "纳斯达克"), 0)

    score = 0
    score += 2 if zt >= 50 else 1 if zt >= 35 else -1 if zt < 25 else 0
    score += -2 if dt >= 45 else -1 if dt >= 30 else 1 if dt <= 20 else 0
    score += 1 if zbl <= 25 else -1 if zbl >= 35 else 0
    score += 1 if zt > prev_zt + 5 else -1 if zt < prev_zt - 5 else 0
    score += 1 if dt < prev_dt - 5 else -1 if dt > prev_dt + 5 else 0
    score += 1 if top_score >= 70 and top_limits >= 5 else -1 if top_score < 45 else 0
    score += 1 if a50 >= 0.3 else -1 if a50 <= -0.5 else 0
    score += 1 if ndx >= 0.5 else -1 if ndx <= -1 else 0
    score += 1 if news_score >= 4 else -1 if news_score <= -4 else 0

    if score >= 4 and dt <= 30 and zbl <= 30:
        name, max_new, pos_pct = "强", MAX_POSITIONS, 1.0
    elif score <= 0 or dt >= 45 or zbl >= 38 or news_score <= -6:
        name, max_new, pos_pct = "弱", MAX_POSITIONS, 0.5
    else:
        name, max_new, pos_pct = "中性", MAX_POSITIONS, 0.8
    has_emo = bool(zt or dt or zb)
    if not has_emo:
        # 涨停/跌停/炸板全为 0 视为情绪数据缺失（不开仓的默认档），避免缺数据时被算成中性/强
        name, max_new, pos_pct = "弱", MAX_POSITIONS, 0.5
    return {
        "name": name, "score": score, "max_new": max_new, "pos_pct": pos_pct,
        "missing": not has_emo,
        "zt": zt, "dt": dt, "zb": zb, "zbl": zbl, "prev_zt": round(prev_zt, 1),
        "prev_dt": round(prev_dt, 1), "top_score": top_score, "a50": a50,
        "news": news_score,
    }


def earning_effect(zt_codes, quotes, archive, today):
    """昨日涨停今日表现（赚钱效应）：用 archive 前一日 zt_codes + 实时行情现算；失败回退 prev_perf。"""
    vals = []
    for c in zt_codes or []:
        q = quotes.get(c)
        if not q or q.get("prev", 0) <= 0:
            continue
        lim = q.get("limit_up") or q["prev"] * (1.2 if c.startswith("30") else 1.1)
        adv = q["chg"] >= (lim / q["prev"] - 1) * 100 - 0.3
        vals.append((q["chg"], adv))
    if len(vals) >= 8:
        n = len(vals)
        adv = sum(1 for _, a in vals if a)
        return {"n": n, "adv": adv, "adv_rate": round(adv / n * 100, 1),
                "avg": round(sum(v for v, _ in vals) / n, 2), "src": "live"}
    prev = prev_archive_day(archive, today)
    pp = (archive.get(prev) or {}).get("prev_perf") or {}
    if pp:
        return {"n": pp.get("total") or 0, "adv": pp.get("adv") or 0,
                "adv_rate": pp.get("adv_rate") or 0, "avg": pp.get("avg_chg") or 0,
                "src": "archive"}
    return None


# ---------------- 候选池与打分 ----------------

def candidates(snap, quotes, funds):
    """从今日热点方向前 3 主线提取候选，并计算板块内「可买池」涨幅排名。"""
    themes = (snap.get("th") or [])[:3]
    out = {}
    theme_buyable = {}
    for ti, t in enumerate(themes):
        name, strength, limits, mtxt = t[0], t[1], t[3], t[5]
        groups = [(t[8] or [], "核心"), (t[10] or [], "人气")]
        if len(t) >= 16:
            groups.append((t[14] or [], "涨幅"))
            groups.append((t[15] or [], "资金"))
        else:
            groups.append((t[10] or [], "观察"))
        rows = {}
        for arr, layer in groups:
            for r in arr:
                code = str(r[6] or "")
                if not re.match(r"^(60|00|30)\d{4}$", code):
                    continue  # 排除科创板/北交所/ST
                nm = str(r[0] or "")
                if "ST" in nm.upper() or "退" in nm:
                    continue
                if nm[:1] in ("N", "C"):
                    continue  # 新股/次新（上市前 5 日无涨跌停或高波动，涨幅额度与板数口径失真）
                q = quotes.get(code)
                if not q:
                    continue
                fund = funds.get(code, {})
                main = (fund or {}).get("main") or 0
                rec = rows.setdefault(code, {
                    "code": code, "name": nm, "themes": [], "strength": strength,
                    "theme_limits": limits, "theme_main": mtxt, "layer": layer,
                    "rank": ti + 1, "main": main, "q": q,
                    "boards": parse_boards(str(r[4] or r[2] or "")),
                    "layer_order": 9, "theme": name,
                    "theme_rank": 99, "theme_buyable": 0,
                })
                if name not in rec["themes"]:
                    rec["themes"].append(name)
                lo = {"核心": 0, "人气": 1, "涨幅": 2, "资金": 3}.get(layer, 4)
                if lo < rec["layer_order"]:
                    rec["layer_order"] = lo
                    rec["layer"] = layer
                rec["strength"] = max(rec["strength"], strength)
                if main <= 0 and r[5]:
                    rec["main"] = r[5]
        # 可买池：涨幅在新额度（涨停幅度 1/3）以内且非涨停的标的，按涨幅排序
        buyable = []
        for code, rec in rows.items():
            q = rec["q"]
            lim = q.get("limit_up") or q["prev"] * (1.2 if code.startswith("30") else 1.1)
            cap = (lim / q["prev"] - 1) * 100 * CHASE_RATIO if q.get("prev") else 5
            if 0.0 < q["chg"] <= cap + 0.05:
                buyable.append((q["chg"], code))
        buyable.sort(reverse=True)
        theme_buyable[name] = len(buyable)
        for rk, (_, code) in enumerate(buyable, 1):
            rows[code]["theme_rank"] = rk
        for code, rec in rows.items():
            cur = out.get(code)
            if cur is None:
                out[code] = rec
                continue
            if rec["strength"] > cur["strength"]:
                cur["strength"] = rec["strength"]
                cur["theme"] = rec["theme"]
                cur["theme_limits"] = rec["theme_limits"]
            if rec["theme_rank"] < cur["theme_rank"]:
                cur["theme_rank"] = rec["theme_rank"]
                cur["theme"] = rec["theme"]
            if rec["layer_order"] < cur["layer_order"]:
                cur["layer"] = rec["layer"]
                cur["layer_order"] = rec["layer_order"]
            if rec["main"] > cur["main"]:
                cur["main"] = rec["main"]
            cur["boards"] = max(cur["boards"], rec["boards"])
            for thn in rec["themes"]:
                if thn not in cur["themes"]:
                    cur["themes"].append(thn)
            if rec["rank"] < cur["rank"]:
                cur["rank"] = rec["rank"]
    for rec in out.values():
        rec["theme_buyable"] = theme_buyable.get(rec.get("theme"), 0)
    return list(out.values())


def entry_score(c, reg):
    """开仓综合打分：主线强度 + 资金 + 趋势位置 + 分时承接，扣分回撤/远离均线。"""
    q, main = c["q"], c["main"]
    s = 0.0
    s += min(c["strength"], 100) * 0.12
    s += 10 if c["rank"] == 1 else 6 if c["rank"] == 2 else 3
    s += 8 if c["layer"] == "核心" else 5 if c["layer"] == "人气" else 3
    s += min(max(main / 1e8, -3), 3) * 6          # 主力净入每亿 +6 分
    s += min(max(q["chg"], -5), 12) * 0.8          # 强势但不追高
    s += 6 if q["price"] >= q["vwap"] else -12     # 站上均价
    dd = (q["high"] - q["price"]) / q["high"] * 100 if q["high"] else 0
    s -= min(dd, 6) * 2                             # 日内回撤扣分
    s += 4 if q["amount"] >= 20000 else 0           # 成交额≥2亿
    s += 6 if c["theme_rank"] == 1 else 3 if c["theme_rank"] == 2 else 0
    s += 4 if c["boards"] == 1 else 0               # 首板加分
    s -= 6 if c["boards"] >= 3 else 0
    # 9:25 集合竞价开盘：温和高开（0.5%~3%）最强，低开/高开过多减分
    oc = q.get("open_chg") or 0
    s += 3 if 0.5 <= oc <= 3 else 1 if 0 <= oc < 0.5 else -4 if oc < -1 else 0
    vr = q.get("vol_ratio") or 0
    s += 3 if vr >= 3 else 2 if vr >= 2 else 1 if vr >= 1.2 else 0
    return round(s, 1)


def entry_reason(c, reg):
    q, main = c["q"], c["main"] / 1e8
    return ("%s主线(强度%d/%d涨停)%s层第%d位，竞价开%+.2f%%、现价%+.2f%%站上均价、量比%.1f、主力净入%+.2f亿，"
            "日内回撤%.1f%%，%s，%s顺势开仓" % (
                "/".join(c["themes"][:2]), c["strength"], c["theme_limits"], c["layer"],
                c["theme_rank"], q.get("open_chg") or 0, q["chg"], q.get("vol_ratio") or 0, main,
                (q["high"] - q["price"]) / q["high"] * 100 if q["high"] else 0,
                "首板" if c["boards"] <= 1 else "%d板" % c["boards"],
                reg["name"]))


# ---------------- 卖出（分批止盈 / 移动止盈 / 止损 / 低开 / 时间） ----------------

def _sell(st, p, shares, price, reason, today, dt, sl=False, extra=None):
    """卖出（可部分），返回闭环记录。"""
    shares = min(shares, p["shares"])
    if shares <= 0:
        return None
    price = round(price, 2)          # A 股最小价位 0.01 元
    gross = round(shares * price, 2)
    sfee = fee_sell(gross)
    per_cost = (p["amount"] + p["fee"]) / p["shares"] if p["shares"] else 0
    pnl = round(gross - sfee - shares * per_cost, 2)
    rec = {
        "code": p["code"], "name": p["name"], "theme": p.get("theme"),
        "open_date": p.get("open_date"), "open_time": p.get("open_time"),
        "open_price": p.get("open_price"), "open_chg": p.get("open_chg"),
        "shares": shares, "amount": round(shares * per_cost, 2), "fee": 0.0,
        "close_time": dt.strftime("%Y%m%d%H%M%S"), "close_date": today,
        "close_price": price, "close_chg": (extra or {}).get("chg"),
        "close_amount": gross, "close_fee": sfee,
        "pnl": pnl, "pnl_pct": round(pnl / (shares * per_cost) * 100, 2) if per_cost else 0,
        "reason": reason, "hold_days": p.get("hold_days", 0), "sl": bool(sl),
        "logic": p.get("logic", ""),
    }
    st["closed"].append(rec)
    st["cash"] = round(st["cash"] + gross - sfee, 2)
    if shares >= p["shares"]:
        st["positions"].remove(p)
    else:
        left = p["shares"] - shares
        ratio = left / p["shares"]
        p["shares"] = left
        p["amount"] = round(p["amount"] * ratio, 2)
        p["fee"] = round(p["fee"] * ratio, 2)
    return rec


def manage_position(st, p, q, ctx):
    """返回本次触发的动作列表（空 = 持有）。ctx 提供 hm/themes_now/funds/today/dt。"""
    dt, today, hm = ctx["dt"], ctx["today"], ctx["hm"]
    cost = p["open_price"]
    price = q["price"]
    sp = float(p.get("stop_pct") or stop_pct_for(p.get("code")))
    sl = -sp
    sell_px = price if ctx.get("after_hours") else price * (1 - SLIP)   # 盘后固定价格按收盘价成交，无滑点
    if price > float(p.get("high") or cost):
        p["high"] = price
        p["high_hm"] = hm          # 最高价出现时刻（用于高位停滞判断）
    high = float(p.get("high") or cost)
    ret = price / cost - 1

    limit_dn = q.get("limit_down") or (q["prev"] * (0.8 if str(p.get("code", "")).startswith("30") else 0.9))
    at_limit_down = limit_dn > 0 and price <= limit_dn * 1.001

    # 1) 低开破止损（竞价/开盘价直接判，不等 9:36 反弹）；跌停封死只能挂单排队
    if q["open"] > 0 and q["open"] / cost - 1 <= sl:
        p["armed"] = True
        if at_limit_down:
            return ["跌停排队"]
        fill = q["open"] if hm <= 931 else sell_px   # 仅开盘首分钟可按开盘价离场，之后按现价，避免回填开盘价偏差
        _sell(st, p, p["shares"], fill, "低开跌破 -%.1f%% 止损线，开盘离场" % (sp * 100), today, dt, sl=True,
              extra={"chg": q["chg"]})
        return ["低开止损"]
    # 2) 已触发止损 → 无条件离场（跌停时继续尝试）
    if p.get("armed"):
        if at_limit_down:
            return ["跌停排队"]
        _sell(st, p, p["shares"], sell_px, "止损已触发，执行离场", today, dt, sl=True,
              extra={"chg": q["chg"]})
        return ["止损离场"]
    # 3) 硬止损 / 结构破位（开仓时分时前低定死）
    if ret <= sl:
        p["armed"] = True
        if at_limit_down:
            return ["跌停排队"]
        _sell(st, p, p["shares"], sell_px, "跌破 -%.1f%% 止损线，纪律离场" % (sp * 100), today, dt, sl=True,
              extra={"chg": q["chg"]})
        return ["硬止损"]
    if p.get("open_low") and price <= p["open_low"] * 0.985 and price < cost:
        p["armed"] = True
        if at_limit_down:
            return ["跌停排队"]
        _sell(st, p, p["shares"], sell_px, "跌破开仓日低点，承接失效止损", today, dt, sl=True,
              extra={"chg": q["chg"]})
        return ["结构止损"]
    peak = high / cost - 1
    pp = profit_params(sp)
    # 4) 回落卖出（四条并列，3 分钟轮询下尽量早走）：
    #    a 自高点回撤超分档阈值  b 回吐峰值利润的 50%  c 跌破分时均价  d 高位停滞 45 分钟不走强
    ratio, trig = trailing_ratio(high, cost, sp)
    if ratio and price <= trig:
        _sell(st, p, p["shares"], sell_px,
              "冲高回落：最大浮盈%.1f%%后回撤%.1f%%（高点%.2f→%.2f）" % (
                  peak * 100, ratio * 100, high, price),
              today, dt, extra={"chg": q["chg"]})
        return ["冲高回落止盈"]
    if peak >= pp["take_half"] and (high - price) >= (high - cost) * GIVEBACK_PCT:
        _sell(st, p, p["shares"], sell_px,
              "利润回吐过半：峰值+%.1f%% 现+%.1f%%，先保住利润" % (peak * 100, ret * 100),
              today, dt, extra={"chg": q["chg"]})
        return ["利润回吐止盈"]
    vwap = q.get("vwap") or 0
    if peak >= pp["take_half"] and ret > 0 and vwap and price < vwap * 0.998:
        _sell(st, p, p["shares"], sell_px,
              "获利后跌破分时均价（%.3f），承接走弱止盈" % vwap,
              today, dt, extra={"chg": q["chg"]})
        return ["破均价止盈"]
    hh = p.get("high_hm")
    if peak >= pp["take_half"] and hh and price < high * 0.99 and _hm_min(hm) - _hm_min(hh) >= STAGNANT_MIN:
        _sell(st, p, p["shares"], sell_px,
              "高位停滞%d分钟未创新高且回落，止盈离场" % (_hm_min(hm) - _hm_min(hh)),
              today, dt, extra={"chg": q["chg"]})
        return ["高位停滞止盈"]
    # 4b) 趋势线：曾有过浮盈且已跌破 10 日线 → 趋势结束离场（先于回撤阈值，避免坐过山车）
    ma = (ctx.get("ma10") or {}).get(p["code"])
    if ma and peak >= pp["trail_on"] and ret > 0.005 and price < ma:
        _sell(st, p, p["shares"], sell_px,
              "获利后跌破10日线（%.2f）趋势转弱，趋势止盈离场" % ma,
              today, dt, extra={"chg": q["chg"]})
        return ["跌破趋势线止盈"]
    # 4c) 到止盈档先卖一半落袋（余仓继续按上面规则跟踪，避免轮询漏掉急跌）
    if int(p.get("tp_stage") or 0) == 0 and price >= cost * (1 + pp["take_half"]):
        sh = round100(p["shares"] * 0.5)
        if 100 <= sh < p["shares"]:
            _sell(st, p, sh, sell_px,
                  "涨到 +%.1f%% 先卖一半落袋，余仓跟踪止盈" % (ret * 100),
                  today, dt, extra={"chg": q["chg"]})
            p["tp_stage"] = 1
            return ["止盈减半"]
    # 5) 主线退潮 + 主力流出
    if p.get("theme") not in ctx["themes_now"] and ret < -0.02 and \
            (ctx["funds"].get(p["code"]) or {}).get("main", 0) < -2e7:
        _sell(st, p, p["shares"], sell_px, "所属主线退潮且主力大幅流出，主动止损",
              today, dt, sl=True, extra={"chg": q["chg"]})
        return ["主线退潮止损"]
    # 6) 时间止损：交易日满 5 天（14:30 后）；站上 10 日线且浮盈可延长到 10 天
    hold_limit = MAX_HOLD_DAYS
    if ma and price >= ma and ret > 0:
        hold_limit = MAX_HOLD_DAYS_TREND
    if p.get("hold_days", 0) >= hold_limit and hm >= 1430:
        _sell(st, p, p["shares"], sell_px,
              "持有满 %d 个交易日未达目标且趋势走平，时间止损离场" % hold_limit,
              today, dt, extra={"chg": q["chg"]})
        return ["时间止损"]
    return []


# ---------------- 主流程 ----------------

def migrate_fees(st):
    """一次性把旧费率（万2.5+最低5元 / 万1+最低5元）存量持仓与闭环重算为当前费率，差额退回现金。"""
    if st.get("fee_rev") == 3:
        return st
    refund = 0.0
    for p in st.get("positions", []):
        old = float(p.get("fee") or 0)
        amt = float(p.get("amount") or 0)
        new = fee_buy(amt)
        refund += old - new
        p["fee"] = new
    for c in st.get("closed", []):
        old_b = float(c.get("fee") or 0)
        amt = float(c.get("amount") or 0)
        new_b = fee_buy(amt)
        close_amt = c.get("close_amount") or (c.get("close_price") or 0) * (c.get("shares") or 0)
        old_s = float(c.get("close_fee") or 0)
        new_s = fee_sell(close_amt)
        refund += (old_b - new_b) + (old_s - new_s)
        c["fee"], c["close_fee"] = new_b, new_s
        cost = amt + new_b
        c["pnl"] = round((c.get("close_amount") or 0) - new_s - cost, 2)
        c["pnl_pct"] = round(c["pnl"] / cost * 100, 2) if cost else 0
    st["cash"] = round(float(st.get("cash") or 0) + refund, 2)
    st["fee_rev"] = 3
    return st


def stop_pct_for(code):
    """硬止损距离：主板 5%；创业板 20cm 波动大，放宽到 7.5%，与单笔风险反推仓位口径一致。"""
    return 0.05 if str(code)[:2] in ("60", "00") else 0.075


def order_budget(equity, code, room=None, scale=1.0, stop_pct=None):
    """单笔预算 = 单笔风险额 ÷ 止损距离：主板 2%/5%=40%，20cm 票 2%/7.5%=26.7%，再乘降杠杆系数、受单票 50% 与剩余额度约束。"""
    if stop_pct is None:
        stop_pct = stop_pct_for(code)
    b = min(equity * RISK_PER_TRADE * scale / stop_pct, equity * MAX_POS_PCT)
    if room is not None:
        b = min(b, room)
    return max(0.0, b)


# ---------------- 开盘集合竞价（9:15–9:25）打板 ----------------

def theme_auction_strength(pool, quotes):
    """按昨日主线分组统计竞价强度：竞价涨幅中位数、高开≥3% 家数、一字板家数、竞价额合计。"""
    groups = {}
    for c in pool:
        q = quotes.get(c["code"])
        if not q or q["price"] <= 0:
            continue
        g = groups.setdefault(c["theme"], {"name": c["theme"], "n": 0, "chgs": [],
                                           "high": 0, "limit": 0, "amt": 0.0})
        lu = q.get("limit_up") or q["prev"] * (1.2 if c["code"].startswith("30") else 1.1)
        chg = q["chg"]
        g["n"] += 1
        g["chgs"].append(chg)
        if chg >= 3:
            g["high"] += 1
        if q["price"] >= lu * 0.999:
            g["limit"] += 1
        g["amt"] += q.get("amount") or 0
    out = []
    for g in groups.values():
        s = sorted(g["chgs"])
        g["med"] = round(s[len(s) // 2], 2) if s else 0.0
        g["score"] = round(g["med"] + g["high"] * 1.5 + g["limit"] * 3.0, 1)
        out.append(g)
    out.sort(key=lambda x: -x["score"])
    return out


def auction_pool(snap, archive, prev_key, quotes):
    """竞价候选池：昨日归档 3 条主线的候选票（核心/人气/涨幅/资金层）；缺失则回退当日快照主线。"""
    th = ((archive.get(prev_key) or {}).get("th") or [])[:3]
    if not th:
        th = (snap.get("th") or [])[:3]
    if not th:
        return []
    return candidates({"th": th}, quotes, {})


def auction_pick(pool, quotes, st, today, archive):
    """在最强竞价方向里选买得到的最强龙头（竞价涨幅高、非一字、非持仓/今日已选/冷却中、≤3 板）。"""
    groups = theme_auction_strength(pool, quotes)
    hold = {p["code"] for p in st["positions"]}
    used_theme = {p.get("theme") for p in st["positions"]}
    held_themes = set()
    for p in st["positions"]:
        held_themes.update(p.get("themes") or [p.get("theme")])
    picked = {x["code"] for x in (st.get("marks", {}).get(today) or [])}
    cool = st.get("cool") or {}
    for g in groups:
        if g["n"] < 2 or g["high"] < 2 or g["name"] in used_theme:
            continue                    # 板块内至少 2 只竞价高开 ≥3% 才算强度
        rows = []
        for c in pool:
            if c["theme"] != g["name"]:
                continue
            q = quotes.get(c["code"])
            if not q or q["price"] <= 0:
                continue
            code = c["code"]
            if code in hold or code in picked:
                continue
            if held_themes & set(c.get("themes") or [c["theme"]]):
                continue                # 与持仓有任一重叠主线不叠加
            if code in cool and tdays_between(cool[code], today, archive) <= STOP_COOLDOWN_DAYS:
                continue
            if c["boards"] > AUCTION_BOARDS_MAX:
                continue
            rows.append((q["chg"], c, q))
        rows.sort(key=lambda x: -x[0])
        for chg, c, q in rows:
            lu = q.get("limit_up") or q["prev"] * (1.2 if c["code"].startswith("30") else 1.1)
            if q["price"] >= lu * 0.999:
                continue                # 一字板：涨停价排不到单
            if chg < AUCTION_MIN_CHG:
                continue
            return {"group": g, "c": c, "q": q, "limit_up": lu}, groups
    return None, groups


def _auction_buy(st, o, fill, q, dt, today, equity, room, scale):
    """竞价打板成交建仓：止损距离按打板放宽（主板 8%、20cm 12%），仓位随之缩小。"""
    code = o["code"]
    stop_pct = AUCTION_STOP_MAIN if code[:2] in ("60", "00") else AUCTION_STOP_20
    budget = order_budget(equity, code, min(room, st["cash"] * 0.995), scale, stop_pct=stop_pct)
    shares = round100(budget / fill)
    if shares < 100:
        return None
    amount = round(shares * fill, 2)
    f = fee_buy(amount)
    if amount + f > st["cash"]:
        return None
    st["cash"] = round(st["cash"] - amount - f, 2)
    prev = q.get("prev") or fill
    rec = {
        "code": code, "name": o["name"], "theme": o["theme"],
        "open_date": today, "open_time": dt.strftime("%Y%m%d%H%M%S"),
        "open_price": fill, "open_chg": round((fill / prev - 1) * 100, 2),
        "shares": shares, "amount": amount, "fee": f,
        "open_low": min(q.get("low") or fill, fill), "score": o.get("score") or 0,
        "logic": o.get("logic") or "", "hold_days": 0,
        "high": fill, "tp_stage": 0, "boards": o.get("boards") or 0,
        "mode": "竞价打板", "stop_pct": stop_pct,
        "themes": list(o.get("themes") or [o.get("theme")]),
    }
    st["positions"].append(rec)
    return rec


def auction_step(st, snap, archive, quotes, dt, today, hm, equity, held_value, scale):
    """集合竞价：9:20:00–9:24:59 不可撤单期评估方向与龙头；默认只做「开盘机会提示」+ 隔夜止损判断，
    不自动申报/成交（AUCTION_AUTO_ORDER=True 时才在 9:22 起以涨停价自动申报、9:25 按开盘价结算）。"""
    changed = False
    quotes = {k: v for k, v in quotes.items() if quote_time_ok(v.get("time"), today, hm)}
    orders = st.setdefault("auction", [])
    for o in orders:
        if o.get("status") == "pending" and o.get("date") != today:
            o["status"] = "expired"

    # 1) 结算：9:25 后开盘价已出，对今日 pending 申报确认成交
    if hm >= 925:
        for o in orders:
            if o.get("status") != "pending" or o.get("date") != today:
                continue
            q = quotes.get(o["code"])
            if not q or not q.get("open"):
                continue
            lu, op = o["bid_price"], q["open"]
            if op < lu * 0.999:
                fill = op                       # 涨停价买入、开盘价更低 → 按开盘价成交
            elif (q.get("low") or q["price"]) < lu * 0.999:
                fill = lu                       # 开盘涨停后开板 → 排队按涨停价成交
            else:
                o["status"] = "unfilled"
                o["reason"] = "一字板封死，涨停价排不到单"
                st["note"] = "竞价打板未成交：%s 开盘即涨停封死，涨停价排队排不到" % o["name"]
                changed = True
                continue
            room = max(0.0, min(st["cash"], equity * MAX_TOTAL_PCT - held_value))
            rec = _auction_buy(st, o, fill, q, dt, today, equity, room, scale)
            if not rec:
                o["status"] = "rejected"
                o["reason"] = "资金不足或不足 100 股"
                changed = True
                continue
            o["status"] = "filled"
            o["fill_price"] = fill
            o["fill_time"] = dt.strftime("%H:%M:%S")
            held_value += rec["amount"]
            marks = st.setdefault("marks", {}).setdefault(today, [])
            marks.insert(0, {"code": rec["code"], "name": rec["name"], "logic": rec["logic"]})
            st["marks"][today] = marks[:20]
            push_alert(st, dt, "成交",
                       "竞价打板成交：%s（%s）按开盘价 %.2f 成交（涨停价 %.2f），仓位 %.1f%%" % (
                           rec["name"], rec["theme"], fill, lu,
                           rec["amount"] / equity * 100 if equity else 0),
                       "auction_fill_" + o["code"])
            st["note"] = "竞价打板成交：%s 按开盘价 %.2f 成交（涨停价 %.2f，仓位 %.1f%%）" % (
                rec["name"], fill, lu, rec["amount"] / equity * 100 if equity else 0)
            changed = True

    # 2) 9:20:00–9:24:59 不可撤单期：竞价评估与申报（9:15–9:20 可撤单期只提示不判定；9:25 后价格笼子生效，不再申报）
    if AUCTION_OPEN <= hm < AUCTION_END:
        if hm < AUCTION_START:
            st["note"] = "集合竞价 9:15–9:20 可撤单期（可撤单、数据失真），不参与判定；9:20 进入不可撤单期后再评分申报"
        else:
            prev_key = prev_archive_day(archive, today)
            pool = auction_pool(snap, archive, prev_key, quotes)
            today_orders = [o for o in orders if o.get("date") == today]
            pick, groups = (auction_pick(pool, quotes, st, today, archive) if pool else (None, []))
            top_txt = "；".join("%s 竞价均涨%+.1f%%/高开≥3%% %d只/一字%d只" % (
                g["name"], g["med"], g["high"], g["limit"]) for g in groups[:2]) if groups else "无行情"
            if not pool:
                st["note"] = "集合竞价：昨日主线候选池为空，不参与竞价打板"
            elif not pick:
                st["note"] = "竞价不可撤单期：%s，无「高开≥3%% 满 2 只」的方向，不参与竞价打板" % top_txt
            elif not AUCTION_AUTO_ORDER:
                # 提示模式：9:20 有数据后只做「开盘机会提示」，不自动申报、不自动成交（避免实时数据不稳导致误成交）
                c, q, lu, g = pick["c"], pick["q"], pick["limit_up"], pick["group"]
                hinted = any(o.get("date") == today and o.get("code") == c["code"]
                             and o.get("status") == "hint" for o in today_orders)
                if not hinted:
                    logic = ("竞价机会：%s 昨日主线，竞价均涨%+.1f%%/高开≥3%% %d只/一字%d只，%s 竞价%+.2f%% 板块最强，"
                             "9:25 按开盘价确认（仅提示，不自动下单）" % (
                                 g["name"], g["med"], g["high"], g["limit"], c["name"], q["chg"]))
                    o = {"date": today, "code": c["code"], "name": c["name"], "theme": g["name"],
                         "at": dt.strftime("%H:%M:%S"), "auction_chg": round(q["chg"], 2),
                         "auction_amt": round(q.get("amount") or 0, 1), "bid_price": lu,
                         "score": g["score"], "boards": c["boards"], "logic": logic,
                         "themes": list(c.get("themes") or [g["name"]]),
                         "status": "hint"}
                    orders.append(o)
                    push_alert(st, dt, "竞价机会",
                               "%s 竞价机会：%s（%s）竞价%+.2f%% 板块最强，涨停价 %.2f，竞价额%.0f万；"
                               "9:25 开盘价确认后可作 9:36 后重点观察（仅提示，不自动下单）" % (
                                   o["at"], c["name"], g["name"], q["chg"], lu, q.get("amount") or 0),
                               "auction_hint_" + c["code"])
                    changed = True
                st["note"] = "竞价机会提示（仅提示，不自动下单）：%s（%s）竞价%+.2f%%，涨停价 %.2f，9:25 按开盘价确认" % (
                    c["name"], g["name"], q["chg"], lu)
            elif hm < AUCTION_ORDER_FROM:
                st["note"] = "竞价不可撤单期：%s；龙头 %s 竞价%+.2f%%，9:22 起以涨停价 %.2f 自动申报（越早排位越前）" % (
                    top_txt, pick["c"]["name"], pick["q"]["chg"], pick["limit_up"])
            else:
                c, q, lu, g = pick["c"], pick["q"], pick["limit_up"], pick["group"]
                if len(today_orders) >= AUCTION_SLOTS:
                    st["note"] = "竞价打板已报 %d 只（上限），不再新增" % AUCTION_SLOTS
                elif any(o.get("theme") == g["name"] for o in today_orders):
                    st["note"] = "竞价方向 %s 已有申报，同方向只做一只" % g["name"]
                else:
                    logic = ("竞价打板：%s 昨日主线，竞价均涨%+.1f%%/高开≥3%% %d只/一字%d只，%s 竞价%+.2f%% 板块最强，"
                             "9:22 起以涨停价 %.2f 申报（竞价阶段无价格笼子，越早排位越前）" % (
                                 g["name"], g["med"], g["high"], g["limit"], c["name"], q["chg"], lu))
                    o = {"date": today, "code": c["code"], "name": c["name"], "theme": g["name"],
                         "at": dt.strftime("%H:%M:%S"), "auction_chg": round(q["chg"], 2),
                         "auction_amt": round(q.get("amount") or 0, 1), "bid_price": lu,
                         "score": g["score"], "boards": c["boards"], "logic": logic,
                         "themes": list(c.get("themes") or [g["name"]]),
                         "status": "pending"}
                    orders.append(o)
                    push_alert(st, dt, "竞价打板",
                               "%s 以涨停价 %.2f 申报 %s（%s 方向竞价最强%+.2f%%，竞价额%.0f万），9:25 按开盘价确认" % (
                                   o["at"], lu, c["name"], g["name"], q["chg"], q.get("amount") or 0),
                               "auction_bid_" + c["code"])
                    st["note"] = "已以涨停价 %.2f 申报 %s（%s，竞价%+.2f%%），9:25 按开盘价确认" % (
                        lu, c["name"], g["name"], q["chg"])
                    changed = True
            # 竞价过程快照：9:20–9:24:59 每轮（约 30 秒一个点）记录方向强度与龙头，最多 12 条
            flow = st.setdefault("auc_flow", {}).setdefault(today, [])
            if groups and len(flow) < 12:
                g0 = groups[0]
                tstr = dt.strftime("%H:%M:%S")
                if not flow or flow[-1].get("t") != tstr:
                    flow.append({"t": tstr, "theme": g0["name"], "med": g0["med"],
                                 "high": g0["high"], "limit": g0["limit"],
                                 "leader": pick["c"]["name"] if pick else "",
                                 "chg": round(pick["q"]["chg"], 2) if pick else None,
                                 "amt": round(pick["q"].get("amount") or 0, 1) if pick else None})
                    changed = True
            # 持仓竞价止损预判：虚拟价跌破 -5% → 9:25 按跌停价挂卖（开盘价成交），与 9:30 低开止损同一路径
            for p in st["positions"]:
                if p.get("open_date") == today or p.get("auction_sell_alert"):
                    continue
                q = quotes.get(p["code"])
                if not q or q["price"] <= 0:
                    continue
                sp = float(p.get("stop_pct") or stop_pct_for(p.get("code")))
                if q["price"] / p["open_price"] - 1 <= -sp:
                    p["auction_sell_alert"] = True
                    p["armed"] = True          # 隔夜止损判定：竞价破位即锁定，9:30 开盘执行离场（跌停排队、打开即卖）
                    push_alert(st, dt, "隔夜止损",
                               "%s 竞价虚拟价 %.2f（%.1f%%）跌破 -%.1f%%，已锁定止损：9:30 开盘执行离场（下跌停排队，打开即卖）" % (
                                   p["name"], q["price"], (q["price"] / p["open_price"] - 1) * 100, sp * 100),
                               "auction_sell_" + p["code"])
                    changed = True
    elif 925 <= hm < 930:
        hints = [o for o in orders if o.get("date") == today and o.get("status") == "hint"]
        if hints:
            st["note"] = "竞价机会提示（仅提示，不自动下单）：" + "、".join(
                "%s(%s%+.1f%%)" % (o["name"], o["theme"], o.get("auction_chg") or 0) for o in hints)
        elif not any(o.get("date") == today and o.get("status") in ("filled", "unfilled", "rejected")
                     for o in orders):
            st["note"] = "9:25–9:30 撮合等待：此时申报受 ±2% 价格笼子约束，涨停价报单无效，等 9:30 连续竞价"
        changed = _freeze_open_snap(st, snap, archive, quotes, dt, today, orders, hm) or changed
        sn = (st.get("open_snap") or {}).get(today)
        if sn:
            st["note"] += "；9:25 开盘快照：%s 开盘%+.2f%%%s" % (
                sn["name"], sn["open_chg"],
                ("，竞价额%.0f万" % sn["amt"]) if sn.get("amt") is not None else "")
        mb = ((st.get("mkt_auc") or {}).get(today) or {})
        mb = mb.get("open") or mb.get("auc")
        if mb:
            st["note"] += "；全市场 高开%d/低开%d 涨停%d/跌停%d 中位%+.2f%%" % (
                mb["up"], mb["down"], mb["zt"], mb["dt"], mb["med"])
        hh = ((st.get("auc_hot") or {}).get(today) or {}).get("open") or {}
        if hh.get("concept"):
            st["note"] += "；领涨概念：" + "、".join(
                "%s%+.1f%%(%d涨停)" % (x["name"], x["chg"], x["zt"]) for x in hh["concept"][:3])
        hot = hh.get("hot") or {}
        if hot.get("h1"):
            st["note"] += "；热榜：" + "、".join(x["n"] for x in hot["h1"][:3])
            if hot.get("cx"):
                st["note"] += "（概念集中：" + "、".join("%s×%d" % (k, v) for k, v in hot["cx"][:2]) + "）"
    elif 930 <= hm < 936:
        # 9:25–9:30 漏轮时的兜底：9:30–9:36 用开盘价补一条快照（此时量已混入连续竞价，竞价额记 null）
        changed = _freeze_open_snap(st, snap, archive, quotes, dt, today, orders, hm) or changed
    return changed


def _freeze_open_snap(st, snap, archive, quotes, dt, today, orders, hm):
    """9:25 集合竞价撮合后冻结当日开盘快照：优先今日竞价提示/申报票，否则取竞价池最强票；
    9:25–9:29:59 内 amount 即竞价额，9:30 后补记只留开盘价（amt=None，late=True）。"""
    snaps = st.setdefault("open_snap", {})
    if today in snaps:
        return False
    cand_codes = [o["code"] for o in orders
                  if o.get("date") == today and o.get("status") in ("hint", "pending", "filled", "unfilled")]
    try:
        pool = sorted(auction_pool(snap, archive, prev_archive_day(archive, today), quotes),
                      key=lambda x: -((x.get("q") or {}).get("chg") or 0))
        for c in pool:
            if c["code"] not in cand_codes:
                cand_codes.append(c["code"])
    except Exception:
        pass
    for code in cand_codes:
        q = quotes.get(code)
        if not q or (q.get("open") or 0) <= 0:
            continue
        ts = str(q.get("time") or "")
        if len(ts) != 14 or int(ts[8:12]) < 925:
            continue
        snaps[today] = {
            "t": dt.strftime("%H:%M:%S"), "code": code, "name": q.get("name") or "",
            "open": q["open"],
            "open_chg": round((q["open"] / q["prev"] - 1) * 100, 2) if q.get("prev") else 0,
            "amt": round(q.get("amount") or 0, 1) if hm < 930 else None,
            "vr": q.get("vol_ratio") or 0, "qtime": ts,
            "late": hm >= 930,
        }
        return True
    return False


def run(snap_path="market_latest.json", archive_path="archive.json", state_path=STATE_PATH):
    snap = load_json(snap_path, {})
    archive = load_json(archive_path, {})
    st = load_json(state_path, None) or fresh_state()
    if st.get("init") != INIT_CAPITAL:
        st = fresh_state()
    for k, v in fresh_state().items():
        st.setdefault(k, v)
    st["ver"] = STATE_VER
    migrate_fees(st)
    # 清理旧版「午后研判」复读与「满仓仍有好机会」重复提示（已由状态行+TOP3+变动提示替代；幂等）
    if st.get("alerts"):
        st["alerts"] = [a for a in st["alerts"]
                        if a.get("k") != "研判" and "仍有好机会" not in (a.get("s") or "")]
    if st.get("alert_sig"):
        st["alert_sig"] = {k: v for k, v in st["alert_sig"].items()
                           if not k.split(":", 1)[-1].startswith(("pm:", "pick:"))}
    for k in ("top3", "theme_top3", "status", "chg_state", "chg_cool"):
        st.setdefault(k, fresh_state()[k])

    dt = now_bj()
    today = day_key(dt)
    hm = hhmm(dt)
    after_hours = is_after_hours(hm)
    post_close = dt.weekday() < 5 and POST_CLOSE_START <= hm <= POST_CLOSE_END
    trade_now = dt.weekday() < 5 and (is_trading_session(hm) or after_hours)
    st["last_run"] = dt.strftime("%Y-%m-%d %H:%M:%S")

    # 9:35 第一轮全量由工作流置 OPEN_OBSERVE=1：只更新快照做观察提示、不开仓，确保 9:36 第二轮全量跑完再动手
    observe_round = os.environ.get("OPEN_OBSERVE") == "1"
    # 9:15–9:36 竞价/开盘观察轻量窗口：新闻/外盘/资金流沿用上一轮缓存，避免慢接口拖垮 30 秒轮
    light = dt.weekday() < 5 and (AUCTION_OPEN <= hm < ENTRY_START or observe_round)
    if light:
        news_score, news_brief = int(st.get("news_score") or 0), st.get("news_brief") or []
        global_rows = st.get("global_brief") or []
    else:
        news_score, news_brief = fetch_news()
        global_rows = fetch_global()
    st["news_score"] = news_score
    emo = live_emotion(snap)
    reg = regime_of(emo, snap, news_score, global_rows, archive)
    st["news_brief"] = news_brief
    st["global_brief"] = global_rows
    st["regime"] = reg["name"] + " · 情绪分%d · 涨停%d/跌停%d/炸板%d(%.0f%%) · 新闻%d" % (
        reg["score"], reg["zt"], reg["dt"], reg["zb"], reg["zbl"], news_score)

    # 需要行情的代码：持仓 + 主线候选 + 昨日涨停（算赚钱效应）
    hold_codes = [p["code"] for p in st["positions"]]
    prev_key = prev_archive_day(archive, today)
    zt_prev = [str(c) for c in ((archive.get(prev_key) or {}).get("zt_codes") or [])
               if re.match(r"^(60|00|30)\d{4}$", str(c))]
    cand_hint = []
    for t in (snap.get("th") or [])[:3]:
        for arr in (t[8] or [], t[10] or [], t[14] if len(t) >= 16 else [], t[15] if len(t) >= 16 else []):
            cand_hint.extend(str(r[6] or "") for r in arr if len(r) > 6)
    # 竞价窗口：昨日归档主线的候选也要抓行情（竞价打板候选池来自 archive，不依赖当日快照）
    au_hint = []
    if 915 <= hm <= 935:
        for t in ((archive.get(prev_key) or {}).get("th") or [])[:3]:
            for arr in (t[8] or [], t[10] or [], t[14] if len(t) >= 16 else [], t[15] if len(t) >= 16 else []):
                au_hint.extend(str(r[6] or "") for r in arr if len(r) > 6)
    codes = list(dict.fromkeys([c for c in hold_codes + cand_hint + zt_prev + au_hint
                                if re.match(r"^(60|00|30)\d{4}$", c)]))
    # 全市场竞价宽度（主板+创业板约 4600 只，700 只/批 ≈ 7 次请求，并入开盘啦取的涨停/隔日热点强势候选）：
    # 三次：9:21–9:23 竞价中段首个成功轮（竞价前）、9:25–9:30 开盘价定格（竞价）、9:32–9:34 开盘满 2 分钟（开盘，行情时间≥9:31:30）；
    # 区间 + 去重 = 首轮失败/超时下一轮自动补抓；9:25–9:30 与 9:32–9:34 两次顺带抓同花顺概念/行业板块榜判断领涨方向；
    # 其余时段只抓约 140 只候选
    mk_phase = None
    if dt.weekday() < 5:
        if 921 <= hm <= 923:
            mk_phase = "auc"
        elif AUCTION_END <= hm < MKT_OPEN_END:
            mk_phase = "open"
        elif 932 <= hm <= 934:
            mk_phase = "m1"
    mk_done = (st.get("mkt_auc") or {}).get(today) or {}
    if dt.weekday() < 5 and AUCTION_OPEN <= hm < AUCTION_START:
        all_market_codes()                    # 9:15–9:20 预热全市场代码表（约 24 页），避免 9:20 首轮临时抓拖慢
    quotes = {}
    if mk_phase and mk_phase not in mk_done:
        full = live_quotes(all_market_codes(), batch=700)
        if mk_phase in ("open", "m1") and full:
            # 时间门槛：open 需行情时间 ≥9:25（开盘价已出）；m1 需 ≥9:31:30（开盘满 2 分钟）。不满足先不记，下一轮重试
            qt = max((str(q.get("time") or "") for q in full.values()), default="")
            ok_t = len(qt) == 14 and qt[:8] == today
            if mk_phase == "open":
                ok_t = ok_t and qt[8:12] >= "0925"
            else:
                ok_t = ok_t and qt[8:14] >= "093130"
            if not ok_t:
                full = {}
        if len(full) >= 1000:
            b = market_breadth(full)
            if b:
                b["t"] = dt.strftime("%H:%M:%S")
                entry = st.setdefault("auc_hot", {}).setdefault(today, {})
                cur = dict(entry.get(mk_phase) or {})
                if mk_phase in ("open", "m1"):
                    hp = fetch_ths_plates()
                    if hp:
                        cur.update(hp)
                hh = fetch_ths_hot()
                if hh:
                    cur["hot"] = hh
                if cur:
                    cur["t"] = b["t"]
                    entry[mk_phase] = cur
                st.setdefault("mkt_auc", {}).setdefault(today, {})[mk_phase] = b
                quotes = dict(full)
                miss = [c for c in codes if c not in full]
                if miss:
                    quotes.update(live_quotes(miss))
    if not quotes:
        quotes = live_quotes(codes)
    funds = {} if light else fm.fetch_funds(list(dict.fromkeys(hold_codes + [c["code"] for c in candidates(snap, quotes, {})])))
    cands = candidates(snap, quotes, funds)
    earning = earning_effect(zt_prev, quotes, archive, today)

    # 账户权益 / 峰值 / 回撤
    held_value = sum((quotes.get(p["code"], {}).get("price") or p.get("mark_price") or p["open_price"]) * p["shares"]
                     for p in st["positions"])
    equity = round(st["cash"] + held_value, 2)
    peak = max(float(st.get("peak") or equity), equity)
    st["peak"] = round(peak, 2)
    dd = (peak - equity) / peak if peak else 0

    # 当日止损次数
    stops_today = sum(1 for c in st["closed"] if c.get("close_date") == today and c.get("sl"))

    # 1) 持仓检查与卖出闭环
    if trade_now and st["positions"]:
        themes_now = [t[0] for t in (snap.get("th") or [])[:5]]
        ma_map = {}
        for p in st["positions"]:
            px = (quotes.get(p["code"]) or {}).get("price") or 0
            sym = ("sh" if p["code"][0] == "6" else "sz") + p["code"]
            try:
                ma_map[p["code"]] = ma10(sym, px) if px else None
            except Exception:
                ma_map[p["code"]] = None
        ctx = {"dt": dt, "today": today, "hm": hm, "themes_now": themes_now,
               "funds": funds, "ma10": ma_map, "after_hours": after_hours}
        for p in list(st["positions"]):
            q = quotes.get(p["code"])
            if not q or q["volume"] <= 0 or not quote_time_ok(q["time"], today, hm):
                continue
            p["hold_days"] = tdays_between(p.get("open_date"), today, archive)
            if p["hold_days"] < 1:
                continue  # T+1：当日买入不可卖
            limit_dn = q["limit_down"] or q["prev"] * (0.8 if p["code"].startswith("30") else 0.9)
            if q["price"] <= limit_dn * 1.001 and not p.get("armed"):
                continue  # 跌停无法成交（已触发止损的由 manage_position 内部继续尝试）
            acts = manage_position(st, p, q, ctx)
            if any(a in ("硬止损", "结构止损", "低开止损", "止损离场", "主线退潮止损") for a in acts):
                st.setdefault("cool", {})[p["code"]] = today

    # 2) 开仓判断：情绪/趋势/赚钱效应只做「降杠杆系数」，不再禁止开仓；可满仓可空仓
    taken = []
    entry_window = in_entry_window(hm) or after_hours
    hint_mode = trade_now and (OPEN_HINT_FROM <= hm < ENTRY_START
                                 or (observe_round and OPEN_HINT_FROM <= hm < 940))
    day_code = last_trading_day(dt)
    today_picks = [x["code"] for x in (st["marks"].get(day_code) or [])]
    fresh = snap_fresh(snap, dt) or (post_close and snap.get("td") == dt.strftime("%m-%d"))
    trend, trend_desc, _ = index_state()

    scale = 1.0
    scale_notes = []
    if reg["name"] == "弱":
        scale *= 0.5
        scale_notes.append("情绪弱(数据缺失)×0.5" if reg.get("missing") else "情绪弱×0.5")
    if reg["dt"] >= 42 or reg["zbl"] >= 35:
        scale *= 0.6
        scale_notes.append("跌停%d/炸板%.0f%%×0.6" % (reg["dt"], reg["zbl"]))
    if trend == "below":
        scale *= 0.5
        scale_notes.append("指数10日线下方×0.5")
    elif trend == "mixed":
        scale *= 0.8
        scale_notes.append("指数多空各半×0.8")
    if earning and (earning["avg"] < -1.5 or (earning["avg"] < 0.5 and earning["adv_rate"] < 20)):
        scale *= 0.5
        scale_notes.append("赚钱效应为负×0.5")
    if dd >= DD_HALF:
        scale *= 0.5
        scale_notes.append("账户回撤%.1f%%×0.5" % (dd * 100))
    if stops_today >= MAX_DAILY_STOPS:
        scale *= 0.5
        scale_notes.append("当日止损%d次×0.5" % stops_today)

    hard = []
    if dd >= DD_HALT:
        hard.append("账户回撤%.1f%% 达到熔断线，停止开仓" % (dd * 100))
    if not fresh:
        hard.append("当日主线快照已过期")

    # 1.5) 开盘集合竞价：9:15–9:25 评估方向与龙头并 9:24 涨停价申报；9:25–9:36 按开盘价结算/开盘观察
    au_changed = False
    if dt.weekday() < 5 and AUCTION_OPEN <= hm <= 936:
        au_changed = auction_step(st, snap, archive, quotes, dt, today, hm, equity, held_value, scale)

    if (post_close and not hard) or (trade_now and (entry_window or hint_mode) and (not hard or hint_mode)):
        max_total = equity * min(MAX_TOTAL_PCT, float(reg.get("pos_pct") or 1.0))   # 情绪档位对应的总仓上限（强100%/中性80%/弱50%）
        room = max(0.0, min(st["cash"], max_total - held_value))
        slot = MAX_POSITIONS - len(st["positions"])
        used_theme = {}
        held_themes = set()
        for p in st["positions"]:
            used_theme[p.get("theme")] = 1
            held_themes.update(p.get("themes") or [p.get("theme")])
        cool = st.get("cool") or {}
        max_board = max([int(t[4] or 0) for t in (snap.get("th") or [])[:3]] or [0])

        # 推荐候选（rec）：只看市场本身的标准（涨幅额度/均价/资金/回撤/板数/板块前排），
        # 不因模拟盘是否已持有、当日是否已买、主线是否已占而排除——推荐是给其他账户看的信号。
        rec = []
        for c in cands:
            q, main = c["q"], c["main"]
            code = c["code"]
            if q["volume"] <= 0 or not quote_time_ok(q["time"], today, hm):
                continue
            lim_up = q["limit_up"] or q["prev"] * (1.2 if code.startswith("30") else 1.1)
            cap = (lim_up / q["prev"] - 1) * 100 * CHASE_RATIO if q.get("prev") else 3.3
            chg = q["chg"]
            if chg >= (lim_up / q["prev"] - 1) * 100 - 0.4:
                continue                                   # 已涨停/接近涨停
            if post_close and q["price"] >= lim_up * 0.999:
                continue                                   # 涨停封板：收盘后/盘后提示不纳入追板候选
            if chg < 0.8 or chg > cap + 0.05:
                continue                                   # 涨幅额度 ≤ 当日涨停幅度×0.5（主板约5%、创业板约10%），不追半山腰
            if q["price"] < q["vwap"] * 0.995:
                continue                                   # 跌破均价不接
            if hm <= 945 and q["open"] > 0 and q["price"] < q["open"]:
                continue                                   # 开盘 15 分钟内不破 9:25 竞价开盘价，避免高开低走
            if q["amount"] < 3000 or (not hint_mode and main < 5e6):
                continue                                   # 流动性+主力净入门槛（9:30–9:36 观察提示期不抓资金流，不校验主力净入）
            dd_intraday = (q["high"] - q["price"]) / q["high"] * 100
            if dd_intraday > 3.0:
                continue
            if c["boards"] >= 3:
                continue                                   # 不做 3 板及以上
            if c["boards"] == 2 and max_board <= 3:
                continue                                   # 最高板不高时不做 2 板
            if c["theme_rank"] > TOPN_THEME:
                continue                                   # 只做板块可买池前 3（前排）
            rec.append((entry_score(c, reg), c, c["theme"]))
        rec.sort(key=lambda x: -x[0])

        # 模拟盘可执行候选（ranked）：在推荐候选基础上再排除已持仓、当日已买、止损冷却期
        ranked = [(sc, c, th) for sc, c, th in rec
                  if c["code"] not in hold_codes and c["code"] not in today_picks
                  and not (c["code"] in cool
                           and tdays_between(cool[c["code"]], today, archive) <= STOP_COOLDOWN_DAYS)]

        # 机会提示 TOP3：纯市场标准的前 3（不受模拟盘持仓/已买影响；状态随轮更新，变动事件另走 update_watch）
        st["top3"] = {"t": dt.strftime("%m-%d %H:%M"), "items": [
            {"code": c["code"], "name": c["name"], "theme": th,
             "price": round(c["q"]["price"], 2), "chg": round(c["q"]["chg"], 2),
             "score": round(sc, 1)} for sc, c, th in rec[:3]]}
        # 主线板块方向 TOP3：今日热点方向前 3 各自选板块内评分前 3（同一纯市场可买标准，不因持仓/已买排除）
        tgroups = []
        for t in (snap.get("th") or [])[:3]:
            tname, tsv = str(t[0] or ""), int(t[1] or 0)
            rows = [(sc, c) for sc, c, _th in rec if tname in (c.get("themes") or [])]
            rows.sort(key=lambda x: -x[0])
            tgroups.append({
                "theme": tname, "strength": tsv,
                "items": [{"code": c["code"], "name": c["name"],
                           "price": round(c["q"]["price"], 2), "chg": round(c["q"]["chg"], 2),
                           "score": round(sc, 1)} for sc, c in rows[:3]],
            })
        st["theme_top3"] = {"t": dt.strftime("%m-%d %H:%M"), "items": tgroups}
        if hint_mode:
            # 9:30–9:36 开盘观察期：只做机会提示，不自动下单（9:36 起由正常开仓规则决定）
            if rec:
                names = "、".join("%s(%s%+.2f%%)" % (c["name"], theme, c["q"]["chg"])
                                 for _, c, theme in rec[:3])
                for _, c, theme in rec[:3]:
                    push_alert(st, dt, "机会",
                               "开盘观察：%s（%s）进入候选，9:36 起按规则确认（仅提示，不自动下单）" % (
                                   c["name"], theme),
                               "open_hint_" + c["code"])
                st["note"] = "开盘观察(9:30–9:36 仅提示不下单)：%s" % names
            else:
                st["note"] = "开盘观察(9:30–9:36 仅提示不下单)：暂无符合条件标的"
            m1 = ((st.get("mkt_auc") or {}).get(today) or {}).get("m1")
            if m1:
                st["note"] += "；9:32 全市场 高开%d/低开%d 涨停%d/跌停%d 中位%+.2f%%" % (
                    m1["up"], m1["down"], m1["zt"], m1["dt"], m1["med"])
                h1 = ((st.get("auc_hot") or {}).get(today) or {}).get("m1") or {}
                if h1.get("concept"):
                    st["note"] += "；领涨概念：" + "、".join(
                        "%s%+.1f%%(%d涨停)" % (x["name"], x["chg"], x["zt"]) for x in h1["concept"][:3])
                hot1 = h1.get("hot") or {}
                if hot1.get("h1"):
                    st["note"] += "；热榜：" + "、".join(x["n"] for x in hot1["h1"][:3])
                    if hot1.get("cx"):
                        st["note"] += "（概念集中：" + "、".join("%s×%d" % (k, v) for k, v in hot1["cx"][:2]) + "）"
            ranked = []
        if post_close:
            # 15:00 收盘后–15:30 只做「开仓机会提示」，不自动下单：避免按收盘价/盘后价 100% 成交的乐观偏差。
            # 直接取上方刚写入的 top3（与页面「机会提示 TOP3」同一份 ranked[:3]，顺序/名称/评分完全一致）
            tp = (st.get("top3") or {}).get("items") or []
            if tp:
                names = "、".join("%s(%s %+.2f%% 评分%.1f)" % (
                    x.get("name") or "", x.get("theme") or "--",
                    float(x.get("chg") or 0), float(x.get("score") or 0)) for x in tp)
                push_alert(st, dt, "机会",
                           "盘后(15:00-15:30)候选提示：" + names + "（与机会提示TOP3同源，仅提示，不自动下单）",
                           "after_hours_hint")
                st["note"] = "盘后(15:00-15:30)候选提示：" + names + "（仅提示，不自动下单）"
            else:
                st["note"] = "盘后(15:00-15:30)无符合条件候选"
            ranked = []
        for sc, c, theme in ranked:
            if len(taken) >= slot or room < 10000:
                break
            c_themes = list(c.get("themes") or [theme])
            if used_theme.get(theme) or (held_themes & set(c_themes)):
                continue                                   # 同主线只做一只，且与持仓有任一重叠主线也不叠加（防关联板块集中）
            code = c["code"]
            ma_ok = stock_above_ma10(code, c["q"]["price"])
            if ma_ok is False:
                continue                                   # 个股在 10 日线下方不入场
            budget = order_budget(equity, code, min(room, st["cash"] * 0.995), scale)
            fill = round(c["q"]["price"] * (1 + (0 if after_hours else SLIP)), 2)
            shares = round100(budget / fill)
            if shares < 100:
                continue
            amount = round(shares * fill, 2)
            f = fee_buy(amount)
            if amount + f > st["cash"]:
                continue
            st["cash"] = round(st["cash"] - amount - f, 2)
            rec = {
                "code": code, "name": c["name"], "theme": theme,
                "open_date": today,
                "open_time": dt.strftime("%Y%m%d%H%M%S"),
                "open_price": fill, "open_chg": c["q"]["chg"],
                "shares": shares, "amount": amount, "fee": f,
                "open_low": c["q"]["low"], "score": sc,
                "logic": entry_reason(c, reg), "hold_days": 0,
                "high": fill, "tp_stage": 0, "boards": c["boards"],
                "stop_pct": stop_pct_for(code), "themes": c_themes,
            }
            st["positions"].append(rec)
            taken.append(rec)
            today_picks.append(code)
            used_theme[theme] = 1
            held_themes.update(c_themes)
            room -= amount + f
            held_value += amount
        st["marks"][day_code] = ([{"code": r["code"], "name": r["name"], "logic": r["logic"]} for r in taken]
                                 + (st["marks"].get(day_code) or []))[:20]
        sc_txt = ("，降杠杆：" + "/".join(scale_notes)) if scale_notes else ""
        if taken:
            st["note"] = "开仓 %s（共%d只，仓位按 2%% 单笔风险反推）%s" % (
                "、".join(r["name"] for r in taken), len(st["positions"]), sc_txt)
        elif hint_mode:
            pass                                # 9:30–9:36 开盘观察提示已写入 note，不覆盖
        elif post_close:
            pass                                # 收盘后/盘后提示已写入 note，不覆盖
        elif slot <= 0 or room < 10000:
            st["note"] = "仓位已满（持仓%d只），不开新仓" % len(st["positions"])
        else:
            st["note"] = "未找到同时满足主线/资金/均价/回撤/板块前排的标的，%s%s" % (
                "空仓等待" if not st["positions"] else "暂不加仓", sc_txt)
    elif trade_now and hard:
        st["note"] = "；".join(hard) + "，不开新仓"
    elif trade_now and not entry_window:
        st["note"] = "非开仓时段：只跟踪持仓、只减不加"
    # 非交易时段不覆盖当日 note

    # 3) 持仓盯市（供前端展示浮盈）
    for p in st["positions"]:
        q = quotes.get(p["code"])
        if q:
            p["mark_price"] = q["price"]
            p["mark_chg"] = q["chg"]
            if p["open_date"] == today:
                p["day_chg"] = round((q["price"] / p["open_price"] - 1) * 100, 2)
                p["day_pnl"] = round((q["price"] - p["open_price"]) * p["shares"], 2)
            else:
                p["day_chg"] = q["chg"]
                p["day_pnl"] = round((q["price"] - q["prev"]) * p["shares"], 2)
            # 持仓「盈亏」不含手续费（与券商持仓口径一致），手续费在成交时从现金扣除
            p["mark_pnl"] = round((q["price"] - p["open_price"]) * p["shares"], 2)
            p["mark_pct"] = round((q["price"] / p["open_price"] - 1) * 100, 2)

    # 3.5) 当前研判状态行 + 多维度变动提示（只在变化时追加；9:20 前只建基线，9:20 起开始记录）
    if dt.weekday() < 5 and (915 <= hm < 930 or trade_now):
        update_watch(st, dt, snap, reg, trend, trend_desc, earning, quotes, today)

    # 4) 每日情绪与决策留痕
    daily = {"date": today, "regime": reg["name"], "score": reg["score"],
             "zt": reg["zt"], "dt": reg["dt"], "zbl": reg["zbl"],
             "news": news_score, "note": st.get("note") or "",
             "equity": equity, "dd": round(dd * 100, 2)}
    if st["daily"] and st["daily"][-1]["date"] == today:
        st["daily"][-1] = daily
    else:
        st["daily"].append(daily)
    st["daily"] = st["daily"][-120:]
    st["closed"] = st["closed"][-200:]
    st["auction"] = (st.get("auction") or [])[-60:]
    st["auc_flow"] = dict(sorted((st.get("auc_flow") or {}).items())[-5:])
    st["open_snap"] = dict(sorted((st.get("open_snap") or {}).items())[-10:])
    st["mkt_auc"] = dict(sorted((st.get("mkt_auc") or {}).items())[-5:])
    st["auc_hot"] = dict(sorted((st.get("auc_hot") or {}).items())[-5:])
    st["marks"] = dict(list(st["marks"].items())[-30:])
    st["cool"] = {k: v for k, v in (st.get("cool") or {}).items()
                  if tdays_between(v, today, archive) <= 10}

    if not trade_now and not au_changed:
        sig = [today, st["regime"], st["note"], len(st["positions"]), len(st["closed"]),
               len(st.get("auction") or []), sum(1 for o in (st.get("auction") or []) if o.get("status") == "pending")]
        if st.get("idle_sig") == sig:
            print("[%s] 非交易时段状态无变化，跳过写盘 | %s" % (st["last_run"], st["regime"]), flush=True)
            return st
        st["idle_sig"] = sig
    else:
        st.pop("idle_sig", None)
    save_json(state_path, st)
    hold = sum((p.get("mark_price") or p["open_price"]) * p["shares"] for p in st["positions"])
    print("[%s] 情绪%s(分%d) 涨停%s/跌停%s 新闻%s | 趋势:%s 赚钱效应:%s | 现金%.0f 持仓%d只 市值%.0f 总资产%.0f | %s" % (
        st["last_run"], reg["name"], reg["score"], reg["zt"], reg["dt"], news_score,
        trend, ("均涨%.2f%%/晋级%.1f%%" % (earning["avg"], earning["adv_rate"])) if earning else "--",
        st["cash"], len(st["positions"]), hold, st["cash"] + hold, st.get("note")), flush=True)
    return st


if __name__ == "__main__":
    run(sys.argv[1] if len(sys.argv) > 1 else "market_latest.json",
        sys.argv[2] if len(sys.argv) > 2 else "archive.json",
        sys.argv[3] if len(sys.argv) > 3 else STATE_PATH)
