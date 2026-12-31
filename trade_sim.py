#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""10 万模拟盘：基于今日热点方向 + 情绪/资金/隔夜外盘/实时新闻的 A 股 T+1 交易引擎。

每轮由 GitHub Actions 在交易时段调用：
  1. 读取 market_latest.json（主线/情绪/涨停跌停/资金透视）与 archive.json（历史快照）
  2. 主动查询腾讯实时行情、新浪主力资金、开盘啦情绪、东财快讯、隔夜外盘
  3. 先处理持仓卖出（止损/止盈/时间止损/主线退潮），形成闭环
  4. 再按严格条件决定是否开新仓（每日最多 3 只，弱市可空仓）
  5. 持久化 trade_state.json 供前端展示持仓、闭环记录与星号标注
"""
import json
import os
import re
import sys
from datetime import datetime, timedelta, timezone

import requests

import fetch_market as fm

TZ = timezone(timedelta(hours=8))
INIT_CAPITAL = 100000.0
STATE_PATH = "trade_state.json"
FEE_COMM = 0.0001          # 佣金万 1（免最低 5 元限制）
FEE_TRANSFER = 0.00001     # 过户费 0.001%（买卖双向）
FEE_STAMP = 0.0005         # 印花税 0.05%（卖出单边）
FEE_BUY = FEE_COMM + FEE_TRANSFER           # 0.011%
FEE_SELL = FEE_COMM + FEE_TRANSFER + FEE_STAMP  # 0.061%
MAX_DAY_PICKS = 3
MAX_POSITIONS = 3
MAX_HOLD_DAYS = 3
STOP_LOSS = -0.05
TAKE_PROFIT = 0.08
NEWS_POS = ("利好", "增持", "回购", "降准", "降息", "稳市", "支持", "获批", "超预期",
            "回暖", "净流入", "政策", "反弹", "提振", "签约", "中标")
NEWS_NEG = ("利空", "减持", "监管", "处罚", "风险", "下滑", "不及预期", "制裁",
            "退市", "亏损", "降温", "承压", "调查", "违约")


def now_bj():
    return datetime.now(TZ)


def day_key(dt=None):
    return (dt or now_bj()).strftime("%Y%m%d")


def hhmm(dt=None):
    return (dt or now_bj()).hour * 100 + (dt or now_bj()).minute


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
    os.replace(tmp, path)


def push_alert(st, dt, kind, text, key, gap=0):
    """盘中研判/机会提示留痕：同日同 key 同内容不重复写入；gap 为同 key 最短推送间隔（秒）。"""
    key = day_key(dt) + ":" + key
    sigs = st.setdefault("alert_sig", {})
    tsv = st.setdefault("alert_ts", {})
    if gap and dt.timestamp() - tsv.get(key, 0) < gap:
        return
    if sigs.get(key) == text:
        return
    sigs[key] = text
    if gap:
        tsv[key] = dt.timestamp()
    al = st.setdefault("alerts", [])
    al.append({"t": dt.strftime("%m-%d %H:%M:%S"), "k": kind, "s": text})
    st["alerts"] = al[-40:]


def fresh_state():
    return {
        "init": INIT_CAPITAL, "cash": INIT_CAPITAL, "positions": [], "closed": [],
        "marks": {}, "daily": [], "news_brief": [], "global_brief": [],
        "alerts": [], "alert_sig": {}, "rec_picks": {},
        "top3": {"t": "", "items": []},
        "regime": "盘前待开", "last_run": "", "note": "",
    }


def fee_buy(amount):
    return round(amount * FEE_BUY, 2)


def fee_sell(amount):
    return round(amount * FEE_SELL, 2)


def round100(n):
    return int(n // 100 * 100)


TRADE_OPEN, TRADE_CLOSE = 925, 1530  # 开仓/交易窗口：09:25–15:30（含集合竞价与盘后定价时段），不再另设 09:35–14:20 子窗口


def is_trading_session(hm=None):
    hm = hm if hm is not None else hhmm()
    return (TRADE_OPEN <= hm <= 1130) or (1300 <= hm <= TRADE_CLOSE)


def quote_time_ok(ts, today, hm=None):
    """行情时间戳须为当日交易时段内且不晚于当前时刻，排除盘后更新等异常时间。"""
    if not ts or len(ts) != 14 or ts[:8] != today:
        return False
    qhm = int(ts[8:10]) * 100 + int(ts[10:12])
    if not is_trading_session(qhm):
        return False
    cur = hm if hm is not None else hhmm()
    return qhm <= cur + 1


def last_trading_day(dt=None):
    dt = dt or now_bj()
    while dt.weekday() >= 5:
        dt -= timedelta(days=1)
    return dt.strftime("%Y%m%d")


# ---------------- 主动查询：行情 / 资金 / 新闻 / 隔夜外盘 ----------------

def live_quotes(codes):
    """腾讯实时行情：现价、涨幅、最高/最低、均价(vwap)、成交额、涨跌停价、行情时间。"""
    codes = list(dict.fromkeys(codes))
    out = {}
    for i in range(0, len(codes), 45):
        batch = codes[i:i + 45]
        q = ",".join(("sh" if c[0] == "6" else "sz" if c[0] in "03" else "bj") + c for c in batch)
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
                    "amount": amt, "volume": vol, "time": f[30],
                    "limit_up": num(47), "limit_down": num(48),
                }
        except Exception:
            continue
    return out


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


# ---------------- 市场情绪分级与仓位 ----------------

def regime_of(emo, snap, news_score, global_rows, archive):
    """综合情绪、主线强度、隔夜外盘、新闻，给出 strong/neutral/weak。"""
    zt, dt, zb = emo.get("zt") or 0, emo.get("dt") or 0, emo.get("zb") or 0
    zbl = round(zb / (zt + zb) * 100, 1) if (zt + zb) else 0
    th = snap.get("th") or []
    top_score = th[0][1] if th else 0
    top_limits = th[0][3] if th else 0
    hist = [archive[k] for k in sorted(archive)[-4:] if k < day_key()]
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
        name, max_new, pos_pct = "强", MAX_DAY_PICKS, 0.80
    elif score <= 0 or dt >= 45 or zbl >= 38 or news_score <= -6:
        name, max_new, pos_pct = "弱", 0, 0.40
    else:
        name, max_new, pos_pct = "中性", 2, 0.55
    return {
        "name": name, "score": score, "max_new": max_new, "pos_pct": pos_pct,
        "zt": zt, "dt": dt, "zb": zb, "zbl": zbl, "prev_zt": round(prev_zt, 1),
        "prev_dt": round(prev_dt, 1), "top_score": top_score, "a50": a50,
        "news": news_score,
    }


# ---------------- 候选池与打分 ----------------

def candidates(snap, quotes, funds):
    """从今日热点方向前 3 主线提取候选：核心层 top/mid + 底部观察区。"""
    themes = (snap.get("th") or [])[:3]
    out = {}
    for ti, t in enumerate(themes):
        name, strength, limits, mtxt = t[0], t[1], t[3], t[5]
        groups = [(t[8] or [], "核心"), (t[10] or [], "人气")]
        if len(t) >= 16:
            groups.append((t[14] or [], "涨幅"))
            groups.append((t[15] or [], "资金"))
        else:
            groups.append((t[10] or [], "观察"))
        for arr, layer in groups:
            for r in arr:
                code = str(r[6] or "")
                if not re.match(r"^(60|00|30)\d{4}$", code):
                    continue  # 排除科创板/北交所/ST
                nm = str(r[0] or "")
                if "ST" in nm.upper() or "退" in nm:
                    continue
                q = quotes.get(code)
                if not q:
                    continue
                fund = funds.get(code, {})
                main = (fund or {}).get("main") or 0
                rec = out.setdefault(code, {
                    "code": code, "name": nm, "themes": [], "strength": strength,
                    "theme_limits": limits, "theme_main": mtxt, "layer": layer,
                    "rank": ti + 1, "main": main, "q": q,
                })
                if name not in rec["themes"]:
                    rec["themes"].append(name)
                if layer == "核心":
                    rec["layer"] = "核心"
                rec["strength"] = max(rec["strength"], strength)
    return list(out.values())


def entry_score(c, reg):
    """开仓综合打分：主线强度 + 资金 + 趋势位置 + 分时承接，扣分回撤/远离均线。"""
    q, main = c["q"], c["main"]
    s = 0.0
    s += min(c["strength"], 100) * 0.12
    s += 10 if c["rank"] == 1 else 6 if c["rank"] == 2 else 3
    s += 8 if c["layer"] == "核心" else 3
    s += min(max(main / 1e8, -3), 3) * 6          # 主力净入每亿 +6 分
    s += min(max(q["chg"], -5), 12) * 0.8          # 强势但不追高
    s += 6 if q["price"] >= q["vwap"] else -12     # 站上均价
    dd = (q["high"] - q["price"]) / q["high"] * 100 if q["high"] else 0
    s -= min(dd, 6) * 2                             # 日内回撤扣分
    s += 4 if q["amount"] >= 20000 else 0           # 成交额≥2亿
    return round(s, 1)


def rank_candidates(cands, reg, snap, today, hm, hold_codes, today_picks, used_theme):
    """严格开仓条件下的候选排序（开仓与机会提示 TOP3 共用同一套过滤）。"""
    ranked = []
    for c in cands:
        q, main = c["q"], c["main"]
        code = c["code"]
        if code in hold_codes or code in today_picks or q["volume"] <= 0 or not quote_time_ok(q["time"], today, hm):
            continue
        chg = q["chg"]
        lim_up = q["limit_up"] or q["prev"] * (1.2 if code.startswith("30") else 1.1)
        if chg >= (lim_up / q["prev"] - 1) * 100 - 0.4:
            continue                                   # 已涨停/接近涨停，买不到
        if chg < 0.8 or chg > (11.5 if code.startswith("30") else 6.8):
            continue                                   # 不追高、不接弱势
        if q["price"] < q["vwap"] * 0.995:
            continue                                   # 跌破均价不接
        if q["amount"] < 3000 or main < 5e6:
            continue                                   # 流动性+主力净入门槛
        dd = (q["high"] - q["price"]) / q["high"] * 100
        if dd > 3.0:
            continue                                   # 日内尖顶回落
        theme = c["themes"][0]
        if used_theme.get(theme, 0) >= 1 and len((snap.get("th") or [])) >= 3:
            continue                                   # 同主线不重复开仓
        ranked.append((entry_score(c, reg), c, theme))
    ranked.sort(key=lambda x: -x[0])
    return ranked


def entry_reason(c, reg):
    q, main = c["q"], c["main"] / 1e8
    return ("%s主线(强度%d/%d涨停)核心票，现价+%.2f%%站上均价、主力净入%+.2f亿，"
            "日内回撤%.1f%%，情绪%s顺势开仓" % (
                "/".join(c["themes"][:2]), c["strength"], c["theme_limits"], q["chg"],
                main, (q["high"] - q["price"]) / q["high"] * 100 if q["high"] else 0,
                reg["name"]))


def exit_reason(p, q, reg, themes_now, funds):
    price, cost = q["price"], p["open_price"]
    ret = price / cost - 1
    dd = (q["high"] - price) / q["high"] if q["high"] else 0
    if ret <= STOP_LOSS:
        return "跌破 -5% 止损线，纪律离场"
    if price <= p.get("open_low", price) * 0.985 and ret < 0:
        return "跌破开仓日低点，承接失效止损"
    if ret >= TAKE_PROFIT:
        return "触及 +8% 止盈目标，落袋为安"
    if ret >= 0.02 and dd >= 0.04 and q["high"] > cost:
        return "冲高回落超 4% 且仍有浮盈，保护利润"
    if p["theme"] not in themes_now and ret < -0.02 and (funds.get(p["code"]) or {}).get("main", 0) < -2e7:
        return "所属主线退潮且主力大幅流出，主动止损"
    if p["hold_days"] >= MAX_HOLD_DAYS:
        return "持有满 %d 个交易日未达目标，时间止损离场" % MAX_HOLD_DAYS
    return ""


# ---------------- 主流程 ----------------

def migrate_fees(st):
    """一次性把旧费率（佣金万2.5/最低5元、无过户费）的存量持仓与闭环重算为新费率，差额退回现金。"""
    if st.get("fee_rev") == 2:
        return st
    refund = 0.0
    for p in st.get("positions", []):
        old = float(p.get("fee") or 0)
        new = fee_buy(p.get("amount") or 0)
        refund += old - new
        p["fee"] = new
    for c in st.get("closed", []):
        old_b, new_b = float(c.get("fee") or 0), fee_buy(c.get("amount") or 0)
        close_amt = c.get("close_amount") or (c.get("close_price") or 0) * (c.get("shares") or 0)
        old_s, new_s = float(c.get("close_fee") or 0), fee_sell(close_amt)
        refund += (old_b - new_b) + (old_s - new_s)
        c["fee"], c["close_fee"] = new_b, new_s
        cost = (c.get("amount") or 0) + new_b
        c["pnl"] = round((c.get("close_amount") or 0) - new_s - cost, 2)
        c["pnl_pct"] = round(c["pnl"] / cost * 100, 2) if cost else 0
    st["cash"] = round(float(st.get("cash") or 0) + refund, 2)
    st["fee_rev"] = 2
    return st


def migrate_alerts(st, quotes=None):
    """一次性给旧版机会提示补上开仓价（按提示当时涨幅与昨收反推参考开仓价），幂等。"""
    by_name = {q.get("name"): q.get("prev") for q in (quotes or {}).values()
               if q.get("name") and q.get("prev")}
    changed = {}
    for a in st.get("alerts", []):
        if a.get("k") != "机会" or "开仓价" in (a.get("s") or ""):
            continue
        m = re.search(r"仍有好机会：([^（]+)（[^）]*现价([+-]\d+\.\d+)%", a.get("s") or "")
        if not m:
            continue
        prev = by_name.get(m.group(1))
        if not prev:
            continue
        px = round(prev * (1 + float(m.group(2)) / 100), 2)
        old = a["s"]
        a["s"] = old.replace("现价", "开仓价%.2f，现价" % px, 1)
        changed[old] = a["s"]
    if changed:
        sigs = st.setdefault("alert_sig", {})
        for k, v in list(sigs.items()):
            if v in changed:
                sigs[k] = changed[v]
    return st


def parse_pick_alert(text):
    """解析机会提示文案，返回 名称/主题/开仓价/现价涨幅/主力净入/评分。"""
    m = re.search(r"仍有好机会：([^（]+)（([^）]*)）", text or "")
    if not m:
        return None
    nm, tail = m.group(1).strip(), m.group(2)
    out = {"name": nm, "theme": "", "price": None, "chg": None, "main": None, "score": None}
    seg = tail.split("，")
    if seg:
        out["theme"] = seg[0].strip()
    mm = re.search(r"开仓价([\d.]+)", tail)
    if mm:
        out["price"] = float(mm.group(1))
    mm = re.search(r"现价([+-][\d.]+)%", tail)
    if mm:
        out["chg"] = float(mm.group(1))
    mm = re.search(r"主力净入([+-][\d.]+)亿", tail)
    if mm:
        out["main"] = float(mm.group(1))
    mm = re.search(r"评分([\d.]+)", tail)
    if mm:
        out["score"] = float(mm.group(1))
    return out


def migrate_recs(st, snap=None, quotes=None):
    """从历史机会提示回填推荐标的（代码/主题/参考价，供热点方向星标与推荐行展示），幂等。"""
    name_code, code_theme = {}, {}
    for t in ((snap or {}).get("th") or []):
        for arr in (t[8] if len(t) > 8 else [], t[10] if len(t) > 10 else [],
                    t[14] if len(t) > 14 else [], t[15] if len(t) > 15 else []):
            for r in arr:
                if len(r) > 6 and r[0] and r[6]:
                    name_code[str(r[0])] = str(r[6])
                    code_theme.setdefault(str(r[6]), str(t[0]))
    for it in ((st.get("top3") or {}).get("items") or []):
        if it.get("name") and it.get("code"):
            name_code.setdefault(str(it["name"]), str(it["code"]))
    qmap = {str(k): v for k, v in (quotes or {}).items() if isinstance(v, dict)}
    for c, q in qmap.items():
        if q.get("name"):
            name_code.setdefault(str(q["name"]), c)
    for nm, c in list((st.get("rec_codebook") or {}).items()):
        if c:
            name_code.setdefault(str(nm), str(c))
    year = now_bj().year
    book = st.setdefault("rec_codebook", {})
    recs = st.setdefault("rec_picks", {})
    for a in st.get("alerts", []):
        if a.get("k") != "机会":
            continue
        info = parse_pick_alert(a.get("s"))
        if not info:
            continue
        nm = info["name"]
        tm = re.match(r"(\d\d)-(\d\d) ", a.get("t") or "")
        day = "%04d%s%s" % (year, tm.group(1), tm.group(2)) if tm else day_key(now_bj())
        arr = recs.setdefault(day, [])
        code = name_code.get(nm) or book.get(nm) or ""
        if code:
            book[nm] = code
        keys = {code, nm} if code else {nm}
        rec = next((x for x in arr if x.get("code") in keys or x.get("name") == nm), None)
        if rec is None:
            rec = {"code": code, "name": nm, "t": a.get("t", "")}
            arr.append(rec)
        elif code and not rec.get("code"):
            rec["code"] = code
        if not rec.get("t"):
            rec["t"] = a.get("t", "")
        # 主题/参考价优先取提示文案，其次按快照板块归属与实时行情补全
        if info["theme"]:
            rec["theme"] = info["theme"]
        elif not rec.get("theme"):
            rec["theme"] = code_theme.get(code, "")
        if info["price"] is not None:
            rec["price"] = info["price"]
        if info["chg"] is not None:
            rec["chg"] = info["chg"]
        if info["main"] is not None:
            rec["main"] = info["main"]
        if info["score"] is not None:
            rec["score"] = info["score"]
        if not rec.get("theme"):
            rec["theme"] = code_theme.get(code, "")
        if rec.get("price") is None and code in qmap:
            rec["price"] = round(qmap[code].get("price") or 0, 2) or None
    # TOP3 为当轮最新机会候选，同步进推荐池（避免提示被后续研判挤出 40 条后丢失）
    t3 = st.get("top3") or {}
    if t3.get("items"):
        tm3 = re.match(r"(\d\d)-(\d\d) (\d\d):(\d\d)", t3.get("t") or "")
        day3 = "%04d%s%s" % (year, tm3.group(1), tm3.group(2)) if tm3 else day_key(now_bj())
        arr3 = recs.setdefault(day3, [])
        for it in t3["items"]:
            code, nm = str(it.get("code") or ""), str(it.get("name") or "")
            if not code or not nm:
                continue
            book.setdefault(nm, code)
            rec = next((x for x in arr3 if x.get("code") == code or x.get("name") == nm), None)
            if rec is None:
                rec = {"code": code, "name": nm, "t": t3.get("t", "").replace("-", "-") if tm3 else ""}
                if tm3:
                    rec["t"] = "%s-%s %s:%s" % (tm3.group(1), tm3.group(2), tm3.group(3), tm3.group(4))
                arr3.append(rec)
            rec["code"] = code
            rec["name"] = nm
            if it.get("theme"):
                rec["theme"] = it["theme"]
            if it.get("price") is not None:
                rec["price"] = it["price"]
            if it.get("chg") is not None:
                rec["chg"] = it["chg"]
            if it.get("main") is not None:
                rec["main"] = it["main"]
            if it.get("score") is not None:
                rec["score"] = it["score"]
    return st


def run(snap_path="market_latest.json", archive_path="archive.json", state_path=STATE_PATH):
    snap = load_json(snap_path, {})
    archive = load_json(archive_path, {})
    st = load_json(state_path, None) or fresh_state()
    if st.get("init") != INIT_CAPITAL:
        st = fresh_state()
    migrate_fees(st)

    dt = now_bj()
    today = day_key(dt)
    hm = hhmm(dt)
    trade_now = dt.weekday() < 5 and is_trading_session(hm)
    st["last_run"] = dt.strftime("%Y-%m-%d %H:%M:%S")

    news_score, news_brief = fetch_news()
    global_rows = fetch_global()
    emo = live_emotion(snap)
    reg = regime_of(emo, snap, news_score, global_rows, archive)
    st["news_brief"] = news_brief
    st["global_brief"] = global_rows
    st["regime"] = reg["name"] + " · 情绪分%d · 涨停%d/跌停%d/炸板%d(%.0f%%) · 新闻%d" % (
        reg["score"], reg["zt"], reg["dt"], reg["zb"], reg["zbl"], news_score)

    # 需要行情的代码：持仓 + 主线候选
    hold_codes = [p["code"] for p in st["positions"]]
    cand_hint = []
    for t in (snap.get("th") or [])[:3]:
        for arr in (t[8] or [], t[10] or [], t[14] if len(t) >= 16 else [], t[15] if len(t) >= 16 else []):
            cand_hint.extend(str(r[6] or "") for r in arr if len(r) > 6)
    codes = list(dict.fromkeys([c for c in hold_codes + cand_hint if re.match(r"^(60|00|30)\d{4}$", c)]))
    quotes = live_quotes(codes)
    migrate_alerts(st, quotes)
    migrate_recs(st, snap, quotes)
    funds = fm.fetch_funds(list(dict.fromkeys(hold_codes + [c["code"] for c in candidates(snap, quotes, {})])))
    # 同步候选资金
    cands = candidates(snap, quotes, funds)

    # 1) 持仓检查与卖出闭环
    if trade_now and st["positions"]:
        themes_now = [t[0] for t in (snap.get("th") or [])[:5]]
        for p in list(st["positions"]):
            q = quotes.get(p["code"])
            if not q or q["volume"] <= 0 or not quote_time_ok(q["time"], today, hm):
                continue
            p["hold_days"] = max(0, (dt.date() - datetime.strptime(p["open_date"], "%Y%m%d").date()).days)
            # T+1：当日买入不可卖；停牌/跌停无法成交跳过
            if p["hold_days"] < 1:
                continue
            limit_dn = q["limit_down"] or q["prev"] * (0.8 if p["code"].startswith("30") else 0.9)
            if q["price"] <= limit_dn * 1.001:
                continue
            # 尾盘时间止损只在 14:30 后触发
            reason = exit_reason(p, q, reg, themes_now, funds)
            if reason and ("时间止损" not in reason or hm >= 1430):
                proceeds = q["price"] * p["shares"]
                cost = p["amount"] + p["fee"]
                sfee = fee_sell(proceeds)
                pnl = round(proceeds - sfee - cost, 2)
                closed = dict(p)
                closed.update({
                    "close_time": dt.strftime("%Y%m%d%H%M%S"),
                    "close_date": today, "close_price": q["price"], "close_chg": q["chg"],
                    "close_amount": round(proceeds, 2), "close_fee": sfee,
                    "pnl": pnl, "pnl_pct": round(pnl / cost * 100, 2),
                    "reason": reason, "hold_days": p["hold_days"],
                })
                st["closed"].append(closed)
                st["cash"] = round(st["cash"] + proceeds - sfee, 2)
                st["positions"].remove(p)

    # 2) 开仓判断（严格窗口 + 情绪 + 条件）
    taken = []
    entry_window = TRADE_OPEN <= hm <= TRADE_CLOSE
    day_code = last_trading_day(dt)
    today_picks = [x["code"] for x in (st["marks"].get(day_code) or [])]
    snap_fresh = snap.get("td") == dt.strftime("%m-%d")  # 主线快照必须是当日
    used_theme = {}
    for p in st["positions"]:
        used_theme[p["theme"]] = used_theme.get(p["theme"], 0) + 1
    ranked = (rank_candidates(cands, reg, snap, today, hm, hold_codes, today_picks, used_theme)
              if trade_now else [])
    if trade_now and ranked:
        # 机会提示 TOP3：按开仓评分排序的当前最优前三（随轮次更新时间）
        st["top3"] = {"t": dt.strftime("%m-%d %H:%M"), "items": [
            {"code": c["code"], "name": c["name"], "theme": th,
             "price": c["q"]["price"], "chg": c["q"]["chg"],
             "main": round(c["main"] / 1e8, 2), "score": round(sc, 1)}
            for sc, c, th in ranked[:3]]}
    if trade_now and entry_window and reg["max_new"] > 0 and snap_fresh:
        # 主线退潮/跌停过多直接空仓
        if reg["dt"] >= 42 or reg["zbl"] >= 35 or reg["name"] == "弱":
            st["note"] = "情绪%s，严格执行空仓纪律，不开新仓" % reg["name"]
        else:
            held_value = sum((quotes.get(p["code"], {}).get("price") or p["open_price"]) * p["shares"]
                             for p in st["positions"])
            max_total = INIT_CAPITAL * reg["pos_pct"]
            total_asset = st["cash"] + held_value
            room = max(0.0, min(st["cash"], max_total - held_value, total_asset * reg["pos_pct"] - held_value))
            slot = min(reg["max_new"] - len(today_picks), MAX_POSITIONS - len(st["positions"]))
            per_order = INIT_CAPITAL * (0.32 if reg["name"] == "强" else 0.25)
            for sc, c, theme in ranked:
                if len(taken) >= slot or room < 10000:
                    break
                q = c["q"]
                budget = min(per_order, room, st["cash"] * 0.9)
                shares = round100(budget / q["price"])
                if shares < 100:
                    continue
                amount = round(shares * q["price"], 2)
                if amount + fee_buy(amount) > st["cash"]:
                    continue
                f = fee_buy(amount)
                st["cash"] = round(st["cash"] - amount - f, 2)
                rec = {
                    "code": c["code"], "name": c["name"], "theme": theme,
                    "open_date": today,
                    "open_time": dt.strftime("%Y%m%d%H%M%S"),
                    "open_price": q["price"], "open_chg": q["chg"],
                    "shares": shares, "amount": amount, "fee": f,
                    "open_low": q["low"], "score": sc,
                    "logic": entry_reason(c, reg), "hold_days": 0,
                }
                st["positions"].append(rec)
                taken.append(rec)
                today_picks.append(c["code"])
                used_theme[theme] = used_theme.get(theme, 0) + 1
                room -= amount + f
            st["marks"][day_code] = [
                {"code": r["code"], "name": r["name"], "logic": r["logic"]} for r in taken
            ] + (st["marks"].get(day_code) or [])
            if taken:
                st["note"] = "开仓 %s；情绪%s，仓位按纪律控制" % (
                    "、".join(r["name"] for r in taken), reg["name"])
            elif slot <= 0 or room < 10000:
                st["note"] = "仓位/额度已满（持仓%d只），按纪律不开新仓" % len(st["positions"])
            else:
                st["note"] = "情绪%s，未找到同时满足主线/资金/均价/回撤条件的标的，空仓等待" % reg["name"]

    elif not trade_now:
        st["note"] = "非交易时段：仅更新盘面研判与持仓状态，不产生交易"
    elif not entry_window:
        st["note"] = "非开仓窗口（09:25–15:30）：仅跟踪持仓"
    elif reg["max_new"] == 0:
        st["note"] = "情绪%s，严格执行空仓纪律，不开新仓" % reg["name"]
    elif not snap_fresh:
        st["note"] = "当日主线快照尚未更新，等待下一轮再评估开仓"

    # 满仓/额度不足时仍有达标好机会：按 TOP3 逐只提示，不开仓（09:25–15:30 开仓窗口内均适用，每只30分钟内最多一条）
    if trade_now and snap_fresh and ranked and reg["max_new"] > 0 and reg["dt"] < 42 and reg["zbl"] < 35:
        held_v = sum((quotes.get(p["code"], {}).get("price") or p["open_price"]) * p["shares"]
                     for p in st["positions"])
        tot_v = st["cash"] + held_v
        cap_v = INIT_CAPITAL * reg["pos_pct"]
        room2 = max(0.0, min(st["cash"], cap_v - held_v, tot_v * reg["pos_pct"] - held_v))
        slot2 = min(reg["max_new"] - len(today_picks), MAX_POSITIONS - len(st["positions"]))
        if slot2 <= 0 or room2 < 10000:
            held_now = set(hold_codes) | {r["code"] for r in taken}
            for sc, c, th in [x for x in ranked if x[0] >= 36 and x[1]["code"] not in held_now][:3]:
                q = c["q"]
                recs = st.setdefault("rec_picks", {}).setdefault(today, [])
                pick = {"code": c["code"], "name": c["name"], "theme": th,
                        "price": q["price"], "chg": round(q["chg"], 2),
                        "main": round(c["main"] / 1e8, 2), "score": sc}
                old = next((x for x in recs if x.get("code") == c["code"]), None)
                if old is None:
                    old = {"t": dt.strftime("%m-%d %H:%M:%S")}
                    recs.append(old)
                old.update(pick)
                push_alert(st, dt, "机会", "仓位/额度已满（持仓%d只）仍有好机会：%s（%s，开仓价%.2f，现价%+.2f%%，主力净入%+.2f亿，评分%.1f），仅提示不追仓" % (
                    len(st["positions"]), c["name"], th, q["price"], q["chg"], c["main"] / 1e8, sc),
                    "pick:" + c["code"], gap=1800)

    # 盘中研判留痕：情绪转弱 / 午后无新增开仓的一句话分析（标注具体时间）
    if trade_now:
        weak_now = reg["name"] == "弱" or reg["dt"] >= 42 or reg["zbl"] >= 35
        if weak_now:
            push_alert(st, dt, "情绪", "情绪转弱：涨停%d/跌停%d/炸板率%.0f%%，%s" % (
                reg["zt"], reg["dt"], reg["zbl"],
                "持仓按止损纪律防守，不开新仓" if st["positions"] else "严格执行空仓，不逆势接力"),
                "weak:%d:%d" % (hm // 30, reg["score"]))
        elif hm >= 1300 and not taken:
            th0 = (snap.get("th") or [None])[0]
            top_name = th0[0] if th0 else "--"
            top_str = th0[1] if th0 else "--"
            push_alert(st, dt, "研判", "午后%s情绪（涨停%d/跌停%d/炸板率%.0f%%，主线%s强度%s），持仓%d只按纪律跟踪，无新增开仓" % (
                reg["name"], reg["zt"], reg["dt"], reg["zbl"], top_name, top_str,
                len(st["positions"])), "pm:%d" % (hm // 30))

    # 3) 持仓盯市（供前端展示浮盈）
    for p in st["positions"]:
        q = quotes.get(p["code"])
        if q:
            p["mark_price"] = q["price"]
            p["mark_chg"] = q["chg"]
            # 当日新开仓按开仓成本计当日盈亏，隔夜持仓按昨收计（与券商口径一致）
            if p["open_date"] == today:
                p["day_chg"] = round((q["price"] / p["open_price"] - 1) * 100, 2)
                p["day_pnl"] = round((q["price"] - p["open_price"]) * p["shares"], 2)
            else:
                p["day_chg"] = q["chg"]
                p["day_pnl"] = round((q["price"] - q["prev"]) * p["shares"], 2)
            # 持仓「盈亏」不含手续费（与券商持仓口径一致），手续费在成交时从现金扣除
            p["mark_pnl"] = round((q["price"] - p["open_price"]) * p["shares"], 2)
            p["mark_pct"] = round((q["price"] / p["open_price"] - 1) * 100, 2)

    # 4) 每日情绪与决策留痕
    daily = {"date": today, "regime": reg["name"], "score": reg["score"],
             "zt": reg["zt"], "dt": reg["dt"], "zbl": reg["zbl"],
             "news": news_score, "note": st["note"]}
    if st["daily"] and st["daily"][-1]["date"] == today:
        st["daily"][-1] = daily
    else:
        st["daily"].append(daily)

    if not trade_now:
        sig = [today, st["regime"], st["note"], len(st["positions"]), len(st["closed"])]
        if st.get("idle_sig") == sig:
            print("[%s] 非交易时段状态无变化，跳过写盘 | %s" % (st["last_run"], st["regime"]), flush=True)
            return st
        st["idle_sig"] = sig
    else:
        st.pop("idle_sig", None)
    save_json(state_path, st)
    hold = sum((p.get("mark_price") or p["open_price"]) * p["shares"] for p in st["positions"])
    print("[%s] 情绪%s(分%d) 涨停%s/跌停%s 新闻%s | 现金%.0f 持仓%d只 市值%.0f 总资产%.0f | %s" % (
        st["last_run"], reg["name"], reg["score"], reg["zt"], reg["dt"], news_score,
        st["cash"], len(st["positions"]), hold, st["cash"] + hold, st["note"]), flush=True)
    return st


if __name__ == "__main__":
    run(sys.argv[1] if len(sys.argv) > 1 else "market_latest.json",
        sys.argv[2] if len(sys.argv) > 2 else "archive.json",
        sys.argv[3] if len(sys.argv) > 3 else STATE_PATH)
