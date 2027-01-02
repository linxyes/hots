#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
盘面雷达数据抓取：重要指数 / 同花顺热榜 / 东财人气榜 / 资金流 -> market_latest.json
数据源：新浪行情与资金流、腾讯行情、同花顺热榜、东方财富人气榜
"""
import requests, json, re, time, sys, os
from datetime import datetime, timedelta, timezone
from concurrent.futures import ThreadPoolExecutor

UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0 Safari/537.36"
THS_HEAD = {"User-Agent": "Mozilla/5.0", "Referer": "https://eq.10jqka.com.cn/"}
SINA_HEAD = {"User-Agent": "Mozilla/5.0", "Referer": "https://finance.sina.com.cn/"}
BJ_TZ = timezone(timedelta(hours=8))
NOW = lambda: datetime.now(BJ_TZ).strftime("%Y-%m-%d %H:%M:%S")


def _req(method, url, headers=None, retries=2, timeout=15, **kw):
    last = None
    for _ in range(retries + 1):
        try:
            r = method(url, headers=headers or SINA_HEAD, timeout=timeout, **kw)
            if r.status_code == 200:
                return r
            last = RuntimeError("HTTP %s" % r.status_code)
        except Exception as e:
            last = e
        time.sleep(0.4)
    raise last


def get(url, headers=None, retries=2, timeout=15, **kw):
    return _req(requests.get, url, headers, retries, timeout, **kw)


def post(url, headers=None, retries=2, timeout=15, **kw):
    return _req(requests.post, url, headers, retries, timeout, **kw)


def short(s):
    return re.sub(r",?\s*(Inc\.?|Corp\.?|Corporation|Ltd\.?)$", "", str(s or "")).strip()


def fmt_amt(v):
    """元 -> 亿/万"""
    if v is None:
        return "--"
    a = abs(v)
    if a >= 1e8:
        return ("+" if v > 0 else "-" if v < 0 else "") + ("%.2f亿" % (a / 1e8))
    if a >= 1e4:
        return ("+" if v > 0 else "-" if v < 0 else "") + ("%.0f万" % (a / 1e4))
    return "%+.0f元" % v if v else "0"


# ---------------- 1. 指数 ----------------
def _fetch_indices_sina():
    """新浪主源：指数 + 外盘（GitHub Actions 海外 runner 常被 403，失败由 fetch_indices 切腾讯）。"""
    codes = ["s_sh000001", "s_sz399006", "sh000001",
             "gb_ixic", "znb_KOSPI", "int_hangseng",
             "hf_CHA50CFD", "hf_OIL", "hf_GC", "hf_SI", "hf_CAD"]
    r = get("https://hq.sinajs.cn/list=" + ",".join(codes), headers=SINA_HEAD)
    r.encoding = "gbk"
    raw = {}
    for line in r.text.split(";"):
        m = re.match(r'var hq_str_(\w+)="(.*)"', line.strip())
        if m:
            raw[m.group(1)] = m.group(2).split(",")

    def num(x):
        try: return float(x)
        except Exception: return 0.0

    out = []
    def add(key, name, sub, value, pct, unit="", digits=2, note=""):
        out.append({"key": key, "group": "global", "name": name, "sub": sub, "value": value,
                    "pct": round(pct, 2), "unit": unit, "digits": digits, "note": note})

    # 美股/韩股/日股/港股
    f = raw.get("gb_ixic", [])
    if len(f) > 4:
        price, chg, pct = num(f[1]), num(f[4]), num(f[2])
        if pct == 0 and chg:
            pct = chg / (price - chg) * 100 if price - chg else 0
        add("ndx", "纳斯达克", "美股 · 综合指数", round(price, 2), pct)
    f = raw.get("znb_KOSPI", [])
    if len(f) > 3:
        add("kospi", "韩国 KOSPI", "韩股 · 首尔综指", round(num(f[1]), 2), num(f[3]))
    f = raw.get("int_hangseng", [])
    if len(f) > 3:
        add("hsi", "恒生指数", "港股 · 主板", round(num(f[1]), 2), num(f[3]))
    # 外盘期货/期指
    specs = [("hf_CHA50CFD", "a50", "富时中国A50期指", "新加坡 · 夜盘", "", 2),
             ("hf_OIL", "brent", "布伦特原油", "ICE · 美元/桶", "$", 2),
             ("hf_GC", "gold", "COMEX黄金", "美元/盎司", "$", 2),
             ("hf_SI", "silver", "COMEX白银", "美元/盎司", "$", 3),
             ("hf_CAD", "copper", "伦铜", "LME · 美元/吨", "$", 1)]
    for key, k, name, sub, unit, dg in specs:
        f = raw.get(key, [])
        if len(f) > 8:
            price, prev = num(f[0]), num(f[7])
            pct = (price / prev - 1) * 100 if prev else 0
            add(k, name, sub, round(price, dg), pct, unit, dg)

    # A 股指数
    f = raw.get("s_sh000001", [])
    trade_date = ""
    if len(f) > 3:
        add("sh", "上证指数", "A股 · 沪市", num(f[1]), num(f[3]))
    f = raw.get("s_sz399006", [])
    if len(f) > 3:
        add("cyb", "创业板指", "A股 · 成长", num(f[1]), num(f[3]))
    # 交易日取 sh000001 完整行情
    f = raw.get("sh000001", [])
    if len(f) > 31:
        trade_date = f[30]
    return out, trade_date, raw


def _tx_hf(code):
    """腾讯外盘期货：字段与新浪 hf_ 同构（0=价, 7=昨收），返回 (price, pct) 或 None。"""
    try:
        r = get("https://qt.gtimg.cn/q=" + code, headers={"User-Agent": UA}, timeout=10)
        r.encoding = "gbk"
        body = r.text.split('="', 1)[1].rsplit('"', 1)[0]
        f = body.split(",")
        price, prev = float(f[0]), float(f[7])
        if prev <= 0 or price <= 0:
            return None
        return price, (price / prev - 1) * 100
    except Exception:
        return None


def _fetch_indices_tencent():
    """腾讯备源（新浪在 GitHub 海外 runner 被 403 时兜底）：
    A 股指数 / 纳指 / 恒指 / 外盘期货；KOSPI 腾讯无源直接跳过，不因单一品种缺失影响整轮快照。"""
    out = []

    def add(key, name, sub, value, pct, unit="", digits=2):
        out.append({"key": key, "group": "global", "name": name, "sub": sub, "value": value,
                    "pct": round(pct, 2), "unit": unit, "digits": digits, "note": ""})

    q = fetch_tencent(["sh000001", "sz399006", "usIXIC", "hkHSI"])
    if "usIXIC" in q:
        add("ndx", "纳斯达克", "美股 · 综合指数", round(q["usIXIC"]["price"], 2), q["usIXIC"]["chg"])
    if "hkHSI" in q:
        add("hsi", "恒生指数", "港股 · 主板", round(q["hkHSI"]["price"], 2), q["hkHSI"]["chg"])
    for key, code, name, sub, unit, dg in [
            ("a50", "hf_CHA50CFD", "富时中国A50期指", "新加坡 · 夜盘", "", 2),
            ("brent", "hf_OIL", "布伦特原油", "ICE · 美元/桶", "$", 2),
            ("gold", "hf_GC", "COMEX黄金", "美元/盎司", "$", 2),
            ("silver", "hf_SI", "COMEX白银", "美元/盎司", "$", 3),
            ("copper", "hf_CAD", "伦铜", "LME · 美元/吨", "$", 1)]:
        r = _tx_hf(code)
        if r:
            add(key, name, sub, round(r[0], dg), r[1], unit, dg)
    if "sh000001" in q:
        add("sh", "上证指数", "A股 · 沪市", q["sh000001"]["price"], q["sh000001"]["chg"])
    if "sz399006" in q:
        add("cyb", "创业板指", "A股 · 成长", q["sz399006"]["price"], q["sz399006"]["chg"])
    trade_date = ""
    t = (q.get("sh000001") or {}).get("time") or ""
    if len(t) >= 8 and t[:8].isdigit():
        trade_date = "%s-%s-%s" % (t[:4], t[4:6], t[6:8])
    return out, trade_date, {}


def fetch_indices():
    """指数与全球资产：新浪失败/403 → 腾讯备源；两源都挂由 main 兜底（不阻塞整轮快照）。"""
    try:
        out, trade_date, raw = _fetch_indices_sina()
        if out:
            return out, trade_date, raw
        print("indices 新浪返回空，切腾讯备源", flush=True)
    except Exception as e:
        print("indices 新浪失败，切腾讯备源: %s" % e, flush=True)
    return _fetch_indices_tencent()


# ---------------- 3. 同花顺热榜 ----------------
def parse_pop(pop, chg):
    """返回 (连板数, 是否涨停, 展示标签)；仅「N天N板」/「N连板」算真连板，N天M板(N≠M)为区间累计涨停按首板计"""
    pop = (pop or "").strip()
    if pop:
        m = re.search(r"(\d+)天(\d+)板", pop)
        if m:
            d, b = int(m.group(1)), int(m.group(2))
            if d == b:
                return b, True, pop
            return 1, True, "首板涨停"
        if "首板" in pop:
            return 1, True, "首板涨停"
        m = re.search(r"(\d+)连板", pop)
        if m:
            return int(m.group(1)), True, pop
    if chg >= 9.8:
        return 1, True, "涨停"
    return 0, False, ""


def fetch_ths():
    base = "https://dq.10jqka.com.cn/fuyao/hot_list_data/out/hot_list/v1"
    urls = {
        "h1": base + "/stock?stock_type=a&type=hour&list_type=normal",
        "d1": base + "/stock?stock_type=a&type=day&list_type=normal",
        "concept": base + "/plate?type=concept",
        "industry": base + "/plate?type=industry",
        "hk": base + "/stock?stock_type=hk&type=day&list_type=normal",
        "usa": base + "/stock?stock_type=usa&type=day&list_type=normal",
    }
    out = {}
    with ThreadPoolExecutor(6) as ex:
        futs = {k: ex.submit(get, u, THS_HEAD) for k, u in urls.items()}
        for k, fu in futs.items():
            try:
                out[k] = fu.result().json().get("data", {}) or {}
            except Exception as e:
                print("ths %s 失败: %s" % (k, e), flush=True)
                out[k] = {}
    def stock(x):
        tag = x.get("tag") or {}
        chg = round(float(x.get("rise_and_fall") or 0), 2)
        pop = tag.get("popularity_tag") or ""
        boards, islim, label = parse_pop(pop, chg)
        return {"code": x.get("code", ""), "name": x.get("name", ""), "rank": int(x.get("order") or 0),
                "chg": chg, "rate": x.get("rate") or "", "pop": pop, "label": label,
                "boards": boards, "is_limit": islim, "concepts": tag.get("concept_tag") or []}
    def plate(x):
        zt_raw = x.get("tag") or ""
        m = re.search(r"(\d+)家涨停", zt_raw)
        return {"rank": int(x.get("order") or 0), "code": x.get("code", ""), "name": x.get("name", ""),
                "chg": round(float(x.get("rise_and_fall") or 0), 2), "zt": int(m.group(1)) if m else 0,
                "heat": float(x.get("rate") or 0), "hot": x.get("hot_tag") or "", "zt_raw": zt_raw,
                "etf": x.get("etf_name") or ""}
    def ov(x):
        return {"rank": int(x.get("order") or 0), "code": x.get("code", ""), "name": x.get("name", ""),
                "chg": round(float(x.get("rise_and_fall") or 0), 2)}
    res = {
        "h1": [stock(x) for x in out["h1"].get("stock_list", [])],
        "d1": [stock(x) for x in out["d1"].get("stock_list", [])],
        "concept": [plate(x) for x in out["concept"].get("plate_list", [])],
        "industry": [plate(x) for x in out["industry"].get("plate_list", [])],
        "hk": [ov(x) for x in out["hk"].get("stock_list", [])],
        "usa": [ov(x) for x in out["usa"].get("stock_list", [])],
    }
    return res


# ---------------- 主线题材关键词组（聚类与涨停原因题材判定共用） ----------------
GROUP_RULES = [
    ("机器人", ["机器人", "人形机器人", "减速器", "灵巧手", "伺服", "机器视觉", "丝杠", "谐波", "宇树"]),
    ("AI应用", ["AI应用", "人工智能", "AIGC", "大模型", "MLOps", "ChatGPT", "智能体", "多模态", "Sora", "AI手机", "AI眼镜"]),
    ("算力硬件", ["CPO", "光模块", "光通信", "光纤", "算力", "数据中心", "液冷", "服务器", "PCB", "铜连接", "交换机"]),
    ("芯片存储", ["芯片", "半导体", "存储", "光刻", "先进封装", "HBM", "芯片概念", "晶圆", "第三代半导体"]),
    ("网络安全", ["网络安全", "数据安全", "信创", "国产操作系统", "国产软件", "华为鲲鹏", "华为昇腾", "电子身份证", "密码", "财税数字化", "数据要素"]),
    ("量子科技", ["量子科技", "量子计算", "量子通信"]),
    ("数字货币", ["数字货币", "跨境支付", "稳定币", "移动支付", "区块链", "Web3.0"]),
    ("创新药", ["创新药", "医药", "生物", "CXO", "医疗", "疫苗", "减肥药", "中药", "化学制药"]),
    ("消费", ["消费", "旅游", "零售", "食品", "啤酒", "冰雪", "预制菜", "IP经济", "潮玩", "免税"]),
    ("汽车", ["汽车", "新能源车", "锂电", "电池", "无人驾驶", "整车", "汽车零部件"]),
    ("卫星军工", ["卫星导航", "卫星互联网", "商业航天", "军工", "低空经济", "无人机"]),
    ("金融", ["券商", "银行", "保险", "多元金融", "房地产"]),
]

# 跨行业子串误命中排除：如「消费电子概念」属电子/科技，不能归到大消费（预制菜/旅游/食品）组
TAG_EXCLUDE = {
    "消费": ("消费电子", "电子消费", "消费级", "消费类"),
}

def kw_hit(tag, key, kws):
    """题材关键词命中并排除跨行业串味标签"""
    t = str(tag or "")
    if any(bad in t for bad in TAG_EXCLUDE.get(key, ())):
        return False
    return any(k in t for k in kws)

def is_theme_tag(t, concept_board=None, industry_map=None):
    """涨停原因题材词：命中题材组或板块榜才算有效题材，避免个股描述词污染"""
    if any(kw_hit(t, _k, kws) for _k, kws in GROUP_RULES):
        return True
    return bool((concept_board and t in concept_board) or (industry_map and t in industry_map))


def is_st_name(name):
    """ST / *ST / SST 等风险警示股判定：不抓取、不展示"""
    return bool(re.match(r"^(?:S?\*?ST|SST)", str(name or "").strip()))


# ---------------- 3b. 涨停池（同花顺 limit_up_pool：涨停原因 + 当日真实涨停） ----------------
def fetch_limit_reasons(days=6):
    """返回 (reason_map, limit_pool, limit_rows)
    reason_map: 近若干自然日涨停原因题材词 {code: [题材词...]}，用于题材聚类
    limit_pool: 最近一个有数据的交易日涨停池 {code: {"boards": int, "label": str}}，用于判定「今日真涨停」
    limit_rows: 当日涨停池完整信息 {code: {"name","chg","boards","label","reasons"}}，供主线并入榜外涨停票
    失败静默降级为空，不影响其他模块
    """
    base = "https://data.10jqka.com.cn/dataapi/limit_up/limit_up_pool"
    field = "199112,10,9001,330323,330324,330325,9002,330329,133971,133970,1968584,3475914,9003,9004"
    today = datetime.now(timezone(timedelta(hours=8))).date()
    dates = [(today - timedelta(days=i)).strftime("%Y%m%d") for i in range(days)]
    head = {"User-Agent": "Mozilla/5.0", "Referer": "https://data.10jqka.com.cn/"}

    def one(ds):
        # 只抓取非 ST 涨停（ST 池不抓、不展示）
        u = "%s?page=1&limit=200&field=%s&filter=HS,GEM2STAR&order_field=330324&order_type=0&date=%s" % (
            base, field, ds)
        try:
            j = get(u, headers=head, retries=1, timeout=12).json()
            return [x for x in ((j.get("data") or {}).get("info") or [])
                    if x.get("code") and not is_st_name(x.get("name"))]
        except Exception:
            return []

    out, pool, rows_today = {}, {}, {}
    with ThreadPoolExecutor(6) as ex:
        # ex.map 按日期顺序返回，第一个非空即最近交易日（周末/节假日自动回退）
        for rows in ex.map(one, dates):
            if rows and not pool:
                for x in rows:
                    code = x.get("code", "")
                    if not code:
                        continue
                    b, islim, label = parse_pop(x.get("high_days") or "",
                                                float(x.get("change_rate") or 0))
                    pool[code] = {"boards": b if islim else 1, "label": label or "涨停"}
                    reasons = []
                    for k in re.split(r"[+＋、,，/]", x.get("reason_type") or ""):
                        k = k.strip()
                        if k and k not in reasons:
                            reasons.append(k)
                    rows_today[code] = {"code": code, "name": x.get("name") or "", "chg": float(x.get("change_rate") or 0),
                                        "boards": b if islim else 1, "label": label or "涨停",
                                        "high_days": x.get("high_days") or "", "reasons": reasons}
            for x in rows:
                code, reason = x.get("code", ""), x.get("reason_type") or ""
                if not code or not reason:
                    continue
                arr = out.setdefault(code, [])
                for k in re.split(r"[+＋、,，/]", reason):
                    k = k.strip()
                    if k and k not in arr:
                        arr.append(k)
    return out, pool, rows_today


def fetch_block_limit_stocks():
    """涨停板块成分股：{板块名: [{"code","name","chg","boards","label","fbt"}]}
    来自同花顺涨停板块榜 block_top，与概念/行业榜的「涨停家数」同源，精确对齐板块涨停名单。
    只取非 ST 涨停（ST 不抓、不展示），并使概念/行业榜涨停家数与之一致。
    失败静默降级为空。
    """
    base = "https://data.10jqka.com.cn/dataapi/limit_up/block_top?filter=HS,GEM2STAR&page=1&limit=100"
    head = {"User-Agent": "Mozilla/5.0", "Referer": "https://q.10jqka.com.cn/"}
    out = {}
    try:
        j = get(base, headers=head, retries=1, timeout=12).json()
    except Exception:
        return {}
    for p in (j.get("data") or []):
        nm = p.get("name")
        if not nm:
            continue
        arr = out.setdefault(nm, [])
        seen = {x["code"] for x in arr}
        for s in (p.get("stock_list") or []):
            code = str(s.get("code") or "")
            if not code or code in seen or is_st_name(s.get("name")):
                continue
            seen.add(code)
            hd = s.get("high") or ""
            chg = round(float(s.get("change_rate") or 0), 2)
            b, islim, label = parse_pop(hd, chg)
            fbt = kpl_ep_to_hhmmss(float(s.get("first_limit_up_time") or 0))
            arr.append({"code": code, "name": s.get("name") or "", "chg": chg,
                        "boards": b if islim else 1, "label": label or "涨停", "fbt": fbt})
    return out


def apply_limit_state(ths, pool):
    """涨停状态一律以同花顺当日涨停池为准；热度榜的 popularity_tag 是历史连板标签，不能当今日涨停"""
    for key in ("h1", "d1"):
        for x in ths[key]:
            p = pool.get(x["code"])
            if p:
                x["is_limit"], x["boards"], x["label"] = True, p["boards"], p["label"]
            else:
                x["is_limit"], x["boards"], x["label"] = False, 0, ""


# ---------------- 4. 东财人气榜 ----------------
def fetch_em():
    try:
        r = post("https://emappdata.eastmoney.com/stockrank/getAllCurrentList",
                 json={"appId": "appId01", "globalId": "786e4c21-70dc-435a-93bb-38",
                       "marketType": "", "pageNo": 1, "pageSize": 100},
                 headers={"User-Agent": UA, "Content-Type": "application/json"}, timeout=15)
        data = r.json().get("data") or []
    except Exception as e:
        print("东财人气榜失败: %s" % e, flush=True)
        return []
    out = []
    for x in data:
        sc = x.get("sc", "")
        if len(sc) >= 8:
            out.append({"code": sc[2:], "sc": sc, "rank": int(x.get("rk") or 0)})
    out.sort(key=lambda z: z["rank"])
    return out


# ---------------- 5. 腾讯行情 ----------------
def to_qq(code):
    if code.startswith("6"):
        return "sh" + code
    if code.startswith("0") or code.startswith("3"):
        return "sz" + code
    return "bj" + code


def fetch_tencent(qq_codes, batch=55):
    qq_codes = list(dict.fromkeys(qq_codes))
    out = {}
    for i in range(0, len(qq_codes), batch):
        chunk = qq_codes[i:i + batch]
        try:
            r = get("https://qt.gtimg.cn/q=" + ",".join(chunk), headers={"User-Agent": UA}, timeout=15)
            r.encoding = "gbk"
            for line in r.text.split(";"):
                if "=" not in line or '="' not in line:
                    continue
                key = line.split("=")[0].strip().replace("v_", "")
                body = line.split('="', 1)[1].rstrip('"\n')
                f = body.split("~")
                if len(f) < 35:
                    continue
                out[key] = {
                    "name": f[1], "code_raw": f[2],
                    "price": float(f[3] or 0), "prev": float(f[4] or 0),
                    "chg": float(f[32] or 0), "open": float(f[5] or 0),
                    "outer": float(f[7] or 0), "inner": float(f[8] or 0),
                    "volume": float(f[6] or 0), "amount": float(f[37] or 0),  # A股:万元; 港美:元
                    "time": f[30],
                }
        except Exception:
            continue
    return out


def auction_gap_stats(codes, quotes=None):
    """昨日涨停今日竞价高开率（%）：样本=昨日涨停股，高开=今日开盘价 > 昨收。
    quotes 传入实时行情字典 {代码: {prev, open, ...}} 时直接现算（交易引擎每轮按实时行情刷新）；
    缺省则用腾讯行情现抓（快照）。9:25 后开盘价才有值（盘前 open=0 自动跳过），有效样本 < 5 只返回 None。
    返回 {'n': 有效样本, 'hi': 高开家数, 'rate': 高开率%, 'avg': 平均高开幅度%}。"""
    codes = [str(c) for c in (codes or []) if re.match(r"^\d{6}$", str(c))]
    if len(codes) < 5:
        return None
    qs = None if quotes is not None else fetch_tencent([to_qq(c) for c in codes])
    gaps = []
    for c in codes:
        q = (quotes.get(c) if quotes is not None else qs.get(to_qq(c))) or {}
        prev, op = q.get("prev") or 0, q.get("open") or 0
        if prev > 0 and op > 0:
            gaps.append((op / prev - 1) * 100)
    if len(gaps) < 5:
        return None
    hi = sum(1 for g in gaps if g > 0)
    return {"n": len(gaps), "hi": hi, "rate": round(hi / len(gaps) * 100, 1),
            "avg": round(sum(gaps) / len(gaps), 2)}


# ---------------- 6. 新浪资金流 ----------------
def fetch_one_fund(code):
    if code.startswith("6"):
        prefix = "sh"
    elif code.startswith("0") or code.startswith("3"):
        prefix = "sz"
    else:
        prefix = "bj"
    try:
        r = get("https://vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/"
                "MoneyFlow.ssi_ssfx_flzjtj?daima=" + prefix + code, headers=SINA_HEAD, timeout=10)
        j = json.loads(r.text)
        def f(k):
            try: return float(j.get(k) or 0)
            except Exception: return 0.0
        r0in, r0out = f("r0_in"), f("r0_out")
        r1in, r1out = f("r1_in"), f("r1_out")
        r0, r1 = r0in - r0out, r1in - r1out
        return code, {
            # 真主力净额 = 超大单(r0) + 大单(r1)；netamount 是全单净额，不作主力口径
            "main": r0 + r1, "net": f("netamount"),
            "r0": r0, "r1": r1,
            "r2": f("r2_in") - f("r2_out"), "r3": f("r3_in") - f("r3_out"),
            "r0_ratio": f("r0x_ratio"),
        }
    except Exception:
        return code, None


EM_ULIST_HOSTS = ['https://push2.eastmoney.com/api/qt/ulist.np/get',
                  'https://82.push2.eastmoney.com/api/qt/ulist.np/get']


def em_fund_batch(codes, batch=50):
    """东财 push2 ulist 批量取主力资金（每批最多 50 只，1 个请求替代 50 个新浪逐只请求）。
    字段：f62 主力净额、f66 超大单、f72 大单、f78 中单、f84 小单、f69 超大单占比。
    与新浪口径对齐：main=f62=r0+r1、r0=超大单、r1=大单、r2=中单、r3=小单。
    失败或字段缺失的代码不返回，由调用方回退新浪逐只补。"""
    out = {}
    codes = list(dict.fromkeys(codes))
    for i in range(0, len(codes), batch):
        part = codes[i:i + batch]
        secids = ",".join(("1." if c.startswith("6") else "0.") + c for c in part)
        diff = None
        for host in EM_ULIST_HOSTS:
            try:
                j = get(host, headers=EM_CLIST_HDR,
                        params={"fltt": 2, "invt": 2, "secids": secids,
                                "fields": "f12,f62,f66,f69,f72,f78,f84"},
                        retries=0, timeout=5).json()
                diff = (j.get("data") or {}).get("diff") or []
                if diff:
                    break
            except Exception:
                continue
        if not diff:
            continue
        if isinstance(diff, dict):
            diff = list(diff.values())
        for x in diff:
            c = str(x.get("f12") or "")
            if not c or c not in part or x.get("f62") is None:
                continue
            def num(k):
                try:
                    return float(x.get(k))
                except (TypeError, ValueError):
                    return 0.0
            r0, r1, r2, r3 = num("f66"), num("f72"), num("f78"), num("f84")
            out[c] = {"main": num("f62"), "net": num("f62") + r2 + r3,
                      "r0": r0, "r1": r1, "r2": r2, "r3": r3,
                      "r0_ratio": num("f69")}
    return out


def fetch_funds(codes):
    """资金流：先东财批量（2–4 个请求），缺失/失败的代码再回退新浪逐只并发。"""
    codes = list(dict.fromkeys(codes))
    out = em_fund_batch(codes)
    miss = [c for c in codes if c not in out]
    if miss:
        with ThreadPoolExecutor(6) as ex:
            for code, v in ex.map(fetch_one_fund, miss):
                if v:
                    out[code] = v
    return out



def compact_market(d):
    """精简快照：短键 + 数组行。"""
    def r2(v):
        return round(float(v), 2)
    # 重要指数：单一 2 排 × 5 列顺序，伦铜接在第一排 A50 期指后，无科创50
    IX_ORDER = ["ndx", "kospi", "hsi", "a50", "copper", "sh", "cyb", "brent", "gold", "silver"]
    imap = {x["key"]: x for x in d["indices"]}
    ix = [[0, imap[k]["name"], ("%%.%df" % imap[k]["digits"]) % imap[k]["value"],
           None if imap[k]["pct"] is None else r2(imap[k]["pct"])]
          for k in IX_ORDER if k in imap]

    db = [[r["name"], r2(r["chg"]), r["ths"] or 0, r["em"] or 0, 1 if r["inter"] else 0, r["code"],
           r.get("concept") or ""]
          for r in d["double"]["list"]]

    sh = d["shift"]
    # 不再截断 6 条，按实际条目全量输出
    items = [[it["type"], it["name"], r2(it["chg"]), it.get("label") or "",
              it["desc"], it.get("sector") or "",
              None if it.get("sec_chg") is None else r2(it["sec_chg"]),
              int(it.get("sec_lvl", 2)), it.get("read") or ""]
             for it in sh["items"]]
    shift = {"c": r2(sh["coverage_pct"]), "r": sh["rise_n"], "k": sh["cool_n"], "i": items}

    def chip_rows(lst):
        out = []
        for r in lst or []:
            mv = r.get("main")
            amt = r.get("main_amt")
            out.append([r["name"], r2(r["chg"]), r.get("label") or "",
                        1 if (mv is not None and mv > 0) else (0 if mv is not None else 2),
                        r.get("orig") or "", None if amt is None else round(amt),
                        r.get("code") or ""])
        return out
    themes = []
    for t in d["themes"]:
        themes.append([t["name"], t["rating"], t["seats"], t["limits"], t["max_board"],
                       t["main_txt"], t["inflow_cnt"], t["conclusion"],
                       chip_rows(t.get("top_view")), t.get("sample_n") or 0,
                       chip_rows(t.get("mid_view")), t.get("board_view"),
                       t.get("breakdown") or "", t.get("logic") or "",
                       chip_rows(t.get("chg_rank")), chip_rows(t.get("fund_rank"))])

    def plate(lst):
        out = []
        for p in lst:
            lab = 1 if p.get("label") == "真共振" else (2 if p.get("label") == "高关注分歧" else 0)
            out.append([p["name"], r2(p["chg"]), p.get("zt") or 0, int(round(p.get("heat") or 0)), lab])
        return out

    sig_map = {"大小双流入": 0, "大单主导": 1, "小单承接": 2, "主力流出": 3}
    funds = [[f["name"], r2(f["price"]), r2(f["chg"]), f["main_txt"], f["dark_txt"],
              sig_map.get(f["signal"], 0), 1 if f.get("r0_ok") else 0, f["code"],
              f.get("ming_txt") or "--", f.get("concept") or ""] for f in d["funds"]]
    fm = d.get("fund_meta") or {}
    fund_meta = [fm.get("sample", 0), fm.get("inflow_n", 0), fm.get("ok_n", 0),
                 fmt_amt(fm.get("main_sum")), fm.get("concept_top") or [],
                 [fm.get("zt_n", 0), fm.get("dt_n", 0), fm.get("outflow_n", 0),
                  fmt_amt(fm.get("main_sum"))]]

    # 顶部连板天梯：ztfp 同款开盘啦涨停池 lbc>=2 表格行
    # [名称, 代码, 连板数, 首封(HHMMSS), 炸板次数, 涨停原因(含同原因计数), 成交额, 主力净额, 封单]
    hn = [[x["name"], x["code"], x["lbc"], x["fbt"], x.get("zbc") or 0,
           x.get("reason_txt") or "", x.get("amount"), x.get("zljlr"), x.get("fund")]
          for x in d.get("ladder_rows", [])]
    # 首板明细（ztfp 同款：按封板时间降序，名称带 20cm/30cm 标签）
    # [名称, 代码, 封板时间(HHMMSS), 炸板次数, 涨停原因(含同原因计数), 封单, 板位标签, 成交额, 主力净额]
    fb = [[x["name"], x["code"], x["fbt"], x["zbc"], x["reason_txt"], x["fund"], x["board"],
           x.get("amount"), x.get("zljlr")]
          for x in d.get("first_rows", [])]
    ctop = d.get("reason_top", [])
    ftop = d.get("first_reason_top", [])
    kp = dict(d.get("kp") or {})
    if not kp.get("ut"):
        kp["ut"] = d["updated"][5:16]

    def clean_a(s):
        s = re.sub(r"^A股\s*", "", str(s or ""))
        s = s.replace("（样本）", "").replace(" 家", "家").replace(" 板", "板")
        s = re.sub(r"\s*·\s*代表.*$", "", s)
        return re.sub(r"\s*·\s*", " · ", s)

    ov = []
    tmap = {t["name"]: t for t in d["themes"]}
    groups = {}
    for o in d["overseas"]:
        groups.setdefault(o["title"], []).append(o)
    # 以海外方向为主语，同一海外方向只列一张卡，合并其对应的 A 股主线作参考
    for title, items in groups.items():
        o = items[0]
        sig = {"共振": 0, "背离": 1}.get(o["signal"], 2)
        chips = [[short(x["name"]), r2(x["pct"]), 1 if x.get("market") == "HK" else 0]
                 for x in o["overseas"]]
        avg = r2(o["avg"])
        # 利好/利空/中性标签直接由上游共振/背离/分化派生，避免两套判定打架
        dtag, dlab, hint = [(0, "利好", "关注该方向映射承接"),
                            (1, "利空", "警惕该方向补跌与分歧"),
                            (2, "中性", "以A股自身梯队为准")][sig]
        refs = []
        for it in items:
            t = tmap.get(it["theme"], {})
            refs.append("%s 样本内%d涨停" % (t.get("name", it["theme"]),
                                             t.get("limits", 0)))
        ref = "、".join(refs) + " · " + hint
        note = re.sub(r"\s+", " ", o["note"]).strip()
        ov.append([o["theme"], sig, avg, chips, clean_a(o["a_detail"]),
                   note, title, dtag, dlab, ref])
    warn = re.sub(r"\s+", " ", d.get("overseas_warn") or "").strip()

    def mkt_rows(lst):
        rows = []
        for x in lst:
            code = x["code"]
            if code.endswith(".HK"):
                code = "HK" + code[:-3].lstrip("0").zfill(4)
            rows.append([x["name"], code, r2(x["chg"])])
        return rows

    return {
        "u": d["updated"][5:16], "td": (d.get("trade_date") or "")[5:],
        "iv": d.get("refresh_minutes", 5),
        "ix": ix, "db": db, "sh": shift, "th": themes, "hn": hn,
        "fb": fb, "ctop": ctop, "ftop": ftop, "kp": kp,
        "cp": plate(d["concepts"]), "in": plate(d["industries"]), "pn": d.get("plate_notes") or [],
        "fn": funds, "fm": fund_meta, "ov": ov, "ow": warn,
        "hk": mkt_rows(d["hk_top"]), "us": mkt_rows(d["us_top"]),
        "fx": d.get("formula") or "",
        "h100": d.get("h100") or {},              # 同花顺热榜前100（1h/日榜去重取最佳名次）：{代码: 名次}
        "zbp": d.get("zbp") or [],                # 当日曾炸板代码（开盘啦+东财炸板池；仅当日快照有效）
        "zbt": d.get("zbt") or {},                # 当日曾炸板代码→炸板时间(HHMMSS)：{代码: 时间}
    }

def main(out_path="market_latest.json"):
    t0 = time.time()
    try:
        indices, trade_date, _raw = fetch_indices()
    except Exception as e:  # 指数全挂也不允许拖垮整轮快照
        print("indices 全部失败，指数留空继续: %s" % e, flush=True)
        indices, trade_date = [], ""
    ths = fetch_ths()
    if not ths["h1"] or not ths["concept"]:
        # 同花顺挂了不再 exit(1) 让整轮丢快照：字段级降级，其余数据源（开盘啦/东财/腾讯）照常产出
        print("同花顺核心榜单为空，字段级降级（热榜/板块留空）", flush=True)
    em = fetch_em()
    print("indices/ths/em %.1fs" % (time.time() - t0), trade_date)

    # 行情补全：东财榜全部 + 热榜资金池 + 海外龙头池
    h1, d1 = ths["h1"], ths["d1"]
    reason_map, limit_pool, limit_rows = fetch_limit_reasons()
    block_limit_stocks = fetch_block_limit_stocks()
    # 代表板块涨停成分索引：code -> 该股在任一板块榜里的记录（含首封时间/连板数）
    block_meta = {}
    for _arr in block_limit_stocks.values():
        for _r in _arr:
            _c = _r.get("code")
            if _c:
                _prev = block_meta.get(_c)
                if not _prev or (_r.get("boards") or 1) > (_prev.get("boards") or 1):
                    block_meta[_c] = _r
    # 概念/行业榜涨停家数按「非 ST」口径对齐（同花顺榜单原文含 ST，block_top 非ST 成分数更准）
    for _p in ths["concept"] + ths["industry"]:
        _arr = block_limit_stocks.get(_p["name"])
        if _arr is not None and _p.get("zt"):
            _p["zt"] = len(_arr)
    # 顶部连板天梯：ztfp 同款开盘啦涨停池 lbc>=2（含首封/炸板/涨停原因/成交额/主力净额/封单）
    _, rmap = kpl_plate_rmap()
    zt_ds = (trade_date or "").replace("-", "") or None
    em_zt, _qdate = em_zt_rows(zt_ds)
    zbc_map = {c: (r.get("zbc") or 0) for c, r in em_zt.items()}
    lbc_map = {c: (r.get("lbc") or 1) for c, r in em_zt.items()}
    zt_pool = kpl_zt_pool(rmap, zbc_map, lbc_map)
    _kpl_zt_n = len(zt_pool)
    if not zt_pool and em_zt:
        zt_pool = [{"c": c, "n": r.get("n") or "", "lbc": r.get("lbc") or 1,
                    "fbt": r.get("fbt"), "zbc": r.get("zbc") or 0,
                    "hybk": r.get("hybk") or "", "amount": r.get("amount"),
                    "zljlr": None, "fund": r.get("fund")} for c, r in em_zt.items()]
    # 口径交叉校验：开盘啦涨停池 vs 东财涨停池家数（东财含 ST/退市整理口径略有差异，偏差过大说明某源异常）
    try:
        if _kpl_zt_n and em_zt:
            _zd = abs(_kpl_zt_n - len(em_zt))
            if _zd >= ZT_DIFF_ALERT:
                import alert as _alert
                _alert.push("hots 涨停家数偏差 %d" % _zd,
                            "开盘啦 %d 家 vs 东财 %d 家（%s）。核对涨停池源是否异常。" % (
                                _kpl_zt_n, len(em_zt), zt_ds or "今日"),
                            key="zt-mismatch", cooldown=6 * 3600)
    except Exception:
        pass
    _rc = {}
    for x in zt_pool or []:
        hb = x.get("hybk") or ""
        if hb:
            _rc[hb] = _rc.get(hb, 0) + 1
    ladder_rows = []
    for x in sorted([z for z in (zt_pool or []) if (z.get("lbc") or 0) >= 2],
                    key=lambda z: (-(z.get("lbc") or 0), z.get("fbt") or 0)):
        hb = x.get("hybk") or ""
        # 与 ztfp 同款：涨停原因后附同原因全池只数
        reason_txt = ("%s(%d)" % (hb, _rc[hb])) if hb and _rc.get(hb, 0) > 1 else hb
        ladder_rows.append({"code": x["c"], "name": x["n"], "lbc": x["lbc"],
                            "fbt": x.get("fbt"), "zbc": x.get("zbc") or 0,
                            "reason_txt": reason_txt, "amount": x.get("amount"),
                            "zljlr": x.get("zljlr"), "fund": x.get("fund")})
    # 首板明细与涨停原因 Top（与 ztfp 同口径）
    def _board_tag(code):
        if re.match(r"^(920|8|4)", code):
            return "30cm"
        if re.match(r"^(300|301|688|689)", code):
            return "20cm"
        return ""
    first_pool = sorted([z for z in (zt_pool or []) if (z.get("lbc") or 1) == 1],
                        key=lambda z: -(z.get("fbt") or 0))
    _rc1 = {}
    for x in first_pool:
        hb = x.get("hybk") or ""
        if hb:
            _rc1[hb] = _rc1.get(hb, 0) + 1
    first_rows = []
    for x in first_pool:
        hb = x.get("hybk") or ""
        reason_txt = ("%s(%d)" % (hb, _rc[hb])) if hb and _rc.get(hb, 0) > 1 else hb
        first_rows.append({"code": x["c"], "name": x["n"], "fbt": x.get("fbt"),
                           "zbc": x.get("zbc") or 0, "reason_txt": reason_txt,
                           "fund": x.get("fund"), "board": _board_tag(x["c"]),
                           "amount": x.get("amount"), "zljlr": x.get("zljlr")})
    reason_top = [[k, v] for k, v in sorted(_rc.items(), key=lambda kv: -kv[1])[:5]]
    first_reason_top = [[k, v] for k, v in sorted(_rc1.items(), key=lambda kv: -kv[1])[:5]]
    print("kpl ladder %d rows, first %d rows, zt pool %d" % (
        len(ladder_rows), len(first_rows), len(zt_pool or [])), flush=True)
    # 顶部五张指标卡（ztfp 同口径）
    mood = kpl_mood() or {}
    rf = kpl_rise_fall() or {}
    cap = kpl_capacity() or {}
    fb_n, zt_n = len(first_rows), len(first_rows) + len(ladder_rows)
    c2030 = [x for x in first_rows if x.get("board")]
    c20 = sum(1 for x in c2030 if x["board"] == "20cm")
    c30 = sum(1 for x in c2030 if x["board"] == "30cm")
    mx = max(c2030, key=lambda x: x.get("fund") or 0) if c2030 else None
    idx_amt = fetch_tencent(["sh000001", "sz399001", "bj899050"])
    sh_a = idx_amt.get("sh000001", {}).get("amount") or 0
    sz_a = idx_amt.get("sz399001", {}).get("amount") or 0
    bj_a = idx_amt.get("bj899050", {}).get("amount") or 0
    sh_v = round(sh_a / 1e4, 2) if sh_a else None
    sz_v = round(sz_a / 1e4, 2) if sz_a else None
    bj_v = round(bj_a / 1e4, 2) if bj_a else None
    t = idx_amt.get("sh000001", {}).get("time") or ""
    ut = ("%s-%s-%s %s:%s" % (t[:4], t[4:6], t[6:8], t[8:10], t[10:12])) if len(t) >= 12 else ""
    amt = mood.get("amt")
    if amt is None and (sh_v or sz_v or bj_v):
        amt = round((sh_v or 0) + (sz_v or 0) + (bj_v or 0), 2)
    # 涨停表现今日/昨日：数据所属交易日取开盘啦 RiseFallAnalysis.day，昨日取 archive.json 中前一个交易日
    arc_path = os.path.join(os.path.dirname(os.path.abspath(out_path)), "archive.json")
    try:
        arc_prev = json.load(open(arc_path, encoding="utf-8"))
        if not isinstance(arc_prev, dict):
            arc_prev = {}
    except Exception:
        arc_prev = {}
    data_day = (rf.get("day") or "").replace("-", "")
    pkey = None
    if data_day:
        for k0 in sorted(x for x in arc_prev if len(x) == 8 and x.isdigit()):
            if k0 < data_day:
                pkey = k0
    pe = arc_prev.get(pkey) or {}
    # 竞价高开率：昨日涨停池 = 数据所属交易日（trade_date）之前最近一个归档交易日；
    # 周末/节假日快照仍属上一交易日，不能用自然日锚定，否则会把当日涨停池误当「昨日涨停」
    cur_day = NOW()[:10].replace("-", "")
    anchor_day = (trade_date or "").replace("-", "") or data_day or cur_day
    gkey = None
    for k0 in sorted(x for x in arc_prev if len(x) == 8 and x.isdigit()):
        if k0 < anchor_day:
            gkey = k0
    gap = auction_gap_stats((arc_prev.get(gkey) or {}).get("zt_codes") or pe.get("zt_codes") or [])
    # 当日曾炸板代码（供交易引擎降级“尾盘突袭/收盘竞价”追高）：开盘啦炸板池 + 东财炸板池
    # 开盘啦统计日与快照交易日一致才采用（否则盘前可能拿到上一交易日池）
    zbp_codes, zbt_map = [], {}
    if rf.get("day") and trade_date and rf.get("day") == trade_date:
        try:
            _, _em_zb, _em_rows = em_pool('getTopicZBPool', 'fbt:asc', zt_ds, detail=True)
            _em_zb = [str(c) for c in (_em_zb or []) if c]
            _em_tmap = {}
            for _x in (_em_rows or []):
                _c, _f = str(_x.get("c") or ""), _x.get("fbt")
                if _c and isinstance(_f, (int, float)) and _f > 0:
                    _em_tmap[_c] = int(_f)
            _kz = kpl_zb_pool() or []
            _kz_map = {x["c"]: x.get("fbt") for x in _kz}
            _kz_codes = [x["c"] for x in _kz if x.get("fbt") is not None or x["c"] in set(_em_zb)]
            zbp_codes = sorted(set(_em_zb) | set(_kz_codes))
            for _c in zbp_codes:
                _t = _kz_map.get(_c) or _em_tmap.get(_c)
                if _t:
                    try:
                        zbt_map[_c] = int(_t)
                    except (TypeError, ValueError):
                        pass
        except Exception:
            zbp_codes, zbt_map = [], {}
    kp = {
        "fb": fb_n, "zt": mood.get("zt") if mood.get("zt") is not None else zt_n,
        "dt": rf.get("dt") if rf.get("dt") is not None else mood.get("dt"),
        "zb": rf.get("zb"),
        "day": rf.get("day") or "",
        "pzt": pe.get("zt_tc"), "pdt": pe.get("dt_tc"), "pzb": pe.get("zb_tc"),
        # 竞价高开率（全市场涨跌家数卡片展示；9:25 后开盘价出来才有值）
        "gn": gap["n"] if gap else None, "gh": gap["hi"] if gap else None,
        "go": gap["rate"] if gap else None, "ga": gap["avg"] if gap else None,
        "gday": (gkey or "") if gap else "",
        "c20": c20, "c30": c30,
        "mx": mx.get("fund") if mx else None, "mxn": mx["name"] if mx else "",
        "up": mood.get("up"), "down": mood.get("down"),
        "amt": amt, "prev_amt": mood.get("prev_amt"),
        "sh": sh_v, "sz": sz_v, "bj": bj_v, "ut": ut,
        "pred": cap.get("pred"), "pred_pct": cap.get("pct"),
        "pred_diff": cap.get("diff"), "pred_method": "kpl" if cap else "",
        "pred_slot": cap.get("slot") or "",
    }
    for x in h1 + d1:
        x["reasons"] = reason_map.get(x["code"], [])
    apply_limit_state(ths, limit_pool)
    # 原始板位标签：涨停池 high_days 优先（覆盖全部涨停票），热榜 popularity_tag 补充区间票
    orig_tag = {}
    for code, r in limit_rows.items():
        hd = (r.get("high_days") or "").strip()
        if re.search(r"(\d+)天(\d+)板|(\d+)连板", hd):
            orig_tag[code] = hd
    for x in h1 + d1:
        p = (x.get("pop") or "").strip()
        if x["code"] not in orig_tag and re.search(r"(\d+)天(\d+)板|(\d+)连板", p):
            orig_tag[x["code"]] = p
    # 连板天梯口径权重最高：连板天数与标签统一以开盘啦 lbc 为准（如天融信 3连板，不用历史累计「9天5板」）
    ladder_lbc = {z["code"]: z["lbc"] for z in ladder_rows}
    for code, lbc in ladder_lbc.items():
        orig_tag[code] = "%d连板" % lbc
    def orig_of(code):
        return orig_tag.get(code, "")
    h1_lim = sum(1 for x in h1 if x["is_limit"])
    print("limit reasons %d codes, limit pool %d, h1 limit %d, %.1fs" % (
        len(reason_map), len(limit_pool), h1_lim, time.time() - t0))
    h1_by = {x["code"]: x for x in h1}
    d1_by = {x["code"]: x for x in d1}
    em30 = em[:30]
    # 全市场跌停池（东财 getTopicDTPool），并入样本以体现资金净流入/流出的公平性
    dt_codes = em_dt_rows(_qdate or zt_ds)
    dt_set = set(dt_codes)
    # 资金透视样本 = 1h热榜100 ∪ 24h热榜100 ∪ 东财人气100 ∪ 全市场涨停池 ∪ 全市场跌停池（去重、不含 ST）
    zt_names = {c: (r.get("name") or "") for c, r in limit_rows.items()}
    for c, r in (em_zt or {}).items():
        zt_names.setdefault(c, r.get("n") or "")
    for z in (zt_pool or []):
        zt_names.setdefault(z["c"], z.get("n") or "")
    pool_codes = [x["code"] for x in h1 + d1 + em]
    zt_set = set()
    for c, nm in zt_names.items():
        if is_st_name(nm):
            continue
        zt_set.add(c)
        if c not in pool_codes:
            pool_codes.append(c)
    for c in dt_codes:
        if c not in pool_codes:
            pool_codes.append(c)
    pool_codes = list(dict.fromkeys(pool_codes))

    # 海外龙头池
    US_POOL = ["NVDA", "AMD", "MU", "SKHY", "SNDK", "TSM", "INTC", "LITE", "GOOGL", "MSFT", "ORCL",
               "CRWD", "PANW", "FTNT", "ZS", "IONQ", "RGTI", "IBM", "COIN", "HOOD", "TSLA", "ISRG",
               "LLY", "NVO", "MRNA", "BABA", "RKLB", "ASTS", "LMT", "RTX"]
    HK_POOL = ["00981", "01347", "00700", "09988", "01024", "03308", "06869", "09660", "02513", "00100",
               "09880", "09868", "01810", "09992", "03690", "02269", "01801", "06160", "02228", "01211",
               "03750", "00020"]
    qq_codes = [to_qq(c) for c in pool_codes] + ["us" + c for c in US_POOL] + ["hk" + c for c in HK_POOL]
    quotes = fetch_tencent(qq_codes)
    print("quotes %d %.1fs" % (len(quotes), time.time() - t0))

    # 资金流（样本 = 三榜100 ∪ 全市场涨停池 ∪ 全市场跌停池）
    fund_codes = pool_codes
    funds_raw = fetch_funds(fund_codes)
    # 板块榜独占个股（如 *ST宝馨）补主力净额，仅用于卡片横线/统计，不进资金透视样本池
    _miss_block = [c for c in block_meta if c not in funds_raw]
    if _miss_block:
        try:
            funds_raw.update({k: v for k, v in fetch_funds(_miss_block).items() if k not in funds_raw})
        except Exception:
            pass
    print("funds %d/%d %.1fs" % (len(funds_raw), len(fund_codes), time.time() - t0))

    # 统一行情信息（A股）
    def stock_info(code):
        if code in h1_by:
            x = h1_by[code]
            return {"name": x["name"], "chg": x["chg"]}
        if code in d1_by:
            x = d1_by[code]
            return {"name": x["name"], "chg": x["chg"]}
        q = quotes.get(to_qq(code))
        if q:
            return {"name": q["name"], "chg": round(q["chg"], 2)}
        return {"name": code, "chg": 0.0}

    # 资金明细（主力净额、明盘/暗盘近似、信号）
    funds = {}
    for code in pool_codes:
        fr = funds_raw.get(code)
        q = quotes.get(to_qq(code))
        if not fr or not q or q["price"] <= 0:
            continue
        main_amt = fr["main"]
        # 明盘净 = r0净 + r1净（超大单+大单）；暗盘净（近似）= r2净 + r3净（中单+小单）
        ming = fr["r0"] + fr["r1"]
        dark = fr["r2"] + fr["r3"]
        # 大单净 = 超大单+大单(ming)；小单净 = 中单+小单(dark)；主力净额 = 两者之和
        if main_amt > 0 and dark > 0:
            sig, cls = "大小双流入", "in"
        elif main_amt > 0:
            sig, cls = "大单主导", "in"
        elif dark > 0:
            sig, cls = "小单承接", "warn"
        else:
            sig, cls = "主力流出", "out"
        info = stock_info(code)
        if is_st_name(info["name"]):
            continue
        hx = h1_by.get(code) or d1_by.get(code)
        funds[code] = {
            "code": code, "name": info["name"], "price": round(q["price"], 2),
            "chg": round(q["chg"], 2), "main": main_amt, "dark": dark, "ming": ming,
            "r0": fr["r0"], "r1": fr["r1"], "r2": fr["r2"], "r3": fr["r3"], "r0_ratio": round(fr["r0_ratio"], 1),
            "r0_ok": (main_amt >= 0) == (fr["r0"] >= 0),
            "signal": sig, "signal_cls": cls,
            "boards": hx["boards"] if hx else 0, "label": hx["label"] if hx else "",
        }

    # ---------- 双榜整合 ----------
    ths_rank = {x["code"]: x["rank"] for x in h1 if x["rank"] <= 30}
    em_rank = {x["code"]: x["rank"] for x in em30}
    union_codes = set(ths_rank) | set(em_rank)

    def score(c):
        return (ths_rank.get(c, 31) + em_rank.get(c, 31))

    def best(c):
        return min(ths_rank.get(c, 99), em_rank.get(c, 99))

    union_sorted = sorted(union_codes, key=lambda c: (score(c), best(c), c))
    union_list = []
    for i, c in enumerate(union_sorted):
        info = stock_info(c)
        union_list.append({
            "seq": i + 1, "code": c, "name": info["name"], "chg": round(info["chg"], 2),
            "ths": ths_rank.get(c, 0), "em": em_rank.get(c, 0),
            "score": score(c), "inter": c in ths_rank and c in em_rank,
        })
    overlap = sorted([r for r in union_list if r["inter"]],
                     key=lambda r: (r["score"], best(r["code"])))
    for i, r in enumerate(overlap):
        r["seq"] = i + 1
    union_top30_codes = {r["code"] for r in union_list[:30]}
    # 双榜综合名次按 union_list 顺序编号（overlap 会覆写 r["seq"]，不能直接取 seq）
    union_rank = {r["code"]: i + 1 for i, r in enumerate(union_list)}

    # ---------- 24h -> 1h 变化 ----------
    r1 = {x["code"]: x["rank"] for x in h1}
    r24 = {x["code"]: x["rank"] for x in d1}
    top1 = {x["code"] for x in h1 if x["rank"] <= 30}
    top24 = {x["code"] for x in d1 if x["rank"] <= 30}

    def boards_of(c):
        x = h1_by.get(c) or d1_by.get(c)
        if x:
            return x["boards"], x["label"]
        p = limit_pool.get(c)
        if p:
            return p["boards"], p["label"]
        return 0, ""

    concept_board = {p["name"]: p for p in ths["concept"]}
    industry_board = {p["name"]: p for p in ths["industry"]}
    all_boards = list(concept_board.values()) + list(industry_board.values())

    def sec_lvl(chg, zt=0):
        if chg >= 3 or zt >= 8 or (chg >= 2 and zt >= 5):
            return 0
        if chg >= 1 or zt >= 3:
            return 1
        if chg < 0 or zt == 0:
            return 3
        return 2

    def sector_judge(code):
        # 题材归属优先取涨停原因（实际炒作方向），其次静态概念标签；
        # 涨跌幅只取同花顺概念/行业热榜自带的真实值，不用个股均值冒充
        x = h1_by.get(code) or d1_by.get(code)
        concept_tags = (x or {}).get("concepts") or []
        reason_tags = [t for t in ((x or {}).get("reasons") or [])
                       if is_theme_tag(t, concept_board, industry_board)]
        tags = reason_tags + concept_tags
        hit, hit_tag = None, ""
        for t in tags:
            hit = concept_board.get(t) or industry_board.get(t)
            if hit:
                hit_tag = t
                break
        if not hit:
            for t in tags:
                cand = [p for p in all_boards if t in p["name"] or p["name"] in t]
                if cand:
                    hit, hit_tag = min(cand, key=lambda z: z["rank"]), t
                    break
        if hit:
            return hit["name"], round(hit["chg"], 2), sec_lvl(hit["chg"], hit["zt"]), True, hit_tag in reason_tags
        if not tags:
            return "", None, 2, False, False
        best = max(reason_tags or concept_tags,
                   key=lambda t: sum(1 for s in h1 if t in (s.get("concepts") or []) or t in (s.get("reasons") or [])))
        return best, None, 2, False, best in reason_tags

    def mk_item(c, typ):
        info = stock_info(c)
        b, label = boards_of(c)
        a, d = r1.get(c), r24.get(c)
        if typ == "rise":
            desc = ("24h 第 %d 名 → 1h 第 %d 名（↑%d）" % (d, a, d - a)) if d else \
                   ("24h 未进前100 → 1h 第 %d 名（新晋前30）" % a)
            base = "热度升温叠加涨停，短线情绪标杆，次日看承接" if label else \
                   "关注度快速升温，短线资金聚焦，留意放量后的分歧"
        elif typ == "cool":
            desc = ("24h 第 %d 名 → 1h 第 %d 名（↓%d）" % (d, a, a - d)) if a else \
                   ("24h 第 %d 名 → 1h 跌出前100（退出前30）" % d)
            base = "人气明显退潮，短线资金撤离，谨防高位回落"
        elif typ == "up":
            desc = "24h 第 %d 名 → 1h 第 %d 名，上升 %d 位" % (d, a, d - a)
            base = "排名持续攀升，人气向头部集中，跟踪资金是否接力"
        else:
            desc = "24h 第 %d 名 → 1h 第 %d 名，下降 %d 位" % (d, a, a - d)
            base = "排名快速下滑，关注度降温，注意兑现压力"
        sec, sec_chg, sec_lvl, sec_ok, from_reason = sector_judge(c)
        src = "涨停原因指向" if from_reason else "板块"
        if sec_ok:
            env = "%s%s %+.2f%% %s" % (src, sec, sec_chg,
                  "形成共振支撑" if sec_chg >= 1 else ("同步走弱形成拖累" if sec_chg < 0 else "表现平淡"))
        else:
            env = "%s未上板块热榜，无板块涨跌幅" % (sec or "所属板块")
        read = "%+.2f%% %s；%s" % (round(info["chg"], 2), base, env)
        return {"type": typ, "code": c, "name": info["name"], "chg": round(info["chg"], 2),
                "label": label, "desc": desc, "read": read,
                "sector": sec, "sec_chg": sec_chg, "sec_lvl": sec_lvl,
                "r1": a or 0, "r24": d or 0, "delta": (d or 101) - (a or 101)}

    common = set(r1) & set(r24)
    ups = sorted([c for c in common if r24[c] > r1[c]], key=lambda c: r24[c] - r1[c], reverse=True)
    downs = sorted([c for c in common if r24[c] < r1[c]], key=lambda c: r24[c] - r1[c])
    # 不固定条数：各类按当日实际数量取前若干，左右列随行情自动增减
    rise_codes = sorted([c for c in top1 if c not in top24], key=lambda c: r1[c])[:4]
    cool_codes = sorted([c for c in top24 if c not in top1], key=lambda c: r24[c])[:4]
    # 四类严格互斥：前30进出（升温/退潮）已选中的票，不再进入排名变化（上升/下降）
    picked = set(rise_codes) | set(cool_codes)
    up_codes = [c for c in ups if c not in picked][:3]
    down_codes = [c for c in downs if c not in picked][:3]
    shift_items = [mk_item(c, "rise") for c in rise_codes] + [mk_item(c, "cool") for c in cool_codes] + \
                  [mk_item(c, "up") for c in up_codes] + [mk_item(c, "down") for c in down_codes]
    up_max = up_codes[0] if up_codes else None
    down_max = down_codes[0] if down_codes else None
    shift = {
        "coverage": len(top1 & top24), "coverage_pct": round(len(top1 & top24) / 30 * 100, 1),
        "rise_n": len([c for c in top1 if c not in top24]),
        "cool_n": len([c for c in top24 if c not in top1]),
        "up_max": ({"name": stock_info(up_max)["name"], "code": up_max, "delta": r24[up_max] - r1[up_max]}
                   if up_max else None),
        "down_max": ({"name": stock_info(down_max)["name"], "code": down_max, "delta": r24[down_max] - r1[down_max]}
                     if down_max else None),
        "items": shift_items,
    }

    # ---------- 概念/行业 TOP10 ----------
    def plate_label(p):
        if p["zt"] >= 6 and p["chg"] >= 3:
            return "真共振"
        if p["rank"] <= 6 and p["chg"] < 2.0 and p["zt"] <= 4:
            return "高关注分歧"
        return ""

    concepts = [{**p, "label": plate_label(p)} for p in ths["concept"][:10]]
    industries = [{**p, "label": plate_label(p)} for p in ths["industry"][:10]]
    res_names = [p["name"] + "(+%.2f%%,%d家涨停)" % (p["chg"], p["zt"]) for p in concepts + industries if p["label"] == "真共振"]
    div_names = [p["name"] + "(%.2f%%,%d家涨停)" % (p["chg"], p["zt"]) for p in concepts + industries if p["label"] == "高关注分歧"]
    plate_notes = []
    if res_names:
        plate_notes.append("真共振：" + "、".join(res_names) + " —— 涨停家数≥6 且 涨幅≥3%，量价与情绪同步，是主线成色的核心验证。")
    if div_names:
        plate_notes.append("高关注分歧：" + "、".join(div_names) + " —— 热度居前但涨幅或涨停未跟上，警惕高开分歧与资金兑现。")
    plate_notes.append("概念/行业榜涨停家数为全市场非 ST 口径；主线卡片头部指标与强度评分统一按「1h热榜100相关 ∪ 双榜前30 ∪ 全市场涨停」样本计算，卡片最底部虚线下的涨幅/主力净入票（仅主板/创业板）不进入样本与评分，仅作盘中跟风晋级观察。")

    # ---------- 主线方向 ----------
    concept_board = {p["name"]: p for p in ths["concept"]}
    industry_board = ths["industry"]
    industry_map = {p["name"]: p for p in ths["industry"]}

    # 涨停原因词只取「板块榜名 / 题材组精确关键词」参与聚类；
    # 「算力服务」「存储设备集采」这类描述词不再被子串匹配串到其他题材组
    exact_kws = {k for _k, kws in GROUP_RULES for k in kws}
    all_tags = {}
    for x in h1:
        for t in x["concepts"]:
            all_tags[t] = all_tags.get(t, 0) + 1
        for t in x["reasons"]:
            if t in concept_board or t in industry_map or t in exact_kws:
                all_tags[t] = all_tags.get(t, 0) + 1

    industry_hints = {
        "机器人": ["专用设备", "通用设备", "自动化设备", "电机", "仪器仪表"],
        "AI应用": ["软件开发", "IT服务", "文化传媒", "游戏", "互联网服务"],
        "算力硬件": ["通信设备", "元件", "电子化学品", "半导体", "光学光电子"],
        "芯片存储": ["半导体", "光学光电子", "元件", "消费电子", "电子化学品"],
        "网络安全": ["软件开发", "IT服务", "计算机设备", "通信服务"],
        "量子科技": ["通信设备", "软件开发", "光学光电子"],
        "数字货币": ["软件开发", "IT服务", "多元金融", "计算机设备"],
        "创新药": ["化学制药", "生物制品", "医疗服务", "中药", "医药商业"],
        "消费": ["旅游及酒店", "零售", "食品加工", "饮料制造", "家居用品"],
        "汽车": ["汽车整车", "汽车零部件", "电池", "能源金属"],
        "卫星军工": ["航天航空", "军工电子", "通信设备", "船舶制造"],
        "金融": ["证券", "银行", "保险", "多元金融", "房地产开发"],
    }

    group_defs = []
    for key, kws in GROUP_RULES:
        tags = {t for t in all_tags if kw_hit(t, key, kws)}
        # 组内概念榜里的名字也纳入
        for p in ths["concept"]:
            if kw_hit(p["name"], key, kws):
                tags.add(p["name"])
        if tags:
            group_defs.append((key, kws, tags))

    # 单一归属：每只热股只进最贴合的一条主线，避免多概念票在各卡重复出现
    # 权重：静态概念标签 > 涨停原因 > 概念榜名加成
    owner = {}
    for x in h1:
        ct, rt = set(x["concepts"]), set(x["reasons"])
        best, best_sc = None, 0
        for key, kws, tags in group_defs:
            c_hit, r_hit = ct & tags, rt & tags
            sc = 3 * len(c_hit) + 2 * len(r_hit) + 2 * sum(1 for t in c_hit | r_hit if t in concept_board)
            if sc > best_sc:
                best_sc, best = sc, key
        if best:
            owner[x["code"]] = best

    groups = []
    used_tags = set()
    for key, kws, tags in group_defs:
        stocks = [x for x in h1 if owner.get(x["code"]) == key]
        if not stocks:
            continue
        used_tags |= tags
        # 展示名：组内概念榜排名最靠前；否则热股标签频次最高
        GROUP_DISPLAY = {"机器人": "机器人", "AI应用": "AI应用", "算力硬件": "算力硬件", "芯片存储": "芯片链",
                         "网络安全": "网络安全", "量子科技": "量子科技", "数字货币": "数字货币", "创新药": "创新药",
                         "消费": "大消费", "汽车": "汽车链", "卫星军工": "军工/商业航天", "金融": "大金融"}
        cand_names = [p for p in ths["concept"] if p["name"] in tags]
        if cand_names:
            disp = min(cand_names, key=lambda p: p["rank"])["name"]
        else:
            top_tag = max(tags, key=lambda t: all_tags.get(t, 0))
            disp = top_tag if all_tags.get(top_tag, 0) >= 3 else GROUP_DISPLAY.get(key, key)
        groups.append({"key": key, "name": disp, "tags": tags, "stocks": stocks})

    # 未归类的概念榜前10 / 热榜高频标签，作为动态独立主线候选（只从未归属票里取）
    extra_names = {p["name"] for p in ths["concept"][:10] if p["name"] not in used_tags}
    extra_names |= {t for t, n in all_tags.items() if n >= 3 and t not in used_tags}
    for nm in sorted(extra_names, key=lambda t: -(all_tags.get(t, 0))):
        stocks = [x for x in h1 if owner.get(x["code"]) is None
                  and (nm in x["concepts"] or nm in x["reasons"])]
        if len(stocks) >= 2:
            groups.append({"key": nm, "name": nm, "tags": {nm}, "stocks": stocks})

    # 主线卡片统计样本仅使用：1h热榜100相关 ∪ 双榜前30 ∪ 全市场涨停（不抓全市场概念成分极值）

    # 全市场涨停票并入：当日涨停池里不在 1h 热榜 100 样本内的票，按涨停原因词命中「真实板块名」单一归属到题材组，
    # 补进对应主线卡横线下的涨停名单（只用概念/行业榜真实板块名匹配，避免「存储测试」这类子串串味；不与样本内涨停混算评分）
    h1_codes = {x["code"] for x in h1}
    kw_by_key = dict(GROUP_RULES)
    board_names_by_key = {
        key: {p["name"] for p in ths["concept"] + ths["industry"] if kw_hit(p["name"], key, kws)}
        for key, kws in GROUP_RULES
    }
    ext_by_key = {}
    for code, row in limit_rows.items():
        if code in h1_codes or not row.get("name"):
            continue
        rs = row.get("reasons") or []
        best, best_sc = None, 0
        for g in groups:
            bns = board_names_by_key.get(g["key"], set()) | ({g["name"]} if g["key"] not in board_names_by_key else set())
            hit = sum(1 for r in rs if any(bn in r for bn in bns) or r in g["tags"])
            if hit > best_sc:
                best_sc, best = hit, g["key"]
        if best:
            ext_by_key.setdefault(best, []).append(row)

    def board_resonance(pb):
        """独立板块共振因子（满分25）：涨幅主导、涨停为辅，识别「才启动的新方向」、压制「下跌板块」
        只取组内共振分最高的单个板块，避免一票多概念重复计数。
        - 榜单排名 5 分（第1名满分、第10名0.5分、未上榜0）
        - 板块涨跌幅 15 分（≥+3%满分；下跌按跌幅扣分，最多 -8 分）
        - 全市场涨停 5 分（仅板块不跌时计入；板块下跌但涨停多属分歧，不加分）
        - 启动加成 5 分（板块涨≥+1.5% 且涨停≤3家，涨幅先行、涨停未扩散＝新方向启动）
        """
        if not pb:
            return 0.0
        chg = pb.get("chg") or 0
        zt = pb.get("zt") or 0
        rank_v = 5 * max(0, 11 - (pb.get("rank") or 11)) / 10
        chg_v = 15 * min(chg, 3) / 3 if chg >= 0 else -8 * min(-chg, 3) / 3
        zt_v = (5 * min(zt, 8) / 8) if chg >= 0 else 0.0
        start_v = 5 if (chg >= 1.5 and zt <= 3) else (2.5 if (chg >= 1.0 and zt <= 2) else 0.0)
        return max(0.0, min(25.0, rank_v + chg_v + zt_v + start_v))

    # 全局去重：精确板块成分股优先占用涨停票，回退卡（原因词匹配）不再重复并入这些票
    claimed_exact = set()
    for g in groups:
        ci = [p for p in industry_board if any(h in p["name"] for h in industry_hints.get(g["key"], []))][:2]
        cc = [p for p in ths["concept"] if p["name"] in g["tags"]] or ci
        cpb = max(cc, key=lambda p: (p["chg"] >= 1.0, p["zt"], p["chg"], -p["rank"])) if cc else None
        if cpb and cpb["name"] in block_limit_stocks:
            claimed_exact |= {r["code"] for r in block_limit_stocks[cpb["name"]]}

    def make_concl(seats, limits, max_board, main_sum, rating_v, avg_chg, pb):
        """一句话解读：全部指标使用卡片最终展示口径（与头部数字一致）"""
        if limits >= 5 and main_sum > 0:
            a1 = "涨停梯队与主力资金同向，主线确认度高"
        elif limits >= 5:
            a1 = "涨停梯队完整但主力未跟进，属情绪推动"
        elif main_sum > 0:
            a1 = "主力先于涨停流入，偏潜伏吸筹"
        else:
            a1 = "涨停与资金共振不足，题材以轮动为主"
        if seats >= 5 and max_board >= 4:
            a2 = "席位集中且连板高度打开，前排有辨识度"
        elif seats >= 5:
            a2 = "双榜席位集中，人气聚焦前排"
        elif seats <= 2 and max_board <= 2:
            a2 = "席位偏少、高度受限，缺龙头带动"
        elif max_board >= 5:
            a2 = "连板高度打开，接力看龙头"
        else:
            a2 = "席位与高度一般，看资金选择方向"
        if pb:
            if pb["chg"] >= 1.5 and pb["zt"] <= 3:
                env = "板块%s %+.2f%% 领涨、涨停仅%d家，属启动初期" % (pb["name"], pb["chg"], pb["zt"])
            elif pb["chg"] >= 1:
                env = "板块%s %+.2f%% 形成共振支撑" % (pb["name"], pb["chg"])
            elif pb["chg"] < 0 and pb["zt"] >= 3:
                env = "板块%s %+.2f%% 下跌仍有%d家涨停，属板块与个股分歧" % (pb["name"], pb["chg"], pb["zt"])
            elif pb["chg"] < 0:
                env = "板块%s %+.2f%% 同步走弱形成拖累" % (pb["name"], pb["chg"])
            else:
                env = "板块%s表现平淡" % pb["name"]
        else:
            env = "所属板块未上热榜，缺板块共振"
        if avg_chg < -1 and limits >= 3:
            env += "，卡片内多数个股调整、局部抱团"
        if rating_v >= 42:
            tail = "重点看分歧后的回流机会"
        elif rating_v >= 30:
            tail = "关注前排承接，等放量确认"
        elif rating_v >= 20:
            tail = "热度尚可，等确认再跟"
        else:
            tail = "强度有限，谨慎追高"
        return a1 + "，" + a2 + "；" + env + "，" + tail

    themes_all = []
    for g in groups:
        stocks = g["stocks"]
        # 代表板块：组内命中的概念/行业榜板块里取「共振分最高」的单个板块（涨停+涨幅+排名综合），
        # 不再按热度排名取第一，避免机器人组只看到涨停1家而漏掉涨停8家的机器人概念；
        # 始终只用一个板块，不与样本内涨停混算
        inds = []
        for p in industry_board:
            if any(h in p["name"] for h in industry_hints.get(g["key"], [])):
                inds.append({"rank": p["rank"], "name": p["name"], "chg": p["chg"], "zt": p["zt"]})
        inds = inds[:2]
        cands = [p for p in ths["concept"] if p["name"] in g["tags"]] or inds
        # 代表板块展示：板块明显上涨优先，其次涨停家数、涨幅、排名；下跌组仍展示涨停最多的板块供参考
        pb = max(cands, key=lambda p: (p["chg"] >= 1.0, p["zt"], p["chg"], -p["rank"])) if cands else None

        seats = sum(1 for s in stocks if s["code"] in union_top30_codes)
        limits = sum(1 for s in stocks if s["is_limit"])
        max_board = max([s["boards"] for s in stocks] or [0])
        fs = [funds[s["code"]] for s in stocks if s["code"] in funds]
        main_sum = sum(f["main"] for f in fs)
        fund_dir = 2 if main_sum > 0 else 0
        inflow_cnt = sum(1 for f in fs if f["main"] > 0)
        score_v = seats * 2 + limits * 3 + max_board + fund_dir + inflow_cnt
        # 强度评分：6 个因子各有封顶上限与权重，权重合计 100，单条满分 100
        # 前5因子沿用 1h 热榜样本内口径；第6因子「板块共振」取概念/行业榜真实数据，独立计分不混入样本
        # 席位10席/20分、样本内涨停15家/25分、最高连板7板/10分、资金方向/5分、净流入15只/15分、板块共振/25分
        board_v = board_resonance(pb)
        def part(v, cap, w):
            return w * min(v, cap) / cap
        rating_v = min(100, int(round(
            part(seats, 10, 20) + part(limits, 15, 25) + part(max_board, 7, 10)
            + (5 if fund_dir > 0 else 0) + part(inflow_cnt, 15, 15) + board_v)))

        # 先确定并入涨停候选（板块精确成分股优先，回退原因词匹配），让 2 板以上高连板票也能上到横线上方
        board_zt = block_limit_stocks.get(pb["name"]) if pb else None
        if board_zt:
            ext_pool = board_zt
            zt_show = len(board_zt)
            use_exact = True
        else:
            ext_pool = [r for r in ext_by_key.get(g["key"], []) if r["code"] not in claimed_exact]
            zt_show = limits + len(ext_pool)
            use_exact = False
        # 把并入票规整成与样本票同构的候选（统一 code/name/chg/boards/label/is_limit）
        # 排除已在样本内的票，避免同一只票在横线上方重复出现
        stock_codes = {s["code"] for s in stocks}
        ext_cands = []
        for r in ext_pool:
            code = r.get("code") or ""
            if not code or code in stock_codes:
                continue
            ext_cands.append({"code": code, "name": r.get("name") or "",
                              "chg": r.get("chg") or 0, "boards": r.get("boards") or 1,
                              "label": r.get("label") or "涨停", "is_limit": True,
                              "orig": orig_of(code)})
        all_cands = stocks + ext_cands  # 横线上方候选（样本内 + 并入涨停票）

        # 代表股：涨停/连板优先，其次双榜前30、涨幅、主力；纳入并入的高连板票
        def rep_key(s):
            f = funds.get(s["code"])
            return (s["is_limit"], s["boards"], s["code"] in union_top30_codes, s["chg"], f["main"] if f else -1e18)
        reps_sorted = sorted(all_cands, key=rep_key, reverse=True)[:3]
        reps = []
        for s in reps_sorted:
            f = funds.get(s["code"])
            reps.append({"code": s["code"], "name": s["name"], "chg": s["chg"],
                         "label": s["label"], "boards": s["boards"],
                         "main": f["main"] if f else None, "dark": f["dark"] if f else None,
                         "main_txt": fmt_amt(f["main"]) if f else "--",
                         "in_seat": s["code"] in union_top30_codes})
        rep_codes = {s["code"] for s in reps_sorted}
        # 横线上方其余：样本内双榜前30席位票 + 所有 2 板以上高连板票（含并入成分股）
        seat_rest = sorted([s for s in stocks if s["code"] in union_top30_codes and s["code"] not in rep_codes],
                           key=rep_key, reverse=True)
        hi_board = sorted([s for s in ext_cands if s["boards"] >= 2 and s["code"] not in rep_codes],
                          key=rep_key, reverse=True)
        # 卡片个股分三段：3 代表 → 双榜前30席位 + 2板以上高连板 → 分隔线下：其余涨停票 + 末尾推荐
        shown_codes = {s["code"] for s in reps_sorted + seat_rest + hi_board}
        seats_view = []
        for s in reps_sorted + seat_rest + hi_board:
            f = funds.get(s["code"])
            seats_view.append({"name": s["name"], "chg": s["chg"], "label": s["label"],
                               "orig": orig_of(s["code"]),
                               "rep": s["code"] in rep_codes,
                               "main": f["main"] if f else None})
        # 横线下：未显示的样本票里先列全部今日涨停票，最下面再放 1-2 只主力净流入居前的推荐；排除大跌/跌停票
        rest = [s for s in stocks if s["code"] not in shown_codes and s["chg"] > -5]
        def limit_key(s):
            f = funds.get(s["code"])
            return (s["boards"], f["main"] if f else -1e18, s["chg"])
        limit_rest = sorted([s for s in rest if s["is_limit"]], key=limit_key, reverse=True)
        inflow_rest = sorted([s for s in rest if not s["is_limit"]
                              and funds.get(s["code"]) and funds[s["code"]]["main"] > 0],
                             key=lambda s: (funds[s["code"]]["main"], s["chg"]), reverse=True)[:2]
        # 涨停名单与板块榜「全市场N家」精确对齐：排除上方已显示的票，避免重复计数
        ext_list = sorted([r for r in ext_cands if r["code"] not in shown_codes],
                          key=lambda r: (-r["boards"], -r["chg"]))
        base_limit = [] if use_exact else limit_rest
        picks_view = []
        for s in base_limit:
            f = funds.get(s["code"])
            picks_view.append({"name": s["name"], "chg": s["chg"], "label": s["label"],
                               "orig": orig_of(s["code"]),
                               "main": f["main"] if f else None})
        for r in ext_list:
            picks_view.append({"name": r["name"], "chg": r["chg"], "label": r["label"],
                               "orig": orig_of(r["code"]), "main": None})
        for s in inflow_rest:
            f = funds.get(s["code"])
            picks_view.append({"name": s["name"], "chg": s["chg"], "label": s["label"],
                               "orig": orig_of(s["code"]),
                               "main": f["main"] if f else None})
        # 相关题材别名
        alias_cnt = {}
        for t in g["tags"]:
            if t in all_tags:
                alias_cnt[t] = all_tags[t]
        aliases = [t for t, _ in sorted(alias_cnt.items(), key=lambda kv: -kv[1]) if t != g["name"]][:3]

        from_concept = pb in concept_board.values() if pb else False
        parts = []
        if pb:
            parts.append("%s第%d（%s %+.2f%%，涨停%d家）" % (
                "概念榜" if from_concept else "行业榜", pb["rank"], pb["name"], pb["chg"], pb["zt"]))
        if inds:
            parts.append("行业榜 %s" % "、".join("#%d %s" % (i["rank"], i["name"]) for i in inds))
        parts.append("1h热榜100只中概念/涨停原因命中该题材组%d只：%d席双榜前30、%d家涨停" % (len(stocks), seats, limits))
        parts.append("主力合计%s、%d/%d只净流入" % (fmt_amt(main_sum), inflow_cnt, len(stocks)))
        logic = "；".join(parts) + "。"
        avg_chg = sum(s["chg"] for s in stocks) / len(stocks) if stocks else 0
        concl = make_concl(seats, limits, max_board, main_sum, rating_v, avg_chg, pb)
        breakdown = "强度评分 %d/100 = 席位 %d/10×20 + 涨停 %d/15×25 + 连板 %d/7板×10 + 资金方向 %d/5 + 净流入 %d/15×15 + 板块共振 %.1f/25" % (
            rating_v, seats, limits, max_board, 5 if fund_dir > 0 else 0, inflow_cnt, board_v)
        themes_all.append({
            "key": g["key"], "name": g["name"], "aliases": aliases,
            "score": score_v, "rating": rating_v, "seats": seats, "limits": limits, "ext_limits": zt_show,
            "max_board": max_board,
            "fund_dir": fund_dir, "inflow_cnt": inflow_cnt, "main_sum": main_sum, "sample_n": len(stocks),
            "main_txt": fmt_amt(main_sum), "limit_badge": "%d家涨停" % limits,
            "board_rank": pb["rank"] if pb else 0, "board_chg": pb["chg"] if pb else None,
            "board_name": pb["name"] if pb else "",
            "full_zt": pb["zt"] if pb else 0,
            "board_view": ([pb["rank"], pb["chg"], pb["zt"], pb["name"], 1 if from_concept else 0] if pb else None),
            "inds": inds, "reps": reps, "seats_view": seats_view, "picks_view": picks_view,
            "logic": logic, "conclusion": concl,
            "breakdown": breakdown, "_stocks": stocks,
            "sample_chg": round(avg_chg, 2),
        })
    themes_all.sort(key=lambda t: (-t["rating"], -t["limits"], -t["seats"]))
    themes = themes_all[:6]
    # 只为展示中的前 6 组拉取东财概念全成分股（push2 clist），失败静默降级；
    # 用途：卡片最下面「跟风观察」的涨幅/主力净入候选（不进入统计样本）
    top_groups = [(t["key"], [t["name"]] + [k for k in (kw_by_key.get(t["key"]) or []) if k != t["name"]])
                  for t in themes]
    em_members_by_key, em_boards_by_key = em_group_members(top_groups, max_boards=18)
    print("em concept members: %d groups, %d stocks %s" % (
        len(em_members_by_key), sum(len(v) for v in em_members_by_key.values()),
        {k: (len(v), em_boards_by_key.get(k)) for k, v in em_members_by_key.items()}), flush=True)
    _ccache = concept_cache_path(out_path)
    if em_members_by_key:
        save_concept_cache(_ccache, em_members_by_key)
    # 兜底：push2 断线/部分板块拉不到时，按组用当日缓存的概念成分，腾讯补涨幅、新浪补主力净额
    _cc = load_concept_cache(_ccache)
    _miss = [k for k in [g[0] for g in top_groups] if k not in em_members_by_key and k in _cc]
    if _miss:
        _codes = list(dict.fromkeys(r['code'] for k in _miss for r in _cc[k]))
        _cmap = tx_quotes(_codes)
        # 主资金样本已抓过的直接复用，只对缺失代码补抓（避免概念兜底重复请求新浪）；按组抽样 ≤18 只，防单轮超时
        _need, _need_seen = [], set()
        for k in _miss:
            cnt = 0
            for r in _cc[k]:
                c = r['code']
                if cnt >= 18 or c in _need_seen or c in funds_raw:
                    continue
                if _cmap.get(c) is not None and _cmap.get(c) > 0:
                    _need.append(c); _need_seen.add(c); cnt += 1
        _fmap = fetch_funds(_need) if _need else {}
        for k in _miss:
            for r in _cc[k]:
                r['chg'] = _cmap.get(r['code'])
                fr = _fmap.get(r['code']) or funds_raw.get(r['code'])
                r['main'] = fr['main'] if fr else None
            em_members_by_key[k] = _cc[k]
        print("concept cache fallback: %d groups %s, %d stocks, chg %d, fund %d" % (
            len(_miss), _miss, len(_codes), len(_cmap), len(_fmap)), flush=True)
    # 第二概念源：新浪概念节点 + 全成分股（push2 全断、缓存也没有时兜底）
    _miss2 = [g for g in top_groups if g[0] not in em_members_by_key]
    if _miss2:
        _sm = sina_group_members(_miss2)
        if _sm:
            # 新浪概念兜底只补成分与涨幅，不再逐只请求资金流（几百只请求会拖垮单轮）；本轮主资金流样本已有的直接复用
            for rows in _sm.values():
                for r in rows:
                    fr = funds_raw.get(r['code'])
                    r['main'] = fr['main'] if fr else None
            em_members_by_key.update(_sm)
            _sf_n = sum(1 for rows in _sm.values() for r in rows if r['main'] is not None)
            print("sina concept fallback: %d groups %s, %d stocks, fund reused %d" % (
                len(_sm), list(_sm.keys()), sum(len(v) for v in _sm.values()), _sf_n), flush=True)
    print("themes all:", [(t["key"], t["name"], t["rating"], t["seats"], t["limits"], t["max_board"]) for t in themes_all[:9]])

    # ---------- 个股概念标签（双榜整合 / 主力资金透视 概念列） ----------
    # 优先取同花顺精确概念与涨停原因：
    # ① 同花顺热榜概念标签命中概念/行业榜（按榜单排名）
    # ② 同花顺涨停池当日原因 / 开盘啦涨停原因命中概念/行业榜（含子串，归一为规范板块名）
    # ③ 同花顺 block_top 概念/行业榜精确涨停成分
    # ④ 同花顺热榜概念标签首个 ⑤ 涨停原因首个 ⑥ 题材组归属
    board_list = ths["concept"] + ths["industry"]
    board_order = {p["name"]: i for i, p in enumerate(board_list)}
    board_name_set = set(board_order)
    key_disp = {g["key"]: g["name"] for g in groups}
    precise_board = {}
    for p in board_list:
        for r in block_limit_stocks.get(p["name"], []):
            precise_board.setdefault(r["code"], p["name"])

    def board_hit(words):
        """涨停原因词命中概念/行业榜（优先精确相等，其次子串），归一为榜内规范板块名"""
        ws = [str(w).strip() for w in (words or []) if w and str(w).strip()]
        for w in ws:
            if w in board_order:
                return w
        for w in ws:
            if len(w) < 2:
                continue
            hit = [bn for bn in board_name_set if bn in w or w in bn]
            if hit:
                return min(hit, key=lambda bn: board_order[bn])
        return ""

    def concept_of(code):
        x = h1_by.get(code) or d1_by.get(code) or {}
        cts = [str(c) for c in (x.get("concepts") or []) if c]
        hit = [c for c in cts if c in board_name_set]
        if hit:
            return min(hit, key=lambda c: board_order[c])
        lr = limit_rows.get(code) or {}
        m = rmap.get(code) or {}
        reason_words = list(lr.get("reasons") or []) + [m.get("reason"), m.get("plate"), m.get("tags")]
        v = board_hit(reason_words)
        if v:
            return v
        b = precise_board.get(code)
        if b:
            return b
        if cts:
            return cts[0]
        for v in reason_words:
            s = str(v or "").strip()
            if s:
                return s
        k = owner.get(code)
        if k and k in key_disp:
            return str(key_disp[k])
        return ""

    for r in union_list:
        r["concept"] = concept_of(r["code"])

    # ---------- 资金透视 ----------
    # 涨停股已买不到，展示列表排除涨停；左栏主板 12 只、右栏创业板 12 只，各按真主力净额降序
    fund_rows = sorted(funds.values(), key=lambda f: -f["main"])
    def fund_row(f, rank):
        return {
            "rank": rank, "code": f["code"], "name": f["name"], "price": f["price"], "chg": f["chg"],
            "main": f["main"], "main_txt": fmt_amt(f["main"]), "ming_txt": fmt_amt(f["ming"]),
            "dark": f["dark"], "dark_txt": fmt_amt(f["dark"]),
            "r0": f["r0"], "r0_ok": f["r0_ok"], "signal": f["signal"], "signal_cls": f["signal_cls"],
            "label": f["label"], "boards": f["boards"], "concept": concept_of(f["code"]),
        }
    rank_by_code = {f["code"]: i + 1 for i, f in enumerate(fund_rows)}
    buyable = [f for f in fund_rows if f["code"] not in zt_set]
    main12 = [f for f in buyable if re.match(r"^(?:60|00)\d{4}$", f["code"])][:12]
    cyb12 = [f for f in buyable if re.match(r"^30\d{4}$", f["code"])][:12]
    fund_view = [fund_row(f, rank_by_code[f["code"]]) for f in main12 + cyb12]
    # 资金透视「概念Top」统计：按全样本（非 ST）归属概念汇总只数与主力净额合计
    concept_stat = {}
    for f in funds.values():
        cn = concept_of(f["code"])
        if not cn:
            continue
        e = concept_stat.setdefault(cn, [0, 0.0])
        e[0] += 1
        e[1] += f["main"]
    concept_top = sorted(concept_stat.items(),
                         key=lambda kv: (-kv[1][1], -kv[1][0], kv[0]))[:6]
    fund_meta = {
        "sample": len(funds),
        "zt_n": sum(1 for c in funds if c in zt_set),
        "dt_n": sum(1 for c in funds if c in dt_set),
        "inflow_n": sum(1 for f in funds.values() if f["main"] > 0),
        "outflow_n": sum(1 for f in funds.values() if f["main"] < 0),
        "ok_n": sum(1 for f in funds.values() if f["r0_ok"]),
        "main_sum": sum(f["main"] for f in funds.values()),
        "concept_top": [[nm, v[0], fmt_amt(v[1])] for nm, v in concept_top],
    }

    # ---------- 海外映射 ----------
    def q_us(code):
        q = quotes.get("us" + code)
        return {"code": code, "name": q["name"], "pct": round(q["chg"], 2), "market": "US"} if q and q["price"] > 0 else None
    def q_hk(code5):
        q = quotes.get("hk" + code5)
        return {"code": code5 + ".HK", "name": q["name"], "pct": round(q["chg"], 2), "market": "HK"} if q and q["price"] > 0 else None

    def oversea_group(t):
        txt = t["name"] + " " + " ".join(t["aliases"])
        key = t["key"]
        if key == "芯片存储" or any(k in txt for k in ["芯片", "半导体", "存储", "光刻", "HBM", "封装"]):
            us = ["MU", "SKHY", "SNDK", "NVDA", "AMD", "TSM", "INTC"]; hk = ["00981", "01347"]; focus = ["MU", "SKHY", "SNDK"]; title = "芯片 / 存储"
        elif key in ("网络安全", "量子科技") or any(k in txt for k in ["网络安全", "数据安全", "信创", "量子"]):
            if "量子" in txt:
                us = ["IONQ", "RGTI", "IBM"]; hk = []; focus = []; title = "量子科技"
            else:
                us = ["CRWD", "PANW", "FTNT", "ZS"]; hk = []; focus = []; title = "网络安全"
        elif key == "数字货币" or any(k in txt for k in ["数字货币", "跨境支付", "稳定币", "区块链", "Web3"]):
            us = ["COIN", "HOOD", "GOOGL", "BABA"]; hk = ["09988", "00700"]; focus = []; title = "数字货币 / 金融科技"
        elif key == "机器人" or any(k in txt for k in ["机器人", "减速器", "灵巧手"]):
            us = ["TSLA", "ISRG"]; hk = ["09880", "09660", "09868", "01810"]; focus = []; title = "机器人 / 具身智能"
        elif key == "创新药" or any(k in txt for k in ["创新药", "医药", "生物", "医疗", "CXO"]):
            us = ["LLY", "NVO", "MRNA"]; hk = ["02269", "01801", "06160", "02228"]; focus = []; title = "创新药 / 医药"
        elif key == "消费" or any(k in txt for k in ["消费", "旅游", "零售", "食品", "啤酒", "冰雪", "预制菜"]):
            us = ["BABA"]; hk = ["09992", "03690", "01810"]; focus = []; title = "消费 / 新消费"
        elif key == "汽车" or any(k in txt for k in ["汽车", "新能源车", "锂电", "电池", "无人驾驶"]):
            us = ["TSLA"]; hk = ["09868", "01211", "01810", "03750"]; focus = []; title = "新能源车 / 智驾"
        elif key == "卫星军工" or any(k in txt for k in ["卫星", "军工", "商业航天", "低空", "无人机"]):
            us = ["RKLB", "ASTS", "LMT", "RTX"]; hk = []; focus = []; title = "商业航天 / 军工"
        elif key in ("AI应用", "算力硬件") or any(k in txt for k in ["AI", "人工智能", "算力", "CPO", "光模块", "光通信", "光纤", "大模型", "传媒", "游戏"]):
            us = ["NVDA", "AMD", "LITE", "TSM", "GOOGL", "MSFT", "ORCL"]; hk = ["00700", "09988", "03308", "06869", "09660"]; focus = []; title = "AI / 算力"
        else:
            us = ["NVDA", "GOOGL", "MSFT"]; hk = ["00700", "09988"]; focus = []; title = "科技宽基"
        ov = [x for x in ([q_us(c) for c in us] + [q_hk(c) for c in hk]) if x]
        return title, ov, focus

    overseas = []
    for t in themes:
        title, ov, focus = oversea_group(t)
        # 展示、均值、文案统一取前 4 只，避免均值与所列个股口径不一致
        ov = ov[:4]
        pcts = [o["pct"] for o in ov]
        avg = round(sum(pcts) / len(pcts), 2) if pcts else 0
        up_n = sum(1 for p in pcts if p > 0)
        dn_n = sum(1 for p in pcts if p < 0)
        strong_a = t["limits"] >= 3 or t["seats"] >= 2
        if avg >= 0.5 and strong_a and dn_n == 0:
            sig, cls = "共振", "res"
        elif avg <= -0.5 and strong_a and up_n == 0:
            sig, cls = "背离", "div"
        elif avg >= 1.0 and not strong_a and up_n >= len(ov) - 1:
            sig, cls = "背离", "div"
        else:
            sig, cls = "分化", "mix"
        names_s = "、".join(short(o["name"]) for o in ov)
        if up_n == len(ov) and ov:
            trend = "同步走强"
        elif dn_n == len(ov) and ov:
            trend = "集体回调"
        elif up_n > dn_n:
            trend = "多数走强但内部分化"
        elif dn_n > up_n:
            trend = "多数走弱但内部分化"
        else:
            trend = "涨跌分化"
        if sig == "共振":
            note = "海外 %d 只全部上涨，均值%+.2f%%，%s，跨市场映射有效" % (len(ov), avg, names_s)
        elif sig == "背离" and avg < 0:
            note = "海外 %d 只全部下跌，均值%+.2f%%，%s，与A股主线背离，警惕补跌与分歧" % (
                len(ov), avg, names_s)
        elif sig == "背离":
            note = "海外 %d 只中 %d 涨 %d 跌，均值%+.2f%%，%s多数走强，A股未同步，留意补涨机会" % (
                len(ov), up_n, dn_n, avg, names_s)
        else:
            note = "海外 %d 只中 %d 涨 %d 跌，均值%+.2f%%，%s，%s，映射强度中性" % (
                len(ov), up_n, dn_n, avg, names_s, trend)
        focus_ov = [o for o in ov if o["code"].replace(".HK", "") in focus]
        focus_avg = round(sum(o["pct"] for o in focus_ov) / len(focus_ov), 2) if focus_ov else None
        is_store_warn = (t["key"] == "芯片存储" or "存储" in title) and focus_avg is not None and focus_avg <= -0.5 and strong_a
        rep0 = t["reps"][0] if t["reps"] else None
        a_detail = "A股 %s %+.2f%%（样本） · 涨停 %d 家%s" % (
            t["name"], t["sample_chg"], t["limits"],
            (" · 代表 %s %+.2f%%" % (rep0["name"], rep0["chg"])) if rep0 else "")
        overseas.append({
            "theme": t["name"], "title": title, "signal": sig, "cls": cls,
            "overseas": ov, "avg": avg, "focus_avg": focus_avg, "store_warn": is_store_warn,
            "a_detail": a_detail, "note": note,
        })

    # 顶部重点提示
    store_warns = [o for o in overseas if o["store_warn"]]
    divs = [o for o in overseas if o["cls"] == "div"]
    if store_warns:
        o = store_warns[0]
        parts = "、".join("%s %+.2f%%" % (x["name"], x["pct"]) for x in o["overseas"] if x["code"].replace(".HK", "") in ("MU", "SKHY", "SNDK"))
        warn = "⚠ 重点利空 · 存储芯片：海外 %s 集体回调（均值 %+.2f%%），A股芯片链仍有涨停梯队，谨防外盘映射降温。" % (parts, o["focus_avg"])
    elif divs:
        o = divs[0]
        warn = "⚠ 利空信号 · %s：海外 %s 均值 %+.2f%%，与A股主线方向不一致，注意分歧。" % (
            o["theme"], "、".join(x["name"] for x in o["overseas"][:3]), o["avg"])
    else:
        warn = "海外方向以利好/中性为主，暂无显著利空；继续跟踪外盘龙头对A股主线的映射强度。"

    # ---------- 港美股 TOP12 ----------
    def ov_top(lst):
        res = []
        for x in sorted(lst, key=lambda z: z["rank"])[:12]:
            code = x["code"]
            if code.startswith("HK"):
                code = code[2:].zfill(5) + ".HK"
            res.append({"rank": x["rank"], "name": x["name"], "code": code, "chg": x["chg"]})
        return res
    hk_top, us_top = ov_top(ths["hk"]), ov_top(ths["usa"])

    idx_cards = list(indices)

    # ---------- 主线卡片重写：三段清晰分层，无嵌套取票 ----------
    # ① 横线上：全市场连板天梯票(lbc>=2) + hot100 内相关概念票（双榜30/N天M板不另取链接）
    # ② 横线1下：全市场涨停池该概念全部涨停票
    # ③ 横线2下：全市场概念全成分股非涨停票的涨幅 top6 / 主力净入 top6
    #    （东财 push2 clist：f3 涨幅、f62 主力净额；不可用时静默降级到 hot100 样本）
    shown_keys = {t["key"] for t in themes}

    def attr_key(code, hints=None):
        """把全市场个股单一归属到展示中的主线组；涨停原因/归因板块优先。"""
        if code in owner and owner[code] in shown_keys:
            return owner[code]
        x = h1_by.get(code) or d1_by.get(code) or {}
        ct, rt = set(x.get("concepts") or []), set(x.get("reasons") or reason_map.get(code, []))
        hints = [str(h) for h in (hints or []) if h]
        if hints:
            best, best_sc = None, 0
            for key, kws, tags in group_defs:
                if key not in shown_keys:
                    continue
                bns = board_names_by_key.get(key, set())
                sc = 0
                for h in hints:
                    if kw_hit(h, key, kws):
                        sc += 3
                    if any(bn in h or h in bn for bn in bns):
                        sc += 3
                    if h in tags:
                        sc += 2
                if sc > best_sc:
                    best_sc, best = sc, key
            if best:
                return best
        best, best_sc = None, 0
        for key, kws, tags in group_defs:
            if key not in shown_keys:
                continue
            kw_extra = {v for v in rt if kw_hit(v, key, kws)} - (rt & tags)
            sc = 3 * len(ct & tags) + 2 * len(rt & tags) + 2 * len(kw_extra)
            if sc > best_sc:
                best_sc, best = sc, key
        return best

    # 全市场涨停池并集：开盘啦涨停明细优先，东财涨停池、同花顺涨停池补齐
    zt_all = {}
    for z in (zt_pool or []):
        m = rmap.get(z["c"]) or {}
        zt_all[z["c"]] = {"code": z["c"], "name": z.get("n") or "", "lbc": z.get("lbc") or 1,
                          "fbt": z.get("fbt"),
                          "hints": [z.get("hybk") or "", z.get("kpl_reason") or "",
                                    m.get("reason") or "", m.get("tags") or "", m.get("plate") or ""],
                          "zljlr": z.get("zljlr"),
                          "chg": z.get("zdp") if z.get("zdp") is not None
                          else (limit_rows.get(z["c"]) or {}).get("chg")}
    for c, r in (em_zt or {}).items():
        m = rmap.get(c) or {}
        zt_all.setdefault(c, {"code": c, "name": r.get("n") or "", "lbc": r.get("lbc") or 1,
                              "hints": [r.get("hybk") or "", m.get("reason") or "",
                                        m.get("tags") or "", m.get("plate") or ""],
                              "zljlr": None,
                              "chg": (limit_rows.get(c) or {}).get("chg")})
    for c, r in limit_rows.items():
        m = rmap.get(c) or {}
        zt_all.setdefault(c, {"code": c, "name": r.get("name") or "", "lbc": 1,
                              "hints": (r.get("reasons") or []) + [m.get("reason") or "",
                                        m.get("tags") or "", m.get("plate") or ""],
                              "zljlr": None, "chg": r.get("chg")})
    for c, z in zt_all.items():
        if z.get("chg") is None:
            z["chg"] = (limit_rows.get(c) or {}).get("chg")

    def main_of(code, is_limit=False):
        """涨停票主力净额取开盘啦 r[8] 纯主力净额；其余取新浪 r0+r1。"""
        if is_limit:
            z = zt_all.get(code)
            if z and z.get("zljlr") is not None:
                return z["zljlr"]
        fr = funds_raw.get(code)
        return fr["main"] if fr else None

    def mk_chip(code, name, chg, orig="", main=None):
        fd = 1 if (main is not None and main > 0) else (0 if main is not None else None)
        return {"code": code, "name": name or code, "chg": round(float(chg or 0), 2),
                "label": orig or "", "main": fd, "orig": orig or "",
                "main_amt": None if main is None else round(main)}

    zt_by_key, ladder_by_key = {}, {}
    for c, z in zt_all.items():
        k = attr_key(c, z["hints"])
        if k:
            zt_by_key.setdefault(k, []).append(z)
    for z in ladder_rows:
        k = attr_key(z["code"], [z.get("reason_txt") or ""])
        if k:
            ladder_by_key.setdefault(k, []).append(z)
    def is_limit_chg(code, chg):
        """按板块涨跌停幅度判定是否涨停（主板10cm / 创业板科创板20cm / 北交所30cm）"""
        if chg is None:
            return False
        if re.match(r"^(920|8|4)", code or ""):
            return chg >= 29.0
        if re.match(r"^(300|301|688|689)", code or ""):
            return chg >= 19.0
        return chg >= 9.5

    def board_limit_rows(pb_name, key, full_zt):
        """代表板块（概念/行业榜）的全市场涨停成分，多源合并去重：
        ① 同花顺 block_top 精确成分；② 全市场涨停池按板块名/核心词命中（同花顺原因 + 开盘啦标签）。
        按板块榜「全市场N家」截断，保证不串味。"""
        if not pb_name:
            return []
        core = re.sub(r"(概念|板块|行业|指数|产业)$", "", pb_name)
        kws = [pb_name]
        if len(core) >= 2 and core != pb_name:
            kws.append(core)
        if len(core) >= 4:
            kws.append(core[:2])
        kws = [k for k in dict.fromkeys(kws) if len(k) >= 2]
        out, got = [], set()

        def add(code, name, chg, boards, label=""):
            code = str(code or "")
            if not code or code in got:
                return
            got.add(code)
            info = stock_info(code)
            if chg is None and info["name"] != code:
                chg = info["chg"]
            out.append({"code": code, "name": name or info["name"], "chg": chg or 0,
                        "boards": boards or 1, "label": label or ""})

        for r in sorted(block_limit_stocks.get(pb_name, []),
                        key=lambda r: (-(r.get("boards") or 1), -(r.get("chg") or 0))):
            add(r.get("code"), r.get("name"), r.get("chg"), r.get("boards"), r.get("label"))
        zt_hit = []
        for c, z in zt_all.items():
            hs = [str(h) for h in (z.get("hints") or []) if h]
            if any(kw_hit(h, key, kws) or h in k for k in kws for h in hs):
                zt_hit.append(z)
        for z in sorted(zt_hit, key=lambda z: (-(z.get("lbc") or 1), -(z.get("chg") or 0))):
            add(z["code"], z.get("name"), z.get("chg"), z.get("lbc"))
        if full_zt and len(out) > full_zt:
            out = out[:full_zt]
        return out

    def seal_of(code):
        z = zt_all.get(code)
        if z and z.get("fbt"):
            return z["fbt"]
        r = block_meta.get(code)
        if r and r.get("fbt"):
            return r["fbt"]
        return None

    def boards_of(code):
        lb = ladder_lbc.get(code)
        if lb:
            return lb
        vals = []
        z = zt_all.get(code)
        if z:
            vals.append(z.get("lbc") or 1)
        r = block_meta.get(code)
        if r:
            vals.append(r.get("boards") or 1)
        return max(vals or [1])

    for t in themes:
        key = t["key"]
        seen = set()
        board_rows = board_limit_rows(t.get("board_name") or "", key, t.get("full_zt") or 0)

        def push(lst, code, name, chg, orig="", main=None):
            if code in seen:
                return
            seen.add(code)
            lst.append((code, mk_chip(code, name, chg, orig, main)))

        # 样本口径：1h 热榜100 中归属本题材的票 ∪ 双榜综合前30 中归属本题材的票 ∪ 本题材全市场涨停
        # （不再从全市场概念成分挑「涨幅前6/主力净入前6」，避免极值选样造成展示与统计偏置）
        sample_hot = list(t.get("_stocks") or [])
        sample_codes = {s["code"] for s in sample_hot}
        for code in union_top30_codes:
            if code in sample_codes or attr_key(code) != key:
                continue
            info = stock_info(code)
            z = zt_all.get(code)
            bm = block_meta.get(code)
            sample_hot.append({"code": code, "name": info["name"], "chg": info["chg"],
                               "is_limit": bool(z or bm),
                               "boards": (z or bm or {}).get("lbc") or (bm or {}).get("boards") or (1 if (z or bm) else 0),
                               "rank": 999, "from_union": True})
            sample_codes.add(code)
        hot_rank = {s["code"]: (s.get("rank") or 999) for s in sample_hot}

        # 候选集合（卡片全部展示与统计个股）：涨停票 + 双榜前30人气票 + 热榜100相关票
        cand = {}

        def add_cand(code, name=None, chg=None, is_limit=False, boards=0, orig=""):
            if not code or code in cand:
                return
            info = stock_info(code)
            if is_st_name(name or info["name"]):
                return
            lb = ladder_lbc.get(code)
            cand[code] = {"code": code, "name": name or info["name"],
                          "chg": chg if chg is not None else info["chg"],
                          "is_limit": bool(is_limit), "boards": lb or boards or (1 if is_limit else 0),
                          "orig": orig or orig_of(code)}

        for z in ladder_by_key.get(key, []):
            add_cand(z["code"], stock_info(z["code"])["name"], None, True, z["lbc"],
                     "%d连板" % z["lbc"])
        for s in sample_hot:
            add_cand(s["code"], s.get("name"), s.get("chg"), s.get("is_limit"),
                     s.get("boards") or 0)
        for z in zt_by_key.get(key, []):
            add_cand(z["code"], z.get("name"), z.get("chg"), True, z.get("lbc") or 1)
        for r in board_rows:
            add_cand(r["code"], r.get("name"), r.get("chg"), True, r.get("boards") or 1)

        def core_key(s):
            code = s["code"]
            lim = s["is_limit"]
            ur = union_rank.get(code)
            pop = (31 - ur) if (ur and ur <= 30) else 0
            mv = main_of(code, lim)
            fv = mv if mv is not None else -1e18
            ft = seal_of(code) or 999999
            if lim:
                # 涨停票：连板天梯票权重最高 → 连板高度 → 双榜名次 → 首封时间（越早越强）→ 主力净额 → 涨幅
                return (3 if code in ladder_lbc else 2, s.get("boards") or 0, pop, -ft, fv, s.get("chg") or 0)
            if pop:
                return (1, 0, pop, 0, fv, s.get("chg") or 0)
            return (0, 0, 0, 0, fv, s.get("chg") or 0)

        # 角色分层（全天统一，四层按「题材内角色」而非热度/涨幅排名）：
        # ① 核心层 top_view：涨停(连板/首板) ∪ 双榜前30 ∪ 板块核心(概念成分主力净入靠前、非涨停、有定价权)
        # ② 卡位层 mid_view：样本其余票，按「卡位助攻」质量排序（资金承接 + 涨幅温和 + 热榜名次）
        # ③ 启动层 chg_rank：概念成分中低位启动（涨幅在可买额度内、资金为正、不过分追高）
        # ④ 潜伏层 fund_rank：概念成分中资金效率（主力净入 / 涨幅）靠前的潜伏资金票
        core = sorted([s for s in cand.values() if s["is_limit"] or s["code"] in union_top30_codes],
                      key=core_key, reverse=True)
        core_codes = {s["code"] for s in core}
        top, mid = [], []
        for s in core:
            orig = s["orig"] or ("%d连板" % s["boards"] if (s["is_limit"] and s["boards"] >= 2) else "")
            push(top, s["code"], s["name"], s["chg"], orig, main_of(s["code"], s["is_limit"]))

        # 板块核心：非涨停、主力净入靠前且涨幅健康，补足核心层里「真正可买、有资金定价权」的一批
        mid_money = []
        for r in (em_members_by_key.get(key) or []):
            c0 = str(r.get("code") or "")
            if not re.match(r"^(?:60|00|30)\d{4}$", c0) or c0 in core_codes:
                continue
            if c0 in zt_all or is_limit_chg(c0, r.get("chg")):
                continue
            nm0 = r.get("name") or stock_info(c0)["name"]
            if is_st_name(nm0):
                continue
            mv0 = r.get("main")
            if mv0 is None:
                mv0 = main_of(c0, False)
            ch0 = float(r.get("chg") or 0)
            if mv0 is None or mv0 <= 0 or ch0 < 0.5 or ch0 >= (19.0 if c0.startswith("30") else 9.5):
                continue
            mid_money.append((mv0, c0, nm0, ch0))
        mid_money.sort(reverse=True)
        for mv0, c0, nm0, ch0 in mid_money[:3]:
            push(top, c0, nm0, ch0, "核心", mv0)
            core_codes.add(c0)

        # 卡位/助攻：样本其余票按资金承接与涨幅健康度排序（不再单纯按热榜名次）
        def rest_key(s):
            c0 = s["code"]
            mv = main_of(c0, False)
            v = mv if mv is not None else -1e18
            return (-v, -min(float(s.get("chg") or 0), 7.0), hot_rank.get(c0, 999))

        rest = sorted([s for s in cand.values() if s["code"] not in core_codes], key=rest_key)
        for s in rest:
            orig = s["orig"] or ("%d连板" % s["boards"] if (s["is_limit"] and s["boards"] >= 2) else "卡位")
            push(mid, s["code"], s["name"], s["chg"], orig, main_of(s["code"], s["is_limit"]))
        t["top_view"] = [ch for _, ch in top]
        t["mid_view"] = [ch for _, ch in mid]

        # 底部观察池（不计入统计样本与评分）：概念全成分中非涨停、未进上面各层的票
        pool = []

        def push_pool(code, name, chg, main):
            # 只要主板与创业板，排除科创板(688/689)与北交所(8/4/920)
            if not code or not re.match(r"^(?:60|00|30)\d{4}$", str(code)) or code in seen:
                return
            info = stock_info(code)
            if is_st_name(name or info["name"]):
                return
            seen.add(code)
            pool.append((code, mk_chip(code, name, chg, "", main), main))

        if em_members_by_key.get(key):
            for r in em_members_by_key[key]:
                code = r["code"]
                if code in zt_all or is_limit_chg(code, r["chg"]):
                    continue
                push_pool(code, r["name"], r["chg"], r["main"])
        else:
            # 概念成分抓取失败时的降级：用已有资金池中归属本题材的非涨停票
            for fd in funds.values():
                if attr_key(fd["code"]) != key or fd["code"] in seen:
                    continue
                if fd["code"] in zt_all or is_limit_chg(fd["code"], fd["chg"]):
                    continue
                push_pool(fd["code"], fd["name"], fd["chg"], fd["main"])
        # 低位启动：涨幅处于可买额度内（主板≤5%、20cm≤10%）、资金为正，按「资金承接+涨幅适中」排
        chg_pool = []
        for x in pool:
            c0, cp, mv0 = x[0], x[1], x[2]
            ch = float(cp["chg"] or 0)
            if 0.8 <= ch <= (10.0 if c0.startswith("30") else 5.0) and mv0 is not None and mv0 > 0:
                qs = mv0 / 1e8 * 2.0 - abs(ch - 2.5) * 0.25
                chg_pool.append((qs, x))
        chg_pool.sort(key=lambda t: -t[0])
        chg_pick = [x for _, x in chg_pool[:6]]
        for x in chg_pick:
            x[1]["orig"] = "启动"
        cc = {x[0] for x in chg_pick}
        # 潜伏资金：单位涨幅对应的主力净入（净入效率），剔除已进启动层的票
        fund_pool = []
        for x in pool:
            c0, cp, mv0 = x[0], x[1], x[2]
            if c0 in cc or mv0 is None or mv0 <= 0:
                continue
            fund_pool.append((mv0 / max(float(cp["chg"] or 0), 1.0), x))
        fund_pool.sort(key=lambda t: -t[0])
        fund_pick = [x for _, x in fund_pool[:6]]
        for x in fund_pick:
            x[1]["orig"] = "潜伏"
        t["chg_rank"] = [x[1] for x in chg_pick]
        t["fund_rank"] = [x[1] for x in fund_pick]

        # 头部指标按卡片最终展示的去重个股（=统计样本）重算（不含底部跟风观察票）：
        # 席位=双榜前30只数、涨停=涨停只数、最高=最高连板、主力=样本主力净额合计、净流入=主力为正只数
        disp = {}
        for code, ch in top + mid:
            disp.setdefault(code, ch)
        disp_n = len(disp)
        seats_f = sum(1 for c in disp if c in union_top30_codes)
        limit_codes = set(zt_all) | set(block_meta) | {
            s["code"] for s in (t.get("_stocks") or []) if s.get("is_limit")}
        limits_f = sum(1 for c in disp if c in limit_codes)
        mb_f = 0
        for c in disp:
            if c in limit_codes:
                sb = max([s.get("boards") or 0 for s in (t.get("_stocks") or [])
                          if s["code"] == c] or [0])
                mb_f = max(mb_f, boards_of(c), sb)
        mains = [ch.get("main_amt") for ch in disp.values() if ch.get("main_amt") is not None]
        main_sum_f = sum(mains)
        inflow_f = sum(1 for x in mains if x > 0)
        avg_chg_f = sum((ch.get("chg") or 0) for ch in disp.values()) / disp_n if disp_n else 0
        bv = t.get("board_view")
        pbv = {"rank": bv[0], "chg": bv[1], "zt": bv[2], "name": bv[3]} if bv else None
        board_v = board_resonance(pbv)

        def part(v, cap, w):
            return w * min(v, cap) / cap
        fund_dir_f = 2 if main_sum_f > 0 else 0
        rating_f = min(100, int(round(
            part(seats_f, 10, 20) + part(limits_f, 15, 25) + part(mb_f, 7, 10)
            + (5 if fund_dir_f > 0 else 0) + part(inflow_f, 15, 15) + board_v)))
        t["seats"] = seats_f
        t["limits"] = limits_f
        t["max_board"] = mb_f
        t["main_sum"] = main_sum_f
        t["main_txt"] = fmt_amt(main_sum_f) if mains else "--"
        t["inflow_cnt"] = inflow_f
        t["sample_n"] = disp_n
        t["limit_badge"] = "%d家涨停" % limits_f
        t["rating"] = rating_f
        t["score"] = seats_f * 2 + limits_f * 3 + mb_f + fund_dir_f + inflow_f
        t["breakdown"] = ("强度评分 %d/100 = 席位 %d/10×20 + 涨停 %d/15×25 + 连板 %d/7板×10 "
                          "+ 资金方向 %d/5 + 净流入 %d/15×15 + 板块共振 %.1f/25" % (
                              rating_f, seats_f, limits_f, mb_f,
                              5 if fund_dir_f > 0 else 0, inflow_f, board_v))
        t["conclusion"] = make_concl(seats_f, limits_f, mb_f, main_sum_f, rating_f, avg_chg_f, pbv)
        lparts = []
        if bv:
            lparts.append("%s第%d（%s %+.2f%%，全市场%d家涨停）" % (
                "概念榜" if bv[4] else "行业榜", bv[0], bv[3], bv[1], bv[2]))
        if t.get("inds"):
            lparts.append("行业榜 %s" % "、".join("#%d %s" % (i["rank"], i["name"]) for i in t["inds"]))
        lparts.append("样本%d只（热榜100相关 ∪ 双榜前30 ∪ 全市场涨停）：%d席双榜前30、%d家涨停" % (
            disp_n, seats_f, limits_f))
        lparts.append("主力合计%s、%d/%d只净流入" % (fmt_amt(main_sum_f), inflow_f, disp_n))
        t["logic"] = "；".join(lparts) + "。"

    themes.sort(key=lambda t: (-t["rating"], -t["limits"], -t["seats"]))

    # 同花顺人气热榜前 100（1h 榜 + 日榜去重，取较好名次）：供交易模块卡「人气前100」热度门槛
    hot100 = {}
    for _x in h1 + d1:
        _c, _r = _x.get("code") or "", int(_x.get("rank") or 0)
        if _c and 0 < _r <= 100 and (_c not in hot100 or _r < hot100[_c]):
            hot100[_c] = _r

    data = {
        "updated": NOW(), "trade_date": trade_date or "",
        "refresh_minutes": 3,
        "indices": idx_cards,
        "double": {"total": len(union_list), "inter": len(overlap),
                   "list": union_list, "overlap": overlap,
                   "ths_n": len(ths_rank), "em_n": len(em_rank)},
        "shift": shift,
        "themes": themes,
        "ladder_rows": ladder_rows,
        "first_rows": first_rows, "reason_top": reason_top, "first_reason_top": first_reason_top,
        "kp": kp,
        "concepts": concepts, "industries": industries, "plate_notes": plate_notes,
        "funds": fund_view, "fund_meta": fund_meta,
        "overseas": overseas, "overseas_warn": warn,
        "hk_top": hk_top, "us_top": us_top,
        "formula": "强度评分(单条满分100) = 席位(展示股中双榜前30，10席封顶/20分) + 涨停(展示股涨停，15家封顶/25分) + 连板高度(展示股连板，7板封顶/10分) + 资金方向(主力合计>0得5分) + 净流入只数(展示股主力为正，15只封顶/15分) + 板块共振(榜单排名5分+涨跌幅15分下跌扣分+全市场涨停5分仅上涨计入+启动加成5分，满分25分)，6因子权重合计100，统计样本=1h热榜100相关 ∪ 双榜前30 ∪ 全市场涨停（不含卡片底部虚线下的跟风票），统一按该样本计算",
        "h100": hot100,
        "zbp": zbp_codes,
        "zbt": zbt_map,
    }
    data = compact_market(data)
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, separators=(",", ":"))
    arc_path = os.path.join(os.path.dirname(os.path.abspath(out_path)), "archive.json")
    try:
        sync_archive(data, arc_path)
    except Exception as e:
        print("archive skip: %s" % e, flush=True)
    try:
        if attach_lhb(arc_path):
            print("lhb attached", flush=True)
    except Exception as e:
        print("lhb skip: %s" % e, flush=True)
    print("saved", out_path, "%.1fs" % (time.time() - t0), "bytes", len(json.dumps(data, ensure_ascii=False)))
    return data


# ---------------- 历史连续性与复盘闭环（开盘啦同口径 + 东财三池补齐） ----------------
KPL_URLS = {
    'hq': 'https://apphq.longhuvip.com/w1/api/index.php',
    'whhq': 'https://apphwhq.longhuvip.com/w1/api/index.php',
    'hwshq': 'https://apphwhq.longhuvip.com/w1/api/index.php',
    'his': 'https://apphis.longhuvip.com/w1/api/index.php',
}
KPL_HDR = {
    'User-Agent': 'lhb/5.13.0.9 (com.kaipanla.www; build:0; iOS 16.6.0) Alamofire/4.9.1',
    'Content-Type': 'application/x-www-form-urlencoded',
}


def kpl_post(params, host='hq', retries=2, timeout=8):
    """开盘啦通用 POST，errcode=0 返回 json，否则 None。"""
    body = {'PhoneOSNew': 1, 'apiv': 'w35'}
    body.update(params)
    try:
        j = post(KPL_URLS[host], headers=KPL_HDR, data=body, retries=retries, timeout=timeout).json()
        if str(j.get('errcode')) == '0':
            return j
    except Exception:
        pass
    return None


def kpl_mood():
    """开盘啦全市场情绪：涨跌家数、涨停/跌停家数、沪深京成交额（亿元）、昨日成交额。"""
    j = kpl_post({'c': 'MarketMood', 'a': 'MoodNumCount', 'apiv': 'w43', 'VerSion': '5.22.0.2'},
                 host='hwshq')
    d = (j or {}).get('list') or {}
    try:
        up, down = int(d['SZJS']), int(d['XDJS'])
        zt, dt = int(d['ZTJS']), int(d['DTJS'])
        amt = round(float(d['qscln']) / 1e4, 2)
        prev_amt = round(float(d['q_zrcs']) / 1e4, 2)
        if up + down < 1000 or amt <= 0:
            return None
        return {'up': up, 'down': down, 'zt': zt, 'dt': dt, 'amt': amt, 'prev_amt': prev_amt}
    except (KeyError, TypeError, ValueError):
        return None


def kpl_rise_fall():
    """开盘啦涨跌停/炸板统计：[涨停, 跌停, 自然涨停, 曾跌停, 炸板率, 炸板, 日期]。"""
    j = kpl_post({'c': 'HomeDingPan', 'a': 'RiseFallAnalysis', 'apiv': 'w43',
                  'VerSion': '5.22.0.2'}, host='hwshq')
    info = ((j or {}).get('info') or [None])[0]
    if not isinstance(info, list) or len(info) < 7:
        return None
    try:
        return {'zt': int(info[0]), 'dt': int(info[1]), 'zb': int(info[5]),
                'zbl': float(info[4]), 'day': str(info[6])}
    except (TypeError, ValueError):
        return None


def kpl_capacity():
    """开盘啦官方分钟级预测量能曲线：交易时段取不超过当前分钟的最后一条，非交易时段取最后一条。"""
    j = kpl_post({'c': 'HomeDingPan', 'a': 'MarketCapacity', 'apiv': 'w31',
                  'PhoneOSNew': 2, 'VerSion': '5.12.0.1', 'Type': 0}, host='hq')
    trends = (((j or {}).get('info') or {}).get('trends') or [])
    if not isinstance(trends, list) or not trends:
        return None
    now = datetime.now(timezone(timedelta(hours=8)))
    hm = now.hour * 100 + now.minute
    # 仅当日交易时段按分钟截断；盘前/盘后/周末/节假日均取最近交易日最后一条（15:00 收盘预测量能）
    rf = kpl_rise_fall() or {}
    intraday = 930 <= hm < 1500 and rf.get('day') == now.strftime('%Y-%m-%d')
    if intraday:
        row = None
        for x in trends:
            try:
                t = int(str(x[0]).replace(':', ''))
            except (IndexError, TypeError, ValueError):
                continue
            if t <= hm:
                row = x
            else:
                break
    else:
        row = trends[-1]
    if not row or len(row) < 6:
        return None
    m = re.search(r'(\d+(?:\.\d+)?)亿\(([+-]?[\d.]+)%,(增量|缩量)(\d+(?:\.\d+)?)亿\)', str(row[5]))
    if not m:
        return None
    return {'slot': str(row[0]), 'pred': float(m.group(1)), 'pct': float(m.group(2)),
            'diff': float(m.group(4)) * (1 if m.group(3) == '增量' else -1)}


EM_UT = '7eea3edcaed734bea9cbfc24409ed989'
EM_ZT_URL = 'https://push2ex.eastmoney.com/'
EM_HDR = {'User-Agent': UA, 'Referer': 'https://quote.eastmoney.com/'}
ARCHIVE_MAX = 60   # 归档保留 60 个交易日（≈3 个月）：与 bt_data 缓存同步，支撑回测样本
# 开盘啦 vs 东财 涨停池家数偏差告警阈值（家）
ZT_DIFF_ALERT = int(os.environ.get("ZT_DIFF_ALERT") or 5)


def kpl_plate_rmap(date=None):
    """开盘啦涨停复盘（当日实时 / 指定历史交易日），返回 (板块Top, 个股原因映射)。
    个股行 [0]代码 [4]涨幅 [6]涨停时间epoch [8]封单额 [9]连板标签 [10]连板数
    [11]涨停原因短标签 [12]题材标签 [16]归因板块 [17]详细原因。失败返回 ([], {})。"""
    body = {'PhoneOSNew': 1, 'apiv': 'w47', 'VerSion': '6.2.20.2', 'st': 100, 'Index': 0}
    if date:
        d = '%s-%s-%s' % (date[:4], date[4:6], date[6:8])
        body.update({'c': 'HisLimitResumption', 'a': 'GetPlateInfo_w38', 'Date': d})
        host = 'his'
    else:
        body.update({'c': 'DailyLimitResumption', 'a': 'GetPlateInfo_w38', 'apiv': 'w42', 'st': 1000})
        host = 'whhq'
    try:
        j = post(KPL_URLS[host], headers=KPL_HDR, data=body, retries=2, timeout=8).json()
        if str(j.get('errcode')) != '0':
            return [], {}
        top, rmap = [], {}
        for p in (j.get('list') or []):
            name, stocks = p.get('ZSName') or '', p.get('StockList') or []
            if not stocks or name in ('其他', 'ST板块'):
                continue
            top.append([name, len(stocks)])
            for r in stocks:
                if isinstance(r, list) and len(r) > 11 and re.match(r'^\d{6}$', str(r[0])):
                    rmap[str(r[0])] = {
                        'reason': str(r[11] or ''), 'tags': str(r[12] or ''),
                        'plate': str(r[16] or ''), 'detail': str(r[17] or ''),
                        'lbc': r[10] if isinstance(r[10], (int, float)) else 1,
                        'fbt': r[6] if isinstance(r[6], (int, float)) else None,
                        'fund': r[8] if isinstance(r[8], (int, float)) else None,
                        'zdp': r[4] if isinstance(r[4], (int, float)) else None,
                    }
        return sorted(top, key=lambda kv: -kv[1])[:8], rmap
    except Exception:
        return [], {}


def kpl_info_rows(j):
    info = (j or {}).get('info') or []
    if info and isinstance(info[0], list) and info[0] and isinstance(info[0][0], list):
        return info[0]
    return info


def kpl_ep_to_hhmmss(ts):
    if not isinstance(ts, (int, float)) or ts < 1e9:
        return None
    t = datetime.fromtimestamp(ts, timezone(timedelta(hours=8)))
    return int(t.strftime('%H%M%S'))


def kpl_zt_pool(rmap=None, zbc_map=None, lbc_map=None):
    """开盘啦涨停个股明细（PidType 1..5，脏行剔除；ST 不另行过滤），与 ztfp 同款口径。
    成交额来自明细第 11 位、主力净额来自第 8 位；炸板次数用东财涨停池同代码补齐。
    连板数用东财涨停池同代码 lbc 校准（开盘啦复盘连板数盘中滞后，2 板仍标「首板」1）；
    东财缺失时退开盘啦 rmap.lbc 与 PidType 分组（1 首板 / 2 二板 / 3 三板）。"""
    rmap, zbc_map, lbc_map = rmap or {}, zbc_map or {}, lbc_map or {}
    out = []
    for pid in range(1, 6):
        body = {'PhoneOSNew': 1, 'apiv': 'w39', 'VerSion': '5.18.0.2', 'Order': 0,
                'st': 2000, 'Index': 0, 'PidType': pid, 'Type': 4,
                'c': 'HomeDingPan', 'a': 'DailyLimitPerformance'}
        try:
            j = post(KPL_URLS['whhq'], headers=KPL_HDR, data=body, retries=1, timeout=8).json()
        except Exception:
            continue
        if str(j.get('errcode')) != '0':
            continue
        for r in kpl_info_rows(j):
            if not isinstance(r, list) or len(r) < 9 or not re.match(r'^\d{6}$', str(r[0])):
                continue
            if is_st_name(r[1]):
                continue
            c = str(r[0])
            m = rmap.get(c, {})
            tags = m.get('reason') or r[12] or r[5] or ''
            pid_lb = pid if pid in (1, 2, 3) else 1  # PidType 1 首板 / 2 二板 / 3 三板
            out.append({
                'c': c, 'n': str(r[1] or ''), 'lbc': lbc_map.get(c) or max(m.get('lbc') or 1, pid_lb),
                'fbt': kpl_ep_to_hhmmss(r[4]), 'lbt': kpl_ep_to_hhmmss(r[4]),
                'fund': m.get('fund') if m.get('fund') is not None else r[6],
                'hybk': str(r[5] or ''), 'zbc': zbc_map.get(c, 0),
                'zdp': m.get('zdp') if m.get('zdp') is not None else (r[-1] if len(r) > 20 else None),
                'amount': r[11] if len(r) > 11 and isinstance(r[11], (int, float)) else None,
                'zljlr': r[8] if len(r) > 8 and isinstance(r[8], (int, float)) else None,
                'kpl_reason': tags,
            })
    return out if out else None


def kpl_zb_pool():
    """开盘啦炸板个股明细（DailyLimitPerformance2 Type=5，PidType=1/2）。
    PidType=1 行带炸板时间戳；PidType=2 行无时间戳且掺有大幅回撤股，调用方需按东财炸板池过滤。"""
    out = {}
    for pid in (1, 2):
        body = {'PhoneOSNew': 1, 'apiv': 'w43', 'VerSion': '5.22.0.2', 'Order': 1,
                'PidType': pid, 'Type': 5, 'st': 1000, 'Index': 0,
                'c': 'HomeDingPan', 'a': 'DailyLimitPerformance2'}
        try:
            j = post(KPL_URLS['whhq'], headers=KPL_HDR, data=body, retries=1, timeout=8).json()
        except Exception:
            continue
        if str(j.get('errcode')) != '0':
            continue
        for r in kpl_info_rows(j):
            if not isinstance(r, list) or len(r) < 18 or not re.match(r'^\d{6}$', str(r[0])):
                continue
            c = str(r[0])
            if pid == 2 and c in out:
                continue
            ts = r[13] if pid == 1 and isinstance(r[13], (int, float)) and r[13] > 1e9 else None
            out[c] = {'c': c, 'n': str(r[1] or ''), 'fbt': kpl_ep_to_hhmmss(ts),
                      'hybk': str(r[6] or ''), 'zdp': r[5] if isinstance(r[5], (int, float)) else None}
    return list(out.values()) if out else None


def em_zt_rows(date=None):
    """东财涨停池明细 {code: row} 与 qdate，用于补炸板次数(zbc)及开盘啦不可用时的回退。
    盘前/非交易时段当天无数据时自动回溯最近有数据的交易日，避免炸板次数全为 0。"""
    def _one(ds):
        u = ('%s%s?ut=%s&dpt=wz.ztzt&Pageindex=0&pagesize=500&sort=fbt:asc&date=%s' %
             (EM_ZT_URL, 'getTopicZTPool', EM_UT, ds))
        try:
            d = get(u, headers=EM_HDR, retries=2, timeout=10).json().get('data') or {}
            pool = d.get('pool') or []
            return ({str(x.get('c')): x for x in pool if x.get('c')},
                    str(d.get('qdate') or ds)) if pool else ({}, '')
        except Exception:
            return {}, ''

    if date:
        rows, qd = _one(date)
        if rows:
            return rows, qd
    today = datetime.now(timezone(timedelta(hours=8))).date()
    for back in range(0, 16):
        ds = (today - timedelta(days=back)).strftime('%Y%m%d')
        if back > 0 and datetime.strptime(ds, '%Y%m%d').weekday() >= 5:
            continue
        rows, qd = _one(ds)
        if rows:
            return rows, qd
    return {}, ''


def em_dt_rows(date=None):
    """东财全市场跌停池代码列表，按指定交易日回退最近有数据的交易日；失败返回 []。"""
    def _one(ds):
        _tc, codes = em_pool('getTopicDTPool', 'fund:asc', ds)
        return codes if _tc else []
    if date:
        got = _one(date)
        if got:
            return got
    today = datetime.now(timezone(timedelta(hours=8))).date()
    for back in range(0, 16):
        ds = (today - timedelta(days=back)).strftime('%Y%m%d')
        if back > 0 and datetime.strptime(ds, '%Y%m%d').weekday() >= 5:
            continue
        got = _one(ds)
        if got:
            return got
    return []


def em_pool(ep, sort, date, detail=False):
    """东财历史涨停/跌停/炸板池，返回 (家数tc, 代码列表)；detail=True 时追加原始明细行。
    失败返回 (None, [])（detail 时 (None, [], [])）。"""
    u = ('%s%s?ut=%s&dpt=wz.ztzt&Pageindex=0&pagesize=500&sort=%s&date=%s' %
         (EM_ZT_URL, ep, EM_UT, sort, date))
    try:
        d = get(u, headers=EM_HDR, retries=2, timeout=10).json().get('data') or {}
        rows = d.get('pool') or []
        if detail:
            return int(d.get('tc') or len(rows)), [str(x.get('c')) for x in rows if x.get('c')], rows
        return int(d.get('tc') or len(rows)), [str(x.get('c')) for x in rows if x.get('c')]
    except Exception:
        return (None, [], []) if detail else (None, [])


def eod_pools(date):
    """收盘定稿时一次取齐东财涨停/跌停/炸板三池：
    返回 (zt_tc, zt_codes, dt_tc, dt_codes, zb_tc, zb_codes)。"""
    zt_tc, zt_codes = em_pool('getTopicZTPool', 'fbt:asc', date)
    dt_tc, dt_codes = em_pool('getTopicDTPool', 'fund:asc', date)
    zb_tc, zb_codes = em_pool('getTopicZBPool', 'fbt:asc', date)
    return zt_tc, zt_codes, dt_tc, dt_codes, zb_tc, zb_codes


# ---------------- 东财概念全成分股（push2 clist，静默降级） ----------------
EM_CLIST_HOSTS = ['https://push2.eastmoney.com/api/qt/clist/get',
                  'https://82.push2.eastmoney.com/api/qt/clist/get']
EM_CLIST_HDR = {'User-Agent': UA, 'Referer': 'https://quote.eastmoney.com/'}


def _fnum(x):
    try:
        return float(x)
    except (TypeError, ValueError):
        return None


def em_clist(fs, fields='f12,f14,f3,f62', pn=1, pz=100, fid='f3'):
    """东财 push2 clist 通用取数；失败返回 None（与合法空列表区分），不抛出。"""
    params = {'pn': pn, 'pz': pz, 'po': 1, 'np': 1, 'fltt': 2, 'invt': 2,
              'fid': fid, 'fs': fs, 'fields': fields}
    for host in EM_CLIST_HOSTS:
        try:
            j = get(host, headers=EM_CLIST_HDR, params=params, retries=0, timeout=6).json()
            return ((j or {}).get('data') or {}).get('diff') or []
        except Exception:
            continue
    return None


def em_concept_boards():
    """东财概念板块列表 [{name, bk, chg, main}]；f3 涨幅、f62 主力净额。分页拉全（单页上限100），
    push2 时通时断，失败重试 2 轮（最多 5 页 ≈ 500 个板块），仍失败返回 [] 触发静默降级。"""
    for _ in range(2):
        out, bad = [], False
        for pn in range(1, 6):
            diff = em_clist('m:90+t:3', pz=100, pn=pn)
            if diff is None:
                bad = True
                break
            for x in diff:
                name, bk = str(x.get('f14') or ''), str(x.get('f12') or '')
                if not name or not bk.startswith('BK'):
                    continue
                out.append({'name': name, 'bk': bk,
                            'chg': _fnum(x.get('f3')), 'main': _fnum(x.get('f62'))})
            if len(diff) < 100:
                break
        if not bad and out:
            return out
        time.sleep(0.5)
    return []


def em_concept_members(bk, max_pages=3):
    """东财概念成分股（按涨幅降序最多 3 页 ≈ 300 只，够「跟风观察」取涨幅/主力 top6）；f3 涨幅、f62 主力净额。
    单板块失败重试 1 轮，仍失败返回 []。"""
    for _ in range(2):
        out, bad = [], False
        for pn in range(1, max_pages + 1):
            diff = em_clist('b:' + bk, pn=pn, pz=100)
            if diff is None:
                bad = True
                break
            for x in diff:
                c = str(x.get('f12') or '')
                if not re.match(r'^\d{6}$', c):
                    continue
                chg = _fnum(x.get('f3'))
                out.append({'code': c, 'name': str(x.get('f14') or ''),
                            'chg': round(chg, 2) if chg is not None else None, 'main': _fnum(x.get('f62'))})
            if len(diff) < 100:
                break
        if not bad:
            return out
        time.sleep(0.4)
    return []


def em_group_members(group_defs, max_boards=18):
    """按主线组关键词匹配东财概念板块并拉取全成分股，返回 ({group_key: [members]}, {group_key: [板块名]})。
    group_defs 支持 (key, kws) 或 (key, kws, tags)；板块列表或成分股不可用即静默降级为空。"""
    boards = em_concept_boards()
    if not boards:
        return {}, {}
    tasks, seen = [], set()
    for item in group_defs:
        key, kws = item[0], item[1]
        hit = [b for b in boards if kw_hit(b['name'], key, kws)]
        # 展示名优先（kws[0]），其次命中关键词更长者，再按涨幅/主力
        hit.sort(key=lambda b: (0 if kws and kws[0] in b['name'] and kw_hit(b['name'], key, kws) else 1,
                                -max((len(k) for k in kws if k in b['name']), default=0),
                                -(b['chg'] if b['chg'] is not None else -99),
                                -(b['main'] if b['main'] is not None else -1e18)))
        for b in hit[:2]:
            if b['bk'] not in seen:
                seen.add(b['bk'])
                tasks.append((key, b))
    if len(tasks) > max_boards:
        tasks = tasks[:max_boards]

    def _one(t):
        key, b = t
        return key, b['name'], em_concept_members(b['bk'])

    out, bmap = {}, {}
    with ThreadPoolExecutor(4) as ex:
        for key, bname, rows in ex.map(_one, tasks):
            if rows:
                out.setdefault(key, []).extend(rows)
                bmap.setdefault(key, []).append(bname)
    for key in out:
        ded = {}
        for r in out[key]:
            c = r['code']
            if c not in ded or (r['chg'] if r['chg'] is not None else -99) > \
                    (ded[c]['chg'] if ded[c]['chg'] is not None else -99):
                ded[c] = r
        out[key] = list(ded.values())
    return out, bmap


def concept_cache_path(out_path):
    return os.path.join(os.path.dirname(os.path.abspath(out_path)), 'concept_cache.json')


def save_concept_cache(path, members_by_key):
    """把当日成功拉到的东财概念成分（仅代码/名称）落盘，供 push2 断线时兜底。"""
    groups = {}
    for k, rows in (members_by_key or {}).items():
        if rows:
            groups[k] = [[r['code'], r.get('name') or ''] for r in rows]
    if not groups:
        return False
    day = datetime.now(timezone(timedelta(hours=8))).strftime('%Y%m%d')
    try:
        old = {}
        try:
            j = json.load(open(path, encoding='utf-8'))
            if j.get('date') == day:
                old = j.get('groups') or {}
        except Exception:
            old = {}
        old.update(groups)
        with open(path, 'w', encoding='utf-8') as f:
            json.dump({'date': day, 'groups': old}, f, ensure_ascii=False, separators=(',', ':'))
        return True
    except Exception:
        return False


def load_concept_cache(path):
    """读取当日缓存的概念成分，返回 {group_key: [{code, name, chg, main}]}；非当日/损坏返回 {}。"""
    try:
        j = json.load(open(path, encoding='utf-8'))
    except Exception:
        return {}
    if j.get('date') != datetime.now(timezone(timedelta(hours=8))).strftime('%Y%m%d'):
        return {}
    out = {}
    for k, rows in (j.get('groups') or {}).items():
        lst = []
        for r in rows or []:
            if isinstance(r, (list, tuple)) and r:
                lst.append({'code': str(r[0]), 'name': r[1] if len(r) > 1 else '',
                            'chg': None, 'main': None})
        if lst:
            out[k] = lst
    return out


SINA_NODE_API = ('https://vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/'
                 'Market_Center.getHQNodeData')
SINA_NODES_API = ('https://vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/'
                  'Market_Center.getHQNodes')
_SINA_NODES = None


def sina_concept_nodes():
    """新浪概念节点 {概念名: node}（gn_/chgn_ 开头），一次拉全量并内存缓存；失败返回 {}。"""
    global _SINA_NODES
    if _SINA_NODES is not None:
        return _SINA_NODES
    try:
        j = json.loads(get(SINA_NODES_API, headers=SINA_HEAD, timeout=12).text)
    except Exception:
        return {}
    out = {}

    def walk(n):
        if isinstance(n, list):
            if len(n) == 3 and isinstance(n[0], str) and isinstance(n[2], str):
                if n[2].startswith('gn_') or n[2].startswith('chgn'):
                    out[n[0]] = n[2]
            for x in n:
                walk(x)

    walk(j)
    _SINA_NODES = out
    return out


def sina_concept_members(node, max_pages=3):
    """新浪概念成分 [{code,name,chg,main}]，按涨幅降序；失败返回 []。"""
    out = []
    for pn in range(1, max_pages + 1):
        try:
            j = json.loads(get(SINA_NODE_API, headers=SINA_HEAD, timeout=12, params={
                'page': pn, 'num': 100, 'sort': 'changepercent', 'asc': 0,
                'node': node, 'symbol': '', '_s_r_a': 'page'}).text)
        except Exception:
            return out
        if not isinstance(j, list):
            break
        for x in j:
            c = str(x.get('code') or '')
            if not re.match(r'^\d{6}$', c):
                continue
            try:
                chg = float(x.get('changepercent'))
            except (TypeError, ValueError):
                chg = None
            out.append({'code': c, 'name': x.get('name') or '', 'chg': chg, 'main': None})
        if len(j) < 100:
            break
    return out


def sina_group_members(group_defs, max_per_group=2):
    """东财 push2 断线时的第二概念源：新浪概念节点匹配 + 全成分股（涨幅由新浪给出）。"""
    nodes = sina_concept_nodes()
    if not nodes:
        return {}
    out = {}
    for key, kws in group_defs:
        scored = []
        for nm, nd in nodes.items():
            if kw_hit(nm, key, kws):
                m = max((len(k) for k in kws if k in nm), default=0)
                scored.append((0 if nm == kws[0] else 1, -m, len(nm), nm, nd))
        scored.sort()
        # 只取最高分（展示名全等/最长关键词命中）的节点；该层无成分再逐层下探
        ded = {}
        levels = []
        for s in scored:
            lv = (s[0], s[1])
            if not levels or levels[-1][0] != lv:
                levels.append((lv, []))
            if len(levels[-1][1]) < max_per_group:
                levels[-1][1].append(s)
        for lv, items in levels:
            for *_x, nm, nd in items:
                for r in sina_concept_members(nd):
                    c = r['code']
                    if c not in ded or (r['chg'] or -99) > (ded[c]['chg'] or -99):
                        ded[c] = r
            if ded:
                break
        if ded:
            out[key] = list(ded.values())
    return out


def tx_quotes(codes):
    """腾讯批量行情：返回 {code: 涨跌幅%}，用于统计昨日涨停股今日表现"""
    out = {}
    codes = list(dict.fromkeys(codes))
    for i in range(0, len(codes), 50):
        batch = codes[i:i + 50]
        q = ','.join(('sh' if c[0] == '6' else 'sz' if c[0] in '03' else 'bj') + c for c in batch)
        try:
            r = get('https://qt.gtimg.cn/q=' + q,
                    headers={'User-Agent': UA}, retries=2, timeout=6)
            r.encoding = 'gbk'
            for line in r.text.split(';'):
                line = line.strip()
                if '"' not in line or '~' not in line:
                    continue
                f = line[line.index('"') + 1:line.rindex('"')].split('~')
                if len(f) > 32 and re.match(r'v_[a-z]{2}(\d{6})="', line):
                    m = re.match(r'v_[a-z]{2}(\d{6})="', line)
                    try:
                        out[m.group(1)] = float(f[32])
                    except ValueError:
                        pass
        except Exception:
            pass
    return out


def _archive_key(u, td):
    """由 u(MM-DD HH:MM) 与 td(MM-DD) 拼出 YYYYMMDD 归档键；仅收盘定稿(同日>=15:30)有效。"""
    m = re.match(r'^(\d\d)-(\d\d) (\d\d):(\d\d)$', u or '')
    if not m or not td or len(td) != 5:
        return None
    if u[:5] != td:
        return None
    if int(m.group(3)) * 60 + int(m.group(4)) < 15 * 60 + 30:
        return None
    year = datetime.now(timezone(timedelta(hours=8))).year
    # 跨年护栏：归档月日显著晚于当前月日说明属上一年度
    cur_md = datetime.now(timezone(timedelta(hours=8))).strftime('%m-%d')
    if u[:5] > cur_md and (int(u[:2]) - int(cur_md[:2])) > 6:
        year -= 1
    return '%04d%s' % (year, td.replace('-', ''))


def _review_text(prev, entry):
    """一句话复盘：昨日同口径主线今日延续/降温/退潮 + 今日主线与次主线"""
    pk = prev.get('kpl') or []
    ck = entry.get('kpl') or []
    pname = pk[0][0] if pk else ''
    ctop = ck[:3]
    if not ctop:
        return ''
    tname, tnum = ctop[0][0], ctop[0][1]
    sec = ('；「%s」（%d 只）居次' % (ctop[1][0], ctop[1][1])) if len(ctop) > 1 else ''
    if not pname:
        return '今日开盘啦主线「%s」（%d 只）%s。' % (tname, tnum, sec)
    pnum = pk[0][1]
    if pname == tname:
        return '昨日主线「%s」（%d 只）今日延续（%d 只），仍为最强方向%s。' % (pname, pnum, tnum, sec)
    if pname in [x[0] for x in ctop[1:]]:
        return '昨日主线「%s」（%d 只）今日降温退居次席，主线切换至「%s」（%d 只）。' % (pname, pnum, tname, tnum)
    return '昨日主线「%s」（%d 只）今日退潮，主线切换至「%s」（%d 只）%s。' % (pname, pnum, tname, tnum, sec)


def sync_archive(data, archive_path):
    """收盘(15:30 后)将当日定稿写入 archive.json（滚动 30 个交易日），盘中不写。
    归档条目与实时快照同构，另附 kpl(开盘啦同口径主线) / zt_codes / 三池家数 /
    prev_perf(昨日榜单今日表现) / review(一句话复盘)，供前端完整快照切换与复盘闭环。"""
    key = _archive_key(data.get('u'), data.get('td'))
    if not key:
        return False
    try:
        arc = json.load(open(archive_path, encoding='utf-8'))
        if not isinstance(arc, dict):
            arc = {}
    except Exception:
        arc = {}
    old = arc.get(key)
    # 同日已收盘定稿且数据完整则不覆盖；旧版 15:00 抢跑写入的空档（涨停 0/晋级 0）允许数据齐后覆盖修复
    if isinstance(old, dict) and old.get('zt_codes') and old.get('dt_tc') is not None \
            and old.get('zb_tc') is not None and old.get('kpl'):
        return False

    zt_tc, zt_codes, dt_tc, dt_codes, zb_tc, zb_codes = eod_pools(key)
    zt_codes = zt_codes or []
    if (not zt_codes) or not zt_tc or dt_tc is None or zb_tc is None:
        print("archive defer: %s 三池未出齐 zt=%s dt=%s zb=%s" % (key, zt_tc, dt_tc, zb_tc), flush=True)
        return False
    # 按指定交易日取开盘啦历史复盘，避免 15:00 刚收盘时实时接口仍返回上一交易日导致主线错位一天
    kpl, rmap = kpl_plate_rmap(key)
    if not kpl:
        kpl, rmap = kpl_plate_rmap()
    if not kpl or len(set(rmap) & set(zt_codes)) / max(1, len(zt_codes)) < 0.3:
        print("archive defer: %s 开盘啦复盘未对齐 zt=%d kpl=%d" % (key, len(zt_codes), len(rmap)), flush=True)
        return False

    entry = dict(data)
    # 保留按日归档的模拟交易提示记录（trade_sim.prune_alerts 写入），避免定稿覆盖时丢失
    if isinstance(old, dict) and old.get('alerts'):
        entry['alerts'] = old['alerts']
    # 保留盘后挂上的龙虎榜（attach_lhb 写入）
    if isinstance(old, dict) and old.get('lhb'):
        entry['lhb'] = old['lhb']
    entry['kpl'] = kpl
    entry['kpl_src'] = 'kpl' if kpl else ''
    entry['zt_codes'] = zt_codes
    entry['zt_tc'] = zt_tc if zt_tc is not None else len(zt_codes)
    entry['dt_tc'] = dt_tc
    entry['zb_tc'] = zb_tc

    days = sorted(k for k in arc if len(k) == 8 and k.isdigit())
    prev_key = None
    for d0 in days:
        if d0 < key:
            prev_key = d0
        else:
            break
    if prev_key:
        prev = arc[prev_key]
        pcodes = prev.get('zt_codes') or []
        if pcodes:
            qmap = tx_quotes(pcodes)
            chgs = [qmap[c] for c in pcodes if c in qmap]
            zt_set, dt_set, zb_set = set(zt_codes), set(dt_codes), set(zb_codes)
            adv = sum(1 for c in pcodes if c in zt_set)
            fell = sum(1 for c in pcodes if c in dt_set)
            broken = sum(1 for c in pcodes if c in zb_set)
            avg = round(sum(chgs) / len(chgs), 2) if chgs else None
            pk = prev.get('kpl') or []
            entry['prev_perf'] = {
                'date': prev_key, 'total': len(pcodes), 'adv': adv,
                'adv_rate': round(adv / len(pcodes) * 100, 1) if pcodes else None,
                'avg_chg': avg, 'dt': fell, 'zb': broken,
                'prev_top': pk[0][0] if pk else '',
            }
        entry['review'] = _review_text(prev, entry)
    else:
        entry['review'] = ('今日开盘啦主线「%s」（%d 只）启动。' % (kpl[0][0], kpl[0][1])) if kpl else ''

    arc[key] = entry
    keep = sorted(arc)[-ARCHIVE_MAX:]
    new_arc = {k: arc[k] for k in keep}
    text = json.dumps(new_arc, ensure_ascii=False, separators=(',', ':'))
    try:
        if os.path.exists(archive_path) and open(archive_path, encoding='utf-8').read() == text:
            return False
    except Exception:
        pass
    with open(archive_path, 'w', encoding='utf-8') as f:
        f.write(text)
    return True


# ---------------- 盘后龙虎榜（挂 archive[day]["lhb"]，不另开 schedule） ----------------
# 非交易时段 */15 快照每轮都会跑 main：19:00 起自动触发，19–21 点覆盖刷新抹平补录延迟，21 点冻结。
LHB_URL = "https://applhb.longhuvip.com/w1/api/index.php"
EM_DATA_URL = "https://datacenter-web.eastmoney.com/api/data/v1/get"
LHB_START_H = 19
LHB_FREEZE_H = 21


def fetch_lhb_kpl():
    """开盘啦龙虎榜：1 次请求全市场（约 77 只，已按股去重）。
    返回 (date 'YYYY-MM-DD', {code: [name, net_wan, circ_yi, board_state]})；BuyIn 口径=净买额（元）。"""
    try:
        j = post(LHB_URL, headers=KPL_HDR, timeout=10, data={
            'c': 'LongHuBang', 'a': 'GetStockList', 'st': '500',
            'apiv': 'w35', 'PhoneOSNew': '1'}).json()
    except Exception as e:
        print("lhb kpl fail: %s" % e, flush=True)
        return "", {}
    if str(j.get('errcode')) != '0':
        return "", {}
    day = str(j.get('Time') or '')
    st = j.get('Status') if isinstance(j.get('Status'), dict) else {}
    rows = {}
    for it in j.get('list') or []:
        code = str(it.get('ID') or '')
        if not re.match(r'^\d{6}$', code):
            continue
        rows[code] = [str(it.get('Name') or ''),
                      int(round(float(it.get('BuyIn') or 0) / 1e4)),      # 净买额（万元）
                      round(float(it.get('CircPrice') or 0) / 1e8, 1),    # 流通市值（亿）
                      str(st.get(code) or '')]
    return day, rows


def fetch_lhb_inst(day):
    """东财「机构买卖每日统计」：开盘啦龙虎榜没有机构字段，用东财补 {code: 机构净买(万元)}。"""
    try:
        j = get(EM_DATA_URL, headers={"User-Agent": UA, "Referer": "https://data.eastmoney.com/"},
                params={"reportName": "RPT_ORGANIZATION_TRADE_DETAILS",
                        "columns": "SECURITY_CODE,NET_BUY_AMT",
                        "filter": "(TRADE_DATE='%s')" % day,
                        "pageNumber": 1, "pageSize": 500, "source": "WEB", "client": "WEB"},
                timeout=12).json()
        out = {}
        for r in ((j.get('result') or {}).get('data') or []):
            c = str(r.get('SECURITY_CODE') or '')
            if re.match(r'^\d{6}$', c):
                out[c] = int(round(float(r.get('NET_BUY_AMT') or 0) / 1e4))
        return out
    except Exception as e:
        print("lhb inst fail: %s" % e, flush=True)
        return {}


def attach_lhb(arc_path):
    """盘后把当日龙虎榜挂到 archive[day]['lhb']（只写 archive，不动 market_latest）：
      lhb = {d: 'YYYY-MM-DD', n, inst_n, rows: {code: [name, 净买万元, 流通市值亿, 连板状态, 机构净买万元|null]}}
    19:00 前不跑（榜未出齐）；19–21 点每轮覆盖刷新；21 点后已有数据即冻结。
    """
    now = datetime.now(BJ_TZ)
    if now.hour < LHB_START_H:
        return False
    try:
        arc = json.load(open(arc_path, encoding='utf-8'))
    except Exception:
        return False
    if not isinstance(arc, dict) or not arc:
        return False
    keys = sorted(k for k in arc if len(k) == 8 and k.isdigit())
    if not keys:
        return False
    key = keys[-1]
    entry = arc[key]
    if not isinstance(entry, dict) or not entry.get('zt_codes'):
        return False  # 当日归档未定稿
    if now.hour >= LHB_FREEZE_H and (entry.get('lhb') or {}).get('rows'):
        return False
    day, rows = fetch_lhb_kpl()
    if not rows:
        return False
    if day and day.replace('-', '') != key:
        print("lhb skip: 榜单日 %s != 归档日 %s" % (day, key), flush=True)
        return False
    inst = fetch_lhb_inst(day) if day else {}
    lhb = {'d': day, 'n': len(rows), 'inst_n': len(inst),
           'rows': {c: v + [inst.get(c)] for c, v in rows.items()}}
    if json.dumps(entry.get('lhb'), sort_keys=True, ensure_ascii=False) == \
            json.dumps(lhb, sort_keys=True, ensure_ascii=False):
        return False
    entry['lhb'] = lhb
    arc[key] = entry
    tmp = arc_path + '.tmp'
    with open(tmp, 'w', encoding='utf-8') as f:
        json.dump(arc, f, ensure_ascii=False, separators=(',', ':'))
    os.replace(tmp, arc_path)
    return True


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "market_latest.json")
