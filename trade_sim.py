#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""10 万模拟盘 v2：对齐《小林交易执行手册》V1.1 的 A 股 T+1 交易引擎。

每轮由 GitHub Actions 在交易时段调用：
  1. 读取 market_latest.json（主线/情绪/涨停跌停/资金透视）与 archive.json（历史快照）
  2. 主动查询腾讯实时行情、新浪主力资金、开盘啦情绪、东财快讯、隔夜外盘、腾讯日K(MA10)
  3. 先处理持仓卖出（低开/初始止损/保本/移动止盈/分批止盈/主线退潮/时间止损），形成闭环
  4. 再按严格条件决定是否开新仓：
       · 单笔风险 1.5% 反推仓位（主板 5% 止损 → 30%、创业板 7.5% 止损 → 20%），单票 ≤50%，
         总仓 ≤ 情绪档位上限（强 100% / 中性 80% / 弱 50%）
       · 情绪/趋势/赚钱效应只做「降杠杆系数」不禁止开仓（仅账户极端回撤熔断）
       · 涨幅额度 ≤ 涨停幅度 1/2、连板过滤、板块可买池前 3、同主线只做一只（含重叠主线不叠加）
       · 止盈/止损统一按 R（初始止损距离）计算：+1R 止损上移保本、+1.5R 卖一半并启动移动止盈、-1R 硬止损
       · 9:38 后才允许开第一仓（9:35 全量限时 120s 备齐数据，9:38 插一次轻量引擎轮即下单，不等全量跑完、也不拖到 9:41）；14:57–15:00 收盘集合竞价只申报、15:00 按收盘价撮合成交；15:00–15:30 只推荐不开仓
  5. 持久化 trade_state.json（自动备份 .bak）供前端展示
"""
import json
import os
import re
import shutil
import sys
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

import requests

import fetch_market as fm

TZ = timezone(timedelta(hours=8))
INIT_CAPITAL = 100000.0
STATE_PATH = "trade_state.json"
STATE_VER = 3

# ---- 成本：佣金万 1 免五（无最低 5 元）；过户费万 0.1；印花税万 5（卖出）；滑点 0.15%/边 ----
FEE_COMM_RATE = 0.0001
FEE_MIN_COMM = 0.0
FEE_TRANSFER = 0.00001
FEE_STAMP = 0.0005
SLIP = 0.0015

# ---- 仓位与风控：单笔风险 1.5% 反推仓位，可满仓可空仓（T+1 当日无法止损，故留出隔夜跳空余量） ----
RISK_PER_TRADE = 0.015      # 单笔最大风险（成本价到初始止损价的亏损上限）
MAX_POS_PCT = 0.50          # 单票仓位上限
MAX_TOTAL_PCT = 1.00        # 总仓可满仓
MAX_POSITIONS = 3           # 常规最多同时持有 3 只（平时保持在 3 只左右）
MAX_HOLD_DAYS = 5           # 时间止损：交易日
MAX_HOLD_DAYS_TREND = 10    # 趋势未破（站上 10 日线且浮盈）可延长持有
MAX_HOLD_DAYS_LOSS = 3      # 持有 3 日仍亏损且未站上 10 日线 → 时间止损（不死扛）
BE_COST = 0.003             # 保本止损价 = 成本 +0.3%（覆盖双边佣金/印花税 + 卖出滑点，保本不变成小亏）
BREAKEVEN_R = 1.0           # 浮盈达 1R：止损上移到成本（保本）
TAKE_HALF_R = 1.5           # 浮盈达 1.5R 卖一半（主板 +7.5%、20cm +11.25%）
RATCHET_R = 1.5             # 浮盈达 1.5R 后启动移动止盈
RATCHET_GIVEBACK_R = 0.75   # 移动止盈：自最高价最多回吐 0.75R（主板 3.75%、20cm 5.625%）
STAGNANT_MIN = 45           # 见过 +1.5R 后在高位横 ≥45 交易分钟且走弱 → 离场
STOP_COOLDOWN_DAYS = 3      # 止损后 3 个交易日冷却
MAX_DAILY_STOPS = 2         # 当日止损 2 次后降杠杆
DD_HALF = 0.05              # 账户回撤 5% 降杠杆
DD_HALT = 0.12              # 账户回撤 12% 熔断
OPEN_HINT_FROM = 930                 # 9:30–9:38 开盘观察期：只做机会提示、不自动开仓
ENTRY_START, ENTRY_END = 938, 1500   # 9:38 起允许开第一仓（9:35 全量备齐数据，9:38 轻量引擎轮即下单，避开开盘 8 分钟噪声且不拖到 9:41）；含 14:57–15:00 收盘集合竞价
AFTER_START, AFTER_END = 1505, 1530  # 盘后固定价格交易（15:05–15:30，按收盘价成交）
POST_CLOSE_START, POST_CLOSE_END = 1500, 1530  # 收盘后候选机会提示窗口（15:00–15:30，只提示不下单）
CLOSE_AUC_START, CLOSE_AUC_END = 1457, 1500    # 收盘集合竞价 14:57–15:00：只申报、15:00 按撮合成交价（收盘价）结算
SNAP_MAX_AGE = 20           # 快照超过 20 分钟视为过期
TOPN_THEME = 3              # 每主线按「买点质量排名」最多 3 只开仓（非涨幅前三）
LAYER_ORDER = {"核心": 0, "人气": 1, "涨幅": 2, "资金": 3}  # 题材内角色分层（仅弱加分/展示，全天不作准入门槛）
CHASE_RATIO = 0.5           # 追涨额度上限 = 当日涨停幅度 × 0.5（主板约 5%、创业板约 10%）
# 百分制综合评分（满分 100，六维预算合计 100）：
# ①板块环境 18 + ②题材地位/热度 8 + ③资金与量能 16 + ④位置与形态 14
# + ⑤六式确认买点 40 + ⑥协同与板位 4 = 100，负分项为风控扣分，最终 clamp 至 [0,100]
SCORE_CAP = 100.0
SETUP_BONUS = 20            # 六式确认买点缺省权重（按形态确认强度分档见 SETUP_WEIGHT）
SETUP_STACK_BONUS = 8       # 每多命中一式共振的加分（最多计 3 式，避免无上限膨胀）
SETUP_MAX_COUNT = 3         # 共振计分上限（第 4 式起不再加分，仅作提示文本）
# A股盘中证据强度排序：放量突破/竞价抢筹(右侧确认) > 尾盘强证据 > 回踩承接/蓄势(需次日验证)
SETUP_WEIGHT = {"竞价抢筹": 24, "二次突破": 24, "尾盘突袭": 22,
                "竞价弱转强": 22, "均线承接": 20, "弱转强": 20, "横盘蓄势": 20}
# A股证据族：同一动作的重复标签（放量突破=竞价抢筹/二次突破；回踩承接=均线承接/弱转强/横盘蓄势；
# 尾盘=尾盘突袭）共振只给少量加分；跨族共振（如 弱转强+二次突破）才是独立证据，给足共振分。
SETUP_FAMILY = {"竞价抢筹": "突破", "二次突破": "突破", "尾盘突袭": "尾盘",
                "尾盘异动": "尾盘", "竞价弱转强": "超预期",
                "均线承接": "承接", "弱转强": "承接", "横盘蓄势": "承接"}
SETUP_SAME_FAMILY_BONUS = 4    # 同族共振加分
CNF_TIER_NO_SETUP = 0.85       # 确认度系数：未命中六式确认买点（降权参与排行，不占前排）
CNF_TIER_PROMPT = 0.92         # 确认度系数：仅尾盘异动提示档（证据不足，小幅降权）
USE_HOT_GATE = os.environ.get("HOT_GATE", "0") == "1"    # 旧热度硬门槛开关（默认关：热榜只加分不否决）
TAIL_EVIDENCE = os.environ.get("TAIL_EVIDENCE", "1") != "0"  # 尾盘末段量价证据判定（A/B 开关）
PROMPT_ONLY_SETUPS = ("尾盘异动",)   # 尾盘证据不足的形态：只做提示，不加分、不计共振、不自动开仓
TAIL_MIN_CHG30 = 1.0        # 尾盘突袭：14:30 后涨幅 ≥1%
TAIL_MIN_SHARE30 = 12.0     # 尾盘突袭：末 30 分钟成交额占当日 ≥12%
TAIL_VWAP_UP = 0.0          # 尾盘突袭：分时均价线末段须上移
HOT_SCAN_FROM, HOT_SCAN_END = 932, 1457   # 热榜票买点扫描窗口（开盘 2 分钟后至收盘集合竞价前）
HOT_SCAN_GAP = 0            # 热榜票买点扫描最小间隔（秒）：机会/买点提示不限时间，每轮都扫
HOT_SCAN_N = 100            # 热榜取前 N（1h 榜 + 日榜各前 N，去重后约 100–170 只）
SETUP_CHG_STEP = 0.6        # 机会/买点再次提示的涨跌幅明显变化阈值（百分点，0.5%-0.8% 内）
ALERT_KEEP_DAYS = 2         # 提示记录保留最近 2 天，更早的随当日快照归档到 archive.json
ALERT_WIN_START, ALERT_WIN_END = 800, 1600  # 模拟交易活动窗口：交易日 08:00–16:00（8小时，窗口外整模块不更新、不写状态）
OP_PROMPT_MAX = 120         # 当日跟踪提示的标的数上限
HOT_SLOT_EXTRA = 3          # 好的热榜游资买点票可在 3 个常规仓位之外再加 3 个仓位（总持仓上限 = MAX_POSITIONS + 3 = 6）
HOT_RISK_TIERS = (0.018, 0.022, 0.025)   # 热榜游资买点单笔风险：1式1.8% / 2式2.2% / 3式及以上2.5%（多式共振给更大仓位）
HOT_MAX_POS_PCT = 0.40      # 热榜单票仓位上限（低于主线 50%：T+1 跳空下控制单票隔夜集中度，多式共振也不再顶到 50%）
TOTAL_SCALE_MIN = 0.25      # 总仓降杠杆下限：弱市/回撤/连续止损叠加后总仓最低保留 25%（不会压到 10% 以下形同空仓）
BREAKOUT_SETUPS = ("竞价抢筹", "二次突破")   # 右侧突破型买点（放宽涨幅额度，主板 7% / 20cm 12%）
BREAKOUT_CAP_MAIN = 7.0
BREAKOUT_CAP_20CM = 12.0
AUCTION_GAP_FROM = 1000      # 9:45–10:00 早盘赚钱效应用「昨日涨停今日竞价高开率」判定，10:00 起改用实时均涨/晋级率
AUCTION_GAP_WEAK_RATE = 35.0 # 竞价高开率（昨日涨停今日高开家数占比）< 35% 视为赚钱效应弱 → 降杠杆
AUCTION_GAP_WEAK_AVG = -0.5  # 或昨日涨停今日平均高开幅度 < -0.5%（大面积低开）同样视为弱
ATR_N = 14                  # ATR 周期
ATR_MULT = 1.2              # R = 1.2 × ATR / 价格（止损距离）
ATR_STOP_MIN, ATR_STOP_MAX = 0.04, 0.09           # 主板动态止损距离限制 4%–9%
ATR_STOP_MIN_20CM, ATR_STOP_MAX_20CM = 0.05, 0.12  # 创业板 20cm 单独放宽 5%–12%

# ---- 开盘集合竞价（9:15–9:25）----
AUCTION_OPEN = 915                      # 9:15 起有竞价行情（9:15–9:20 可撤单，仅作行情接收下限）
AUCTION_START, AUCTION_END = 920, 925   # 9:20:00–9:24:59 不可撤单期：竞价数据才真实，核心判定窗口
AUCTION_MIN_CHG = 2.0                   # 龙头竞价涨幅下限 %
AUCTION_BOARDS_MAX = 3                  # 竞价打板不做 4 板及以上
ALL_CODES_CACHE = "all_codes.json"       # 全市场代码表缓存（腾讯排行接口分页，一日一次）
MKT_OPEN_END = 930                       # 9:25–9:30 撮合等待段（全市场开盘价快照取数窗口上界）

# ---- 竞价弱转强 v3（隔日超预期；默认只提示不下单，阈值参数化待 ≥60 日回测校准）----
WEAK_AUC_FROM, WEAK_AUC_TO = 920, 925       # 9:20–9:25 不可撤单期：判「超预期竞价」
WEAK_CONFIRM_FROM, WEAK_CONFIRM_TO = 930, 942  # 9:30–9:42 开盘承接确认（9:42 截止，避开 9:44 观察轮）
WEAK_E0 = {"炸板": -2.0, "断板": -3.5, "跌停": -4.0}   # 各弱档的「预期低开」基准 %
WEAK_MIN_EXCESS = 2.5        # 超预期 := g − e0 ≥ 2.5pp（弱票不低开即超预期）
WEAK_MIN_G, WEAK_MAX_G = -1.0, 7.0   # 竞价涨幅允许区间（>7% 一致性太强不追）
WEAK_AUC_AMT = 500.0         # 竞价额门槛（万元）
WEAK_T1_PULLBACK = 1.5       # 开盘后自高点回撤上限 %
WEAK_T1_CHASE = 5.0          # 追高上限：现价 ≤ 竞价价×(1+5%)
WEAK_T1_AMT = 1500.0         # 开盘后累计成交额门槛（万元）
# 注：本线目前只提示不下单（样本 <60 交易日）；开仓接线需回测达标后再加

# ---- 低位补涨龙（同题材成分内版，只提示）----
DIP_THEME_DAYS = 3           # 主线连续 ≥3 日才找补涨
DIP_MIN_CHG = 3.0            # 当日涨幅 ≥3%（非涨停）
DIP_MIN_AMT = 10000.0        # 成交额 ≥1 亿（万元）
DIP_LOW_POS = 0.40           # 60 日价格区间位置 ≤40%
DIP_MIN_DD = 25.0            # 距 60 日高点回撤 ≥25%
DIP_MAX_N = 10               # 只对前 10 只拉 60 日 K

# ---- v11 开仓规则放宽（早盘成交额分段 / 3板半仓不做4板+ / 同主线2只带错位护栏）----
AMT_FLOOR_EARLY, AMT_FLOOR_MID, AMT_FLOOR = 2000.0, 3500.0, 5000.0  # 万元：9:38–9:45 / 9:45–10:00 / 10:00 后
MAX_BOARD = 3                  # 最高做 3 板：4 板+进入加速一致段与监管敏感区，不做
BOARD3_RISK_SCALE = 0.5        # 3 板单笔风险与单票上限减半（炸板回撤 -8%~-15%，用仓位换容错）
BOARD3_MIN_SPACE = 3           # 3 板放行要求所属主线最高板 ≥3（否则 3 板即天花板，只提示）
MAX_SAME_THEME = 2             # 同一主线最多同时持 2 只（前排 + 低位错位，非同买点重复下注）
SAME_THEME_POS_GAP = 0.20      # 第 2 只须 60 日区间位置比同主线持仓低 ≥20pp 或连板数更低
SAME_THEME_MAX_PCT = 0.40      # 同主线合计市值 ≤ 总权益 40%（防题材退潮双杀）
SAME_THEME_HALF_R = 1.0        # 同主线第 2 只（补涨属性）+1R 卖半，余仓按移动止盈跟踪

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


_ALERT_TRADE_DAY = True     # run() 每轮更新；供 push_alert 兜底判断（独立调用/测试默认 True）


def in_trade_window(dt, trade_day=None):
    """模拟交易模块活动窗口：仅交易日（工作日，法定节假日按 trade_day 排除）08:00–16:00（整8小时）。
    窗口外（非交易日、周末、16:01–次日 07:59）整个模块不更新状态、不写文件、不产生提示。"""
    if trade_day is None:
        trade_day = _ALERT_TRADE_DAY
    if not trade_day or dt.weekday() >= 5:
        return False
    hm = dt.hour * 100 + dt.minute
    return ALERT_WIN_START <= hm <= ALERT_WIN_END


def drop_today_alerts(st, dt):
    """非交易日清理当日误留痕的提示（只删 t 为今日 MM-DD 的条目，不动前一交易日记录）。"""
    pre = dt.strftime("%m-%d ") + ""
    al = st.get("alerts") or []
    kept = [a for a in al if not str(a.get("t") or "").startswith(pre)]
    n = len(al) - len(kept)
    if n:
        st["alerts"] = kept
    pb = st.get("prebase")
    if isinstance(pb, dict) and str(pb.get("t") or "").startswith(pre):
        st["prebase"] = None
    return n


def alert_in_window(t, now=None):
    """提示时间是否落在工作日 08:00–16:00 活动窗口（跨年按 MM-DD 相对当前时间回推年份）。"""
    m = re.search(r"(\d\d)-(\d\d) (\d\d):(\d\d)", str(t or ""))
    if not m:
        return False
    mm, dd, hh, mi = (int(x) for x in m.groups())
    if not (ALERT_WIN_START <= hh * 100 + mi <= ALERT_WIN_END):
        return False
    n = now or now_bj()
    y = n.year - 1 if (mm, dd) > (n.month, n.day) else n.year
    try:
        return datetime(y, mm, dd, tzinfo=TZ).weekday() < 5
    except ValueError:
        return False


def drop_out_of_window_alerts(st, dt):
    """所有提示记录统一限制在交易日（工作日）08:00–16:00 窗口内，不限当日：
    超窗（含周末整日、00:00–07:59、16:01–23:59）的历史残留一并移除。
    窗口内已留痕的盘前/主线/候选等热点方向变化提示保留。返回清理条数。"""
    pre = dt.strftime("%m-%d ") + ""
    al = st.get("alerts") or []
    kept = [a for a in al if alert_in_window(a.get("t") or "", dt)]
    n = len(al) - len(kept)
    if n:
        st["alerts"] = kept
    pb = st.get("prebase")
    if dt.weekday() >= 5 and isinstance(pb, dict) and str(pb.get("t") or "").startswith(pre):
        st["prebase"] = None
    return n


def drop_non_trade_state(st, dt, state_path):
    """窗口外：只清理当日 08:00–16:00 之外的残留提示并落盘，其余状态不改。
    工作日（含节假日休市）窗口内的热点方向变化提示保留供回看，16:00 截止。"""
    n = drop_out_of_window_alerts(st, dt)
    if not n:
        return False
    st["alert_cleared_day"] = day_key(dt)       # 合并线上状态时据此丢弃当日超窗提示，避免清理后被 merge 合回来
    save_json(state_path, st)
    return True


def push_alert(st, dt, kind, text, key, gap=0):
    """盘中研判/机会提示留痕：同日同 key 同内容不重复写入；gap 为同 key 最短推送间隔（秒）。
    提示活动窗口外（非交易日或 08:00–16:00 之外）直接丢弃，不写提示也不占去重签名。"""
    if not in_trade_window(dt):
        return
    key = day_key(dt) + ":" + key
    sigs = st.setdefault("alert_sig", {})
    tsv = st.setdefault("alert_ts", {})
    if gap and dt.timestamp() - tsv.get(key, 0) < gap:
        return
    if sigs.get(key) == text:
        return
    # 并发合并可能丢失 alert_sig：同日同 key 同文案已留痕则不再重复写入
    _prefix = dt.strftime("%m-%d ")
    if any(str(a.get("t") or "").startswith(_prefix) and a.get("k") == kind and a.get("s") == text
           for a in reversed((st.get("alerts") or [])[-80:])):
        sigs[key] = text
        return
    sigs[key] = text
    if gap:
        tsv[key] = dt.timestamp()
    al = st.setdefault("alerts", [])
    al.append({"t": dt.strftime("%m-%d %H:%M:%S"), "k": kind, "s": text})
    st["alerts"] = al[-160:]


_REG_RANK = {"弱": 0, "中性": 1, "强": 2}
_TREND_TXT = {"allow": "指数10日线上方", "mixed": "指数多空各半", "below": "指数10日线下方", "unknown": "指数趋势不可用"}


def _cross_level(a, b, levels):
    """a→b 是否跨过给定档位（不含 a、含 b）。"""
    lo, hi = (a, b) if a <= b else (b, a)
    return any(lo < x <= hi for x in levels)


def _theme_line(names, strengths):
    return "、".join("%s%d" % (n, int(sv or 0)) for n, sv in zip(names or [], strengths or []) if n) or "--"


def _chg_push(st, dt, today, cool_key, cool_sec, kind, text):
    """变动提示：同 key 冷却期内不重复；同文本不重复。
    9:20–9:40 竞价/开盘阶段冷却压到 90 秒，保证昨日→竞价→开盘三段变化都能记录；
    并加【竞价】/【开盘】阶段标签，便于回看早盘演变。"""
    cool = st.setdefault("chg_cool", {})
    now = int(dt.timestamp())
    hm = hhmm(dt)
    if 920 <= hm < 950:
        cool_sec = min(cool_sec, 90)
    if 920 <= hm < 930:
        text = "【竞价】" + text
    elif 930 <= hm < 945:
        text = "【开盘】" + text
    ck = today + ":" + cool_key
    if now - int(cool.get(ck) or 0) < cool_sec:
        return False
    if (st.get("alert_sig") or {}).get(today + ":chg:" + cool_key) == text:
        return False
    push_alert(st, dt, kind, text, "chg:" + cool_key)
    cool[ck] = now
    return True


def refresh_status(st, dt, snap, reg, trend, trend_desc, earning, quotes):
    """按最新快照刷新当前研判状态行（每轮覆盖，只更新展示数据，不推送提示）。"""
    ths = (snap.get("th") or [])[:4]
    themes = [str(t[0] or "") for t in ths if t]
    tstr = [int(t[1] or 0) for t in ths if t]
    ctop = [str(x[0]) for x in (snap.get("ctop") or [])[:3] if x]
    pos = st.get("positions") or []
    earn_txt = ("均涨%+.2f%%/晋级%.0f%%" % (earning["avg"], earning["adv_rate"])) if earning else "--"
    _gap = auction_gap(snap, earning)
    if _gap:
        earn_txt += "/竞价高开%.0f%%" % _gap["rate"]
    theme_txt = _theme_line(themes, tstr)
    tend = trend_desc or _TREND_TXT.get(trend, "--")
    st["status"] = {
        "t": dt.strftime("%m-%d %H:%M:%S"),
        "txt": "情绪%s（分%d）· 涨停%d/跌停%d 炸板率%.0f%% · 主线 %s · %s · 赚钱效应 %s · 持仓%d只" % (
            reg["name"], reg["score"], reg["zt"], reg["dt"], reg["zbl"], theme_txt, tend, earn_txt, len(pos)),
        "regime": reg["name"], "score": reg["score"],
        "zt": reg["zt"], "dt": reg["dt"], "zbl": reg["zbl"],
        "trend": trend, "themes": themes, "theme_strength": tstr, "concept": ctop,
    }


def update_watch(st, dt, snap, reg, trend, trend_desc, earning, quotes, today):
    """当前研判状态行（每轮覆盖）+ 多维度变动提示（只在变化时追加，不再每 30 分钟复读）。
    维度：情绪 / 主线 / 指数（含赚钱效应）/ 候选 TOP3 / 持仓 / 板块（领涨概念）。
    9:20 前只建基线不推事件；9:20 起开始推送：9:20 的基线代表昨日/盘前热点方向，
    9:25 前后代表竞价方向，9:32 后代表开盘方向，按真实变化逐条记录昨日→竞价→开盘的演变。
    跨日首轮若落在 9:20 后，则直接用昨日收盘状态作为对比基准。"""
    hm = hhmm(dt)
    refresh_status(st, dt, snap, reg, trend, trend_desc, earning, quotes)
    ths = (snap.get("th") or [])[:4]
    themes = [str(t[0] or "") for t in ths if t]
    tstr = [int(t[1] or 0) for t in ths if t]
    ctop = [str(x[0]) for x in (snap.get("ctop") or [])[:3] if x]
    pos = st.get("positions") or []
    pstate = {}
    for p in pos:
        q = quotes.get(p["code"]) or {}
        cost = float(p.get("open_price") or 0)
        pr = float(q.get("price") or p.get("mark_price") or cost or 0)
        sp_p = float(p.get("stop_pct") or stop_pct_for(p.get("code")))
        high = float(p.get("high") or cost)
        stop, _tag = effective_stop(cost, high, sp_p)
        vwap = float(q.get("vwap") or 0)
        pstate[p["code"]] = {
            "name": p.get("name"), "theme": p.get("theme"), "cost": round(cost, 3),
            "px": round(pr, 3),
            "stop_gap": round((pr / stop - 1) * 100, 2) if stop else None,
            "dd": round((high - pr) / high * 100, 2) if high else 0,
            "peak": round((high / cost - 1) * 100, 2) if cost else 0,
            "half_at": round(profit_params(sp_p, p.get("half_r"))["half_at"] * 100, 2),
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
        th_txt = _theme_line(src.get("themes"), src.get("theme_strength"))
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
        _chg_push(st, dt, today, "emo", 1200, "情绪", "%s：%s" % (head, "、".join(seg)))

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
                    if abs(c_s - o_s) >= 20:
                        seg.append("%s强度%d→%d" % (n, o_s, c_s))
        if seg:
            _chg_push(st, dt, today, "theme", 1200, "主线", "主线变化：" + "；".join(seg))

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
        if seg:
            _chg_push(st, dt, today, "top3", 1200, "候选", "候选TOP5：" + "；".join(seg))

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
        if float(c.get("peak") or 0) >= float(c.get("half_at") or 7.5) \
                and float(o.get("peak") or 0) >= float(o.get("half_at") or 7.5) \
                and float(c.get("dd") or 0) >= 2 and float(o.get("dd") or 0) < 2:
            pe.append("%s 自高点回撤%.1f%%（浮盈%+.1f%%）" % (nm, c["dd"], c["peak"]))
        if c.get("below_vwap") and not o.get("below_vwap"):
            pe.append("%s 跌破分时均价" % nm)
        th = c.get("theme")
        if th and th in h0 and th not in h1:
            pe.append("%s 所属主线「%s」掉出前4" % (nm, th))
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


def _held_themes(positions):
    """持仓涉及的全部主线（含关联主线，旧持仓无 themes 时退回主归属）。"""
    out = set()
    for p in positions:
        out.update(p.get("themes") or [p.get("theme")])
    return out


def amt_floor(hm):
    """成交额底线按开盘分钟分段（万元）：9:38–9:45 用 2000、9:45–10:00 用 3500、其余 5000。
    量比已按 elapsed_min 折算时间，成交额门槛的真实作用是流动性/冲击成本，故分段而非全局放宽。"""
    if 938 <= hm < 945:
        return AMT_FLOOR_EARLY
    if 945 <= hm < 1000:
        return AMT_FLOOR_MID
    return AMT_FLOOR


def _entry_themes(e):
    """持仓/申报/本轮已买记录涉及的主线集合。"""
    ths = set(e.get("themes") or [])
    if e.get("theme"):
        ths.add(e["theme"])
    return ths


def _theme_hold_count(entries, theme):
    """统计已持有（含在途与本轮新开）中覆盖该主线的只数。"""
    return sum(1 for e in entries if theme in _entry_themes(e))


def _pos60(code, px):
    """最近 60 个交易日价格区间位置 [0,1]（日K不足返回 None）。"""
    bars = _fetch_bars(_sym(str(code)))[-60:]
    if not bars or not px or px <= 0:
        return None
    lo = min(b["l"] for b in bars)
    hi = max(b["h"] for b in bars)
    return (px - lo) / (hi - lo) if hi > lo else 1.0


def _theme_offset_ok(c, held_entries):
    """同主线第 2 只错位护栏：连板数更低，或 60 日位置比同主线已持低 ≥20pp。
    同主线同日六式信号天然同买点，错位只能来自板位/位置，不能用买点族区分。"""
    ths = _entry_themes(c)
    peers = [e for e in held_entries if ths & _entry_themes(e)]
    if not peers:
        return True
    cb = int(c.get("boards") or 0)
    if any(cb < int(e.get("boards") or 0) for e in peers):
        return True
    pos = _pos60(c["code"], c["q"]["price"])
    if pos is None:
        return False
    for e in peers:
        ep = _pos60(e.get("code"), e.get("open_price") or e.get("bid_price"))
        if ep is not None and pos <= ep - SAME_THEME_POS_GAP:
            return True
    return False


def _board3_scale(boards):
    """3 板半仓系数；其余板位不缩放。"""
    return BOARD3_RISK_SCALE if int(boards or 0) >= 3 else 1.0


def _theme_gate(c, held_entries):
    """v11 同主线准入护栏：同主线 ≤MAX_SAME_THEME 只；第 2 只须位置/连板错位。
    返回 (是否放行, 卖半 R 倍数)；第 2 只补涨仓 +1R 卖半，首只维持 +1.5R。"""
    ths = _entry_themes(c)
    n = max([_theme_hold_count(held_entries, th) for th in ths] or [0])
    if n >= MAX_SAME_THEME:
        return False, TAKE_HALF_R
    if n >= 1 and not _theme_offset_ok(c, held_entries):
        return False, TAKE_HALF_R
    return True, (SAME_THEME_HALF_R if n >= 1 else TAKE_HALF_R)


def _sym(code):
    return ("sh" if str(code)[0] == "6" else "sz") + str(code)


def migrate_alerts(st, quotes=None):
    """给旧版机会提示补上开仓价（按提示当时涨幅与昨收反推参考开仓价），幂等。"""
    by_name = {q.get("name"): q.get("prev") for q in (quotes or {}).values()
               if q.get("name") and q.get("prev")}
    changed = {}
    for a in st.get("alerts", []):
        if a.get("k") != "机会" or "开仓价" in (a.get("s") or ""):
            continue
        m = re.search(r"(?:仍有好机会|仍有机会)：([^（]+)（[^）]*现价([+-]\d+\.\d+)%", a.get("s") or "")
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
    m = re.search(r"(?:仍有好机会|仍有机会)：([^（]+)（([^）]*)）", text or "")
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


def pick_alert_day(mmdd, now=None):
    """把提示时间里的「MM-DD」换算为 YYYYMMDD：跨年（如 1 月看 12-31 的提示）归到上一年，避免误写成未来年份。"""
    now = now or now_bj()
    try:
        mm, dd = int(mmdd[:2]), int(mmdd[3:5])
    except (ValueError, TypeError):
        return day_key(now)
    y = now.year - 1 if (mm, dd) > (now.month, now.day) else now.year
    return "%04d%02d%02d" % (y, mm, dd)


def prune_alerts(st, archive, now=None):
    """提示记录只保留最近 ALERT_KEEP_DAYS 天（今日在前、昨日紧随），更早的按日期并入
    archive.json 对应交易日快照的 alerts 字段；返回 archive 是否变动。"""
    now = now or now_bj()
    al = [a for a in (st.get("alerts") or []) if isinstance(a, dict)]
    if not al:
        return False

    def _day(a):
        t = a.get("t") or ""
        return pick_alert_day(t, now) if re.match(r"^\d\d-\d\d ", t) else day_key(now)

    groups = {}
    for a in al:
        groups.setdefault(_day(a), []).append(a)
    days = sorted(groups)
    keep = set(days[-ALERT_KEEP_DAYS:])
    st["alerts"] = [a for a in al if _day(a) in keep]
    if not isinstance(archive, dict):
        return False
    changed = False
    for day in days[:-ALERT_KEEP_DAYS]:
        entry = archive.get(day)
        if not isinstance(entry, dict):
            entry = {"date": day}
            archive[day] = entry
        merged, seen = [], set()
        for x in (entry.get("alerts") or []) + groups[day]:
            if not isinstance(x, dict):
                continue
            sig = (x.get("t"), x.get("k"), x.get("s"))
            if sig in seen:
                continue
            seen.add(sig)
            merged.append(x)
        merged.sort(key=lambda x: x.get("t") or "")
        entry["alerts"] = merged[-120:]
        changed = True
    return changed


def migrate_recs(st, snap=None, quotes=None):
    """从历史机会提示/TOP3 回填推荐标的（代码/主题/参考价，供热点方向星标与机会推荐行展示），幂等。"""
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
    # 归一化：历史跨年误写到未来年份的推荐池（如 2027-01-01 写入的 20271231）并回上一年
    for k0 in list(recs.keys()):
        if len(k0) == 8 and k0.isdigit() and int(k0[:4]) == year and int(k0[4:6]) > now_bj().month:
            nk = "%04d%s" % (year - 1, k0[4:])
            base = recs.setdefault(nk, [])
            for it in recs.pop(k0) or []:
                cur = next((x for x in base if (it.get("code") and x.get("code") == it.get("code"))
                            or (it.get("name") and x.get("name") == it.get("name"))), None)
                if cur is None:
                    base.append(it)
                else:
                    cur.update({kk: vv for kk, vv in it.items() if vv not in (None, "")})
    for a in st.get("alerts", []):
        if a.get("k") != "机会":
            continue
        info = parse_pick_alert(a.get("s"))
        if not info:
            continue
        nm = info["name"]
        tm = re.match(r"(\d\d)-(\d\d) ", a.get("t") or "")
        day = pick_alert_day(a.get("t") or "", now_bj()) if tm else day_key(now_bj())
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
        if info["theme"]:
            rec["theme"] = info["theme"]
        elif not rec.get("theme"):
            rec["theme"] = code_theme.get(code, "")
        for kf in ("price", "chg", "main", "score"):
            if info[kf] is not None:
                rec[kf] = info[kf]
        if not rec.get("theme"):
            rec["theme"] = code_theme.get(code, "")
        if rec.get("price") is None and code in qmap:
            rec["price"] = round(qmap[code].get("price") or 0, 2) or None
    # TOP3 为当轮最新机会候选，同步进推荐池（避免提示被后续研判挤出后丢失）
    t3 = st.get("top3") or {}
    if t3.get("items"):
        tm3 = re.match(r"(\d\d)-(\d\d) (\d\d):(\d\d)", t3.get("t") or "")
        day3 = pick_alert_day(t3.get("t") or "", now_bj()) if tm3 else day_key(now_bj())
        arr3 = recs.setdefault(day3, [])
        for it in t3["items"]:
            code, nm = str(it.get("code") or ""), str(it.get("name") or "")
            if not code or not nm:
                continue
            book.setdefault(nm, code)
            rec = next((x for x in arr3 if x.get("code") == code or x.get("name") == nm), None)
            if rec is None:
                rec = {"code": code, "name": nm, "t": ""}
                if tm3:
                    rec["t"] = "%s-%s %s:%s" % (tm3.group(1), tm3.group(2), tm3.group(3), tm3.group(4))
                arr3.append(rec)
            rec["code"], rec["name"] = code, nm
            for kf in ("theme", "price", "chg", "main", "score"):
                if it.get(kf) is not None:
                    rec[kf] = it[kf]
    return st


def fresh_state():
    return {
        "init": INIT_CAPITAL, "cash": INIT_CAPITAL, "positions": [], "closed": [],
        "marks": {}, "daily": [], "news_brief": [], "global_brief": [],
        "alerts": [], "alert_sig": {}, "alert_ts": {}, "rec_picks": {}, "rec_codebook": {},
        "cool": {}, "peak": INIT_CAPITAL,
        "auction": [], "close_orders": [],
        "top3": {"t": "", "items": []}, "theme_top3": {"t": "", "items": []},
        "op_prompt": {},
        "intraday": {}, "hot_scan": {},
        "review_stats": {}, "dragon": {},
        "status": {}, "chg_state": {}, "chg_cool": {}, "anom_day": {},
        "zb_watch": {}, "zb_emo_warn": {},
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
    """开仓窗口：09:38–11:30、13:00–15:00（含 14:57–15:00 收盘集合竞价，只申报、15:00 按收盘价结算）。"""
    return (ENTRY_START <= hm <= 1130) or (1300 <= hm <= ENTRY_END)


def is_after_hours(hm=None):
    """盘后固定价格交易时段：15:05–15:30，全部 A 股（2026-07-06 起由科创板扩至全市场），按当日收盘价成交。"""
    hm = hm if hm is not None else hhmm()
    return AFTER_START <= hm <= AFTER_END


def profit_params(stop_pct, half_r=TAKE_HALF_R):
    """以初始止损距离 R 为基准的止盈/移动止损参数（不再固定 +4% 减半）：
    +1R 保本、+1.5R 卖一半并启动移动止盈（自最高价回吐 ≤0.75R）；
    同主线第 2 只补涨仓 half_r=1.0，+1R 提前卖半（补涨段持续性弱于前排）。"""
    sp = float(stop_pct or 0.05)
    return {"breakeven_at": BREAKEVEN_R * sp, "half_at": float(half_r or TAKE_HALF_R) * sp,
            "trail_on": BREAKEVEN_R * sp}


def effective_stop(cost, high, stop_pct=None):
    """当前有效止损价（只上移不下移），返回 (止损价, 标签)：
      · 初始：成本 × (1-R)
      · 浮盈 ≥1R：上移到成本 +0.3%（保本，覆盖费用与滑点，避免盈利单变亏损单）
      · 浮盈 ≥1.5R：按「最高价 - 0.75R」棘轮上移（让利润奔跑，同时锁定大部分浮盈）"""
    sp = float(stop_pct or 0.05)
    hard = cost * (1 - sp)
    peak = (high / cost - 1) if (cost and high) else 0.0
    stop, tag = hard, "初始止损"
    if peak >= BREAKEVEN_R * sp:
        stop, tag = max(stop, cost * (1 + BE_COST)), "保本止损"
    if peak >= RATCHET_R * sp:
        stop, tag = max(stop, high - RATCHET_GIVEBACK_R * sp * cost), "移动止盈"
    return stop, tag


def is_trading_session(hm=None):
    hm = hm if hm is not None else hhmm()
    return (930 <= hm <= 1130) or (1300 <= hm <= 1500)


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
    if is_after_hours(cur) or (POST_CLOSE_START <= cur <= ALERT_WIN_END):
        # 盘后固定价格交易及 15:30–16:00 展示窗口：新浪 15:30 后会把收盘行情时间戳刷成 16:15，
        # 只认当日 15:00 之后刷新的收盘价（run() 内已禁止此时段开仓/推提示，仅重算 TOP 展示）
        return 1500 <= qhm <= ALERT_WIN_END + 30
    if AUCTION_OPEN <= cur <= 930:
        # 集合竞价 / 撮合等待：接受当日 9:15 之后、不晚于当前（+1 分钟容差）的竞价虚拟撮合行情
        return AUCTION_OPEN <= qhm <= cur + 1
    if not is_trading_session(qhm):
        return False
    gap = _hm_min(cur) - _hm_min(qhm)
    return -1 <= gap <= 5


def last_trading_day(dt=None):
    dt = dt or now_bj()
    while dt.weekday() >= 5:
        dt -= timedelta(days=1)
    return dt.strftime("%Y%m%d")


def is_trade_day(snap, archive, dt, hm):
    """是否交易日：周末直接否；快照/归档有今日记录即交易日；
    9:45 后快照仍非今日且归档无今日 → 法定节假日（快照源未更新），只做维护不提示不竞价。"""
    if dt.weekday() >= 5:
        return False
    today = day_key(dt)
    if snap.get("td") == dt.strftime("%m-%d"):
        return True
    if today in archive:
        return True
    if hm >= ENTRY_START:
        return False
    return True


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
    if age < -60:                              # 跨年首日：MM-DD 属于上一年
        try:
            age = (dt - t.replace(year=dt.year - 1)).total_seconds() / 60
        except ValueError:
            return True
    return 0 <= age <= SNAP_MAX_AGE + 5


def parse_boards(txt):
    """解析「3连板」「3天2板」「12天7板」等，返回板数（未知 0）。"""
    if not txt:
        return 0
    m = re.search(r"天(\d+)板|(\d+)连?板", txt)
    return int(m.group(1) or m.group(2)) if m else 0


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


def _ths_list(url, timeout=6):
    try:
        j = requests.get(url, headers=fm.THS_HEAD, timeout=timeout).json()
        return (j.get("data") or {})
    except Exception:
        return None


def fetch_ths_plates(timeout=6):
    """同花顺概念/行业板块榜（各前 20：涨幅、涨停家数）：9:25 后按开盘价重算，用于判断开盘领涨方向。
    只发 concept/industry 两个请求（不走 fetch_ths 的 6 个），失败返回 None。"""
    base = "https://dq.10jqka.com.cn/fuyao/hot_list_data/out/hot_list/v1/plate?type="
    out = {}
    for key in ("concept", "industry"):
        d = _ths_list(base + key, timeout)
        if d is None:
            return None
        rows = d.get("plate_list") or []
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


def fetch_ths_hot(timeout=6, top=10):
    """同花顺人气热榜（1h 榜 / 日榜，各前 100）：排名按用户行为实时计算，盘前/隔夜也会变（不是昨日收盘排名）；
    个股涨跌幅为行情派生字段（9:25 前=昨收）。返回压缩结构：h1/d1 各前 top 条（名次/代码/名称/涨幅/概念前3，
    默认 top=10 供面板展示；热榜票买点扫描传 top=HOT_SCAN_N 取更多代码）、
    1h 榜 100 只的概念标签计数前 6（cx）。两个请求，失败返回 None。"""
    base = "https://dq.10jqka.com.cn/fuyao/hot_list_data/out/hot_list/v1/stock?stock_type=a&list_type=normal&type="
    out = {}
    for key, typ in (("h1", "hour"), ("d1", "day")):
        d = _ths_list(base + typ, timeout)
        if d is None:
            return None
        rows = d.get("stock_list") or []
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
    out["h1"] = out["h1"][:top]
    out["d1"] = out["d1"][:top]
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


# ---------------- 日K：10 日线 + ATR(14) 动态止损 ----------------

_BARS_CACHE = {}   # {(sym, day): [{"d","o","c","h","l"}]}，当日缓存；失败缓存空列表避免重复请求


def _fetch_bars(sym, need=20):
    """腾讯前复权日K（不含当日），返回 [{d,o,c,h,l}]；失败返回 []。"""
    key = (sym, day_key())
    if key in _BARS_CACHE:
        return _BARS_CACHE[key]
    url = ("https://proxy.finance.qq.com/ifzqgtimg/appstock/app/newfqkline/get"
           "?param=%s,day,,,%d,qfq" % (sym, need))
    bars = []
    try:
        r = requests.get(url, headers={"User-Agent": fm.UA}, timeout=8)
        j = r.json()
        node = j["data"][sym]
        rows = node.get("qfqday") or node.get("day") or []
        today = now_bj().strftime("%Y-%m-%d")
        for x in rows:
            if x[0] == today or len(x) < 5:
                continue
            try:
                bars.append({"d": x[0], "o": float(x[1]), "c": float(x[2]),
                             "h": float(x[3]), "l": float(x[4])})
            except (TypeError, ValueError):
                continue
    except Exception:
        bars = []
    _BARS_CACHE[key] = bars
    return bars


def _kline_closes(sym, need=15):
    return [b["c"] for b in _fetch_bars(sym, max(need, 20))]


def prefetch_klines(codes, max_n=8):
    """开仓前并发预取候选日K（MA10 与 ATR 共用缓存）：只取排序靠前的 max_n 只，避免逐票串行 HTTP 拖慢轮询。"""
    todo = []
    for code in list(dict.fromkeys(str(c) for c in codes if c))[:max_n]:
        sym = _sym(code)
        if (sym, day_key()) not in _BARS_CACHE:
            todo.append(sym)
    if not todo:
        return
    if len(todo) == 1:
        _fetch_bars(todo[0])
        return
    try:
        with ThreadPoolExecutor(max_workers=min(4, len(todo))) as ex:
            list(ex.map(_fetch_bars, todo))
    except Exception:
        for s in todo:
            _fetch_bars(s)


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
    ma = ma10(_sym(code), price)
    return None if ma is None else price > ma


def atr_stop_pct(code, price):
    """ATR(14) 动态止损距离 R = 1.2×ATR/价格，主板限制 4%–9%、20cm 5%–12%；日K不足返回 None（回退固定值）。"""
    if not price or price <= 0:
        return None
    bars = _fetch_bars(_sym(str(code)))
    if len(bars) < ATR_N + 1:
        return None
    trs = []
    for i in range(1, len(bars)):
        h, l, pc = bars[i]["h"], bars[i]["l"], bars[i - 1]["c"]
        trs.append(max(h - l, abs(h - pc), abs(l - pc)))
    atr = sum(trs[-ATR_N:]) / ATR_N
    r = ATR_MULT * atr / price
    if str(code).startswith("30"):
        lo, hi = ATR_STOP_MIN_20CM, ATR_STOP_MAX_20CM
    else:
        lo, hi = ATR_STOP_MIN, ATR_STOP_MAX
    return round(min(max(r, lo), hi), 4)


# ---------- 分钟级真分时六式判定（与回测 backtest_setups 同源同精度） ----------
# 背景：原六式判定用每轮实时快照跨轮差分近似分时形态（30秒–3分钟一帧），存在采样混叠，
# 而命中式数直接决定仓位。这里改为取当日真实分钟线逐分钟回放，判定精度与回测一致；
# 分时接口失败时自动降级回原快照近似，保证引擎不中断。可用环境变量 MINUTE_SETUP=0 关闭。
# 游资卖点（持仓离场/观察票卖点提示）同样走分钟回放（MINUTE_SELL=0 可只关卖点；MINUTE_SETUP=0 全关）。
# 分钟异动提示（持仓/观察票：急跌、破前低、放量滞涨）与分钟级最高点时点：MINUTE_ALERT=0 可关提示。
USE_MINUTE_SETUP = os.environ.get("MINUTE_SETUP", "1") != "0"
USE_MINUTE_SELL = USE_MINUTE_SETUP and os.environ.get("MINUTE_SELL", "1") != "0"
USE_MINUTE_ALERT = USE_MINUTE_SETUP and os.environ.get("MINUTE_ALERT", "1") != "0"
USE_MINUTE_POS = USE_MINUTE_SELL or USE_MINUTE_ALERT   # 持仓是否需要预取当日分时（卖点回放/异动/高点同步）
MIN_ANOMALY_DIVE = 1.0        # 1 分钟急跌提示阈值（主板；20cm 按 1.5 倍）
MIN_ANOMALY_LOW_BUF = 0.998   # 跌破日内前低：较前低再跌 0.2% 确认
MIN_ANOMALY_STALL_VOL = 2.5   # 放量滞涨：近 3 分钟均量 / 此前 10 分钟均量
MIN_ANOMALY_STALL_R3 = 0.3    # 放量滞涨：近 3 分钟涨幅上限（%，下限 -0.5%）
MIN_ANOMALY_GAP = {"dive": 1200, "low": 1800, "stall": 1800}   # 同票同类型最短提示间隔（秒）
WATCH_ANOMALY_DAILY_MAX = 15  # 观察票异动提示每日上限（持仓不限量，仅按类型冷却）
USE_ZB_ALERT = os.environ.get("ZB_ALERT", "1") != "0"   # 炸板/回封/炸板率风险提示开关（ZB_ALERT=0 关闭）
ZB_POS_SCALE = 0.5            # 当日曾炸板票自动开仓的仓位系数（其他买点也减半；尾盘突袭/收盘竞价仍只提示不买）
ZB_EMO_MIN_N = 20             # 炸板率降仓提示的最小样本（涨停+炸板家数，避免开盘样本太少误报）
_MIN_CACHE = {}      # {code: {"date": YYYYMMDD, "mins": [[hm,px,cumvol手,cumamt元],...]}}（每轮进程内缓存）
_KVOL_CACHE = {}     # {code: 近5日平均每分钟成交量(手)}


def _elapsed_min(hm):
    h, m = hm // 100, hm % 100
    if hm <= 1130:
        return max(1, (h - 9) * 60 + m - 30)
    return 120 + max(0, (h - 13) * 60 + m)


def fetch_today_minutes(code, today):
    """当日实时分钟分时（腾讯 minute/query，交易时段含当日实时分钟）。
    返回 [[hm,px,cumvol手,cumamt元],...]（9:30–15:00）；非当日/失败返回 None。每轮独立进程，缓存仅本轮复用。"""
    c = _MIN_CACHE.get(code)
    if c is not None:
        return c["mins"] if c["date"] == today else None
    mins = None
    try:
        sym = _sym(code)
        r = requests.get("https://web.ifzq.gtimg.cn/appstock/app/minute/query?code=" + sym,
                         headers={"User-Agent": fm.UA}, timeout=8)
        node = r.json()["data"][sym]["data"]
        if str(node.get("date") or "") == today:
            mins = []
            for s in (node.get("data") or []):
                p = s.split()
                if len(p) >= 4:
                    try:
                        hm = int(p[0])
                        if 930 <= hm <= 1500:
                            mins.append([hm, float(p[1]), float(p[2]), float(p[3])])
                    except ValueError:
                        continue
            if not mins:
                mins = None
    except Exception:
        mins = None
    _MIN_CACHE[code] = {"date": today, "mins": mins}
    return mins


def _vpm_store(st, today):
    """近5日均量按天持久缓存（trade_state.json → st['vpm']）：{d: YYYYMMDD, v: {code: 手/分钟}}，换日清空。"""
    box = st.get("vpm")
    if not isinstance(box, dict) or box.get("d") != today or not isinstance(box.get("v"), dict):
        box = {"d": today, "v": {}}
        st["vpm"] = box
    return box["v"]


def _avg_vol_per_min(code, today, st=None):
    """近5个已收盘交易日平均每分钟成交量(手)，用于回放重建量比（与回测同口径）。失败返回 None。
    传入 st 时按天持久化（换日失效），同一交易日后续轮次不再重复请求日K。"""
    if st is not None:
        store = _vpm_store(st, today)
        if code in store:
            _KVOL_CACHE[code] = store[code]
            return store[code]
    if code in _KVOL_CACHE:
        return _KVOL_CACHE[code]
    v = None
    try:
        sym = _sym(code)
        r = requests.get("https://proxy.finance.qq.com/ifzqgtimg/appstock/app/newfqkline/get"
                         "?param=%s,day,,,12,qfq" % sym, headers={"User-Agent": fm.UA}, timeout=8)
        node = r.json()["data"][sym]
        vols = []
        for x in (node.get("qfqday") or node.get("day") or []):
            d = str(x[0]).replace("-", "")
            if d < today and len(x) >= 6:
                try:
                    vols.append(float(x[5]))
                except (TypeError, ValueError):
                    pass
        vols = vols[-5:]
        if vols:
            v = sum(vols) / len(vols) / 240.0
    except Exception:
        v = None
    _KVOL_CACHE[code] = v
    if st is not None and v is not None:
        _vpm_store(st, today)[code] = round(v, 4)
    return v


def prefetch_minutes(codes, today, st=None, max_workers=8, need_vol=True):
    """并发预取候选的当日分钟线 + 近5日均量（均量按天持久化到 st['vpm']，当日只抓一次）。
    need_vol=False 只预取分时（卖点回放只需分时，不请求日K）。
    只抓本轮缓存里没有的 code；任何单只失败静默忽略，留给回放判定自行降级。"""
    todo = []
    store = _vpm_store(st, today) if (st is not None and need_vol) else {}
    for code in dict.fromkeys(str(c) for c in codes if c):
        mc = _MIN_CACHE.get(code)
        has_min = mc is not None and mc.get("date") == today
        has_vpm = (not need_vol) or code in _KVOL_CACHE or code in store
        if has_min and has_vpm:
            continue
        todo.append(code)
    if not todo:
        return

    def _one(code):
        if fetch_today_minutes(code, today) and need_vol:
            _avg_vol_per_min(code, today, st)      # 分时拿不到会走降级，不需要均量

    if len(todo) == 1:
        _one(todo[0])
        return
    try:
        with ThreadPoolExecutor(max_workers=min(max_workers, len(todo))) as ex:
            list(ex.map(_one, todo))
    except Exception:
        pass


def _minute_replay_quote(q, mins, hm):
    """用当日分钟线重建截至 hm 的“当前快照” qq（现价/开/高/低/均价/涨幅/成交额/量），
    返回 (qq, 上一分钟价)；分钟数据无效返回 None。卖点判定用（不判断历史信号，只看当前状态）。"""
    prev = q.get("prev") or 0
    if prev <= 0 or not mins:
        return None
    hi = lo = None
    last = prev_last = cur = None
    for (mhm, px, cv, ca) in mins:
        if mhm > hm:
            break
        if px <= 0:
            continue
        if hi is None:
            hi = lo = px
        else:
            if px > hi:
                hi = px
            if px < lo:
                lo = px
        prev_last = last
        last = px
        cur = (mhm, px, cv, ca)
    if cur is None:
        return None
    _, _, cv, ca = cur
    vwap = (ca / (cv * 100)) if cv > 0 else (q.get("vwap") or 0)
    qq = dict(q)
    qq.update({
        "price": last,
        "open": q.get("open") or (mins[0][1] if mins else last),
        "high": max(hi, q.get("high") or 0),
        "low": min(lo, q.get("low") or lo),
        "vwap": vwap,
        "chg": round((last / prev - 1) * 100, 2),
        "amount": round(ca / 1e4, 1),
        "volume": cv,
    })
    return qq, prev_last


def _sell_track_step(book, px):
    """卖点分时跟踪簿逐分钟推进（与 manage_position 跨轮跟踪同规则，分钟级精度）：
    d_high 日内高点 / d_low 日内低点 / reb_high 自高点回落后的反抽高点 / rebounded 低点后是否反抽过。"""
    if "d_low" not in book:
        book["d_high"] = book["d_low"] = px
        return
    if px > (book.get("d_high") or 0):
        book["d_high"], book["reb_high"] = px, None
    if px < (book.get("d_low") or px):
        book["d_low"] = px
    if book.get("d_high") and px < book["d_high"] * 0.998:
        if not book.get("reb_high") or px > book["reb_high"]:
            book["reb_high"] = px
    if book.get("d_low") and px > book["d_low"] * 1.01:
        book["rebounded"] = 1


def minute_day_high(code, today, hm, start_hm=930):
    """当日分钟线 [start_hm, hm] 区间的最高价及其分钟（精确到分钟）；分时不可用返回 None。
    用于持仓 high/high_hm 精确化：原快照每轮取样会漏掉帧间极值、把最高时点记偏；
    当日新开仓从开仓分钟起算（与回测“买入分钟之后”口径一致），不把买入前的日内高点算进持仓。"""
    mins = fetch_today_minutes(code, today)
    if not mins:
        return None
    hi_px = hi_hm = None
    for m, px, cv, ca in mins:
        if m > hm:
            break
        if m < start_hm or px <= 0:
            continue
        if hi_px is None or px > hi_px:
            hi_px, hi_hm = px, m
    return (hi_px, hi_hm) if hi_px is not None else None


def minute_anomaly_hits(mins, q, hm, code=""):
    """当日分钟线异动识别（只提示，不参与买卖）：返回 [(类型, ...)]：
    dive 1 分钟急跌 / low 跌破日内前低 / stall 放量滞涨。分钟不新鲜或不足 8 根返回空。"""
    out = []
    if not mins or not is_trading_session(hm) or hm >= 1457 or len(mins) < 8:
        return out
    rows = [r for r in mins if r[0] <= hm and r[1] > 0]
    if len(rows) < 8:
        return out
    if _hm_min(hm) - _hm_min(rows[-1][0]) > 2:
        return out                              # 分钟线滞后（停牌/接口慢）不提示
    px = rows[-1][1]
    prev_close = float((q or {}).get("prev") or 0)
    chg = (px / prev_close - 1) * 100 if prev_close > 0 else 0.0
    lim_up = round(prev_close * (1.2 if str(code).startswith("30") else 1.1), 2) \
        if prev_close > 0 else 0.0
    at_limit_up = bool(lim_up and px >= lim_up * 0.999)   # 封涨停时放量不算“滞涨”

    # 1) 1 分钟急跌（主板 -1.0%，20cm -1.5%）
    p1 = rows[-2][1]
    d1 = (px / p1 - 1) * 100 if p1 > 0 else 0.0
    thr = MIN_ANOMALY_DIVE * (1.5 if str(code).startswith("30") else 1.0)
    if d1 <= -thr:
        out.append(("dive", d1, p1, px, chg))

    # 2) 跌破日内前低（前低须形成于至少 2 分钟前，较前低再破 0.2% 确认）
    prior = rows[:-1]
    low_i = min(range(len(prior)), key=lambda i: prior[i][1])
    prior_low = prior[low_i][1]
    if len(prior) >= 8 and low_i <= len(prior) - 3 and px < prior_low * MIN_ANOMALY_LOW_BUF:
        out.append(("low", prior_low, px, chg))

    # 3) 放量滞涨：只用已完成分钟；近 3 分钟均量 ≥ 之前 10 分钟均量 2.5 倍、但价格几乎没动，
    #    且涨幅 ≥2%、贴近日内高点（尾部出货/滞涨特征）
    end = len(rows) - 1 if rows[-1][0] >= hm else len(rows)
    if end >= 12 and hm >= 1000:
        vols = []
        for i in range(end):
            dv = rows[i][2] - (rows[i - 1][2] if i else 0)
            vols.append(max(0.0, dv))
        recent, base = vols[end - 3:end], vols[max(0, end - 13):end - 3]
        bmean = sum(base) / len(base) if base else 0.0
        if bmean > 0:
            vr = (sum(recent) / 3.0) / bmean
            r3 = (rows[end - 1][1] / rows[end - 4][1] - 1) * 100
            day_hi = max(r[1] for r in rows)
            if (vr >= MIN_ANOMALY_STALL_VOL and -0.5 <= r3 <= MIN_ANOMALY_STALL_R3
                    and chg >= 2.0 and px >= day_hi * 0.985 and not at_limit_up):
                out.append(("stall", vr, r3, px, day_hi))
    return out


def _anomaly_day_box(st, today):
    box = st.get("anom_day")
    if not isinstance(box, dict) or box.get("d") != today:
        box = {"d": today, "watch": 0}
        st["anom_day"] = box
    return box


def minute_anomaly_notify(st, dt, code, name, q, hm, today, kind="持仓", prefix="持仓异动",
                          watch_cap=False):
    """把分钟异动写入提示记录（同票同类型按 MIN_ANOMALY_GAP 冷却；观察票每日限量）。返回新增条数。"""
    if not USE_MINUTE_ALERT:
        return 0
    if watch_cap and _anomaly_day_box(st, today).get("watch", 0) >= WATCH_ANOMALY_DAILY_MAX:
        return 0
    mins = fetch_today_minutes(code, today)
    hits = minute_anomaly_hits(mins, q, hm, code)
    if not hits:
        return 0
    nm = "%s(%s)" % (name or code, code)
    n = 0
    for h in hits:
        typ = h[0]
        if typ == "dive":
            _, d1, p1, px, chg = h
            text = "%s %s：1分钟急跌 %.2f%%（%.2f→%.2f，日内%+.2f%%），留意承接" % (
                prefix, nm, d1, p1, px, chg)
        elif typ == "low":
            _, pl, px, chg = h
            text = "%s %s：跌破日内前低 %.2f（现价%.2f，日内%+.2f%%），注意走弱" % (
                prefix, nm, pl, px, chg)
        else:
            _, vr, r3, px, dhi = h
            text = "%s %s：近3分钟放量%.1f倍但仅涨%+.2f%%（现价%.2f，距日高%.1f%%），放量滞涨留意" % (
                prefix, nm, vr, r3, px, (dhi - px) / dhi * 100 if dhi else 0.0)
        al = st.setdefault("alerts", [])
        prev_last = al[-1] if al else None
        push_alert(st, dt, kind, text, "anom:%s:%s" % (code, typ), gap=MIN_ANOMALY_GAP[typ])
        if al and al[-1] is not prev_last:
            n += 1
            break                      # 同票同轮最多 1 条异动，避免急跌+破前低重复刷屏
    if n and watch_cap:
        _anomaly_day_box(st, today)["watch"] += n
    return n


def minute_sell_quote(code, q, hm, today):
    """观察票游资卖点（盘中提示用）：当日分钟线回放重建的当前快照 qq；不可用/关闭返回 None（调用方用原快照）。"""
    if not USE_MINUTE_SELL or not q:
        return None
    mins = fetch_today_minutes(code, today)
    if not mins or len(mins) < 5:
        return None
    r = _minute_replay_quote(q, mins, hm)
    return r[0] if r else None


def minute_sell_state(p, q, hm, today):
    """持仓游资卖点分钟回放：用当日分钟线逐分钟重建截至 hm 的跟踪簿（d_high/d_low/reb_high/rebounded）
    与当前快照 qq，写回 p 供降级轮复用；返回 (qq, 上一分钟价)；分时不可用/关闭返回 None（调用方走跨轮近似）。"""
    if not USE_MINUTE_SELL:
        return None
    mins = fetch_today_minutes(p.get("code"), today)
    if not mins or len(mins) < 5:
        return None
    r = _minute_replay_quote(q, mins, hm)
    if not r:
        return None
    qq, prev_last = r
    book = {}
    for (mhm, px, cv, ca) in mins:
        if mhm > hm:
            break
        if px > 0:
            _sell_track_step(book, px)
    if not book:
        return None
    p["d_high"], p["d_low"] = book.get("d_high"), book.get("d_low")
    p["reb_high"] = book.get("reb_high")
    p["rebounded"] = book.get("rebounded") or 0
    p["d_day"] = today
    return qq, prev_last


def _pre_minute_ok(c, q, main, hint_mode, post_close, max_board, today, hm):
    """分钟级买点判定前的纯读前置过滤（与主线候选循环同口径）：返回 True 才值得抓分时预取。"""
    code = c["code"]
    if (q.get("volume") or 0) <= 0 or not quote_time_ok(q.get("time"), today, hm):
        return False
    prev = q.get("prev") or 0
    px = q.get("price") or 0
    if prev <= 0 or px <= 0:
        return False
    lim_up = q.get("limit_up") or prev * (1.2 if code.startswith("30") else 1.1)
    cap_bk = chg_cap(code, q, True)                # 突破型买点放宽额度（主板7%、20cm12%）
    chg = q.get("chg") or 0
    if chg >= (lim_up / prev - 1) * 100 - 0.4:
        return False                                   # 已涨停/接近涨停
    if post_close and px >= lim_up * 0.999:
        return False                                   # 涨停封板：收盘后/盘后提示不纳入追板候选
    if chg < 0.8 or chg > cap_bk + 0.05:
        return False                                   # 超过突破型放宽额度（7%/12%）不追
    if px < (q.get("vwap") or 0) * 0.995:
        return False                                   # 跌破均价不接
    if hm <= 1000 and (q.get("open") or 0) > 0 and px < q["open"]:
        return False                                   # 9:38–10:00 开仓仍要求不破 9:25 竞价开盘价，避免高开低走
    if USE_HOT_GATE and c.get("layer_order", 1) > 1:
        return False                                   # 可选旧热度硬门槛（默认关：四层全天同权，仅弱加分）
    if (q.get("amount") or 0) < amt_floor(hm) or (not hint_mode and (main or 0) < 5e6):
        return False                                   # 分段流动性+主力净入门槛（观察期不校验主力净入）
    hi = q.get("high") or px
    if (hi - px) / hi * 100 > 3.0:
        return False                                   # 日内回撤 >3% 不追
    if c.get("boards", 0) > MAX_BOARD:
        return False                                   # 不做 4 板及以上（加速一致段+监管敏感区）
    if c.get("boards", 0) == 2 and max_board <= 2:
        return False                                   # 主线最高板 ≤2 时不做 2 板（无梯队空间）
    if c.get("boards", 0) == 3 and max_board < BOARD3_MIN_SPACE:
        return False                                   # 3 板须主线最高板 ≥3，否则天花板只提示
    return True


def minute_tail_stats(code, today, hm):
    """尾盘量能/拉速（写入 tail 证据，参与尾盘突袭/尾盘异动分档与综合评分）：
    share30=最后 30 分钟成交额占当日累计成交额%；chg15/chg30=最后 15/30 分钟涨跌幅%。
    基于当日分钟线；数据不足返回 None。"""
    mins = fetch_today_minutes(code, today)
    if not mins:
        return None
    rows = [r for r in mins if r[0] <= hm and r[1] > 0]
    if len(rows) < 10:
        return None
    end_min = _hm_min(rows[-1][0])
    total = rows[-1][3]
    if total <= 0:
        return None
    amt30 = 0.0
    for i in range(1, len(rows)):
        if end_min - _hm_min(rows[i][0]) < 30:      # 量为累计到最后该分钟：增量 (m-1,m] 恰好覆盖最后 30 分钟
            amt30 += max(0.0, rows[i][3] - rows[i - 1][3])
    px = rows[-1][1]

    def _then(delta):
        tgt, p0 = end_min - delta, None
        for r in rows:
            if _hm_min(r[0]) <= tgt:
                p0 = r[1]
            else:
                break
        return p0

    p15, p30 = _then(15), _then(30)
    return {"share30": round(amt30 / total * 100, 1),
            "chg15": round((px / p15 - 1) * 100, 2) if p15 else None,
            "chg30": round((px / p30 - 1) * 100, 2) if p30 else None}


def tail_note(ts):
    """尾盘指标一句话（写入买入理由/提示文案，便于事后复盘再定阈值）。"""
    if not ts:
        return ""
    s = "尾盘30分钟额占%.0f%%" % (ts.get("share30") or 0)
    if ts.get("chg15") is not None:
        s += "、末15分%+.1f%%" % ts["chg15"]
    if ts.get("chg30") is not None:
        s += "、末30分%+.1f%%" % ts["chg30"]
    return s


def zb_break_set(snap, today):
    """当日曾炸板（涨停开板）代码集合：快照 zbp（开盘啦+东财炸板池）+ 涨停池炸板次数≥1（fb/hn）。
    快照交易日与当日不一致返回空集（防用旧日炸板池误伤）。"""
    td = str((snap or {}).get("td") or "").replace("-", "")
    if not td or not str(today).endswith(td):
        return set()
    out = {str(c) for c in (snap.get("zbp") or []) if c}
    for c in (snap.get("zbt") or {}):
        if c:
            out.add(str(c))
    for r in (snap.get("fb") or []):
        try:
            if len(r) > 3 and r[1] and int(r[3] or 0) >= 1:
                out.add(str(r[1]))
        except (TypeError, ValueError):
            pass
    for r in (snap.get("hn") or []):
        try:
            if len(r) > 4 and r[1] and int(r[4] or 0) >= 1:
                out.add(str(r[1]))
        except (TypeError, ValueError):
            pass
    return out


def zb_time_map(snap, today):
    """当日曾炸板代码→炸板时间(HHMMSS int)；快照非当日或无 zbt 时返回空 dict。"""
    td = str((snap or {}).get("td") or "").replace("-", "")
    if not td or not str(today).endswith(td):
        return {}
    out = {}
    for c, t in ((snap or {}).get("zbt") or {}).items():
        try:
            out[str(c)] = int(t)
        except (TypeError, ValueError):
            pass
    return out


def zb_time_txt(t):
    """HHMMSS int → 'HH:MM'；无效返回空串。"""
    try:
        s = str(int(t)).zfill(6)
        return "%s:%s" % (s[:2], s[2:4])
    except (TypeError, ValueError):
        return ""


def at_limit_up(code, q):
    """实时行情是否封在涨停价（容差 0.1%）。"""
    px = float((q or {}).get("price") or 0)
    prev = float((q or {}).get("prev") or 0)
    lu = float((q or {}).get("limit_up") or 0)
    if lu <= 0 and prev > 0:
        lu = round(prev * (1.2 if str(code).startswith("30") else 1.1), 2)
    return lu > 0 and px >= lu * 0.999


def zb_pos_scale(scale, zb):
    """当日曾炸板票仓位系数：其他买点统一减半（尾盘突袭/收盘竞价在更早处已只提示不买）。"""
    return scale * ZB_POS_SCALE if zb else scale


def zb_watch_notify(st, dt, today, hm, snap, quotes, extra=()):
    """盘中炸板/回封提示（只提示不改交易）：跟踪持仓、观察票与当前候选/热榜票，
    当其在当日炸板池新出现（或回封、再炸板）时写入「风险」提示。同一状态变化只提示一次。"""
    if not USE_ZB_ALERT or not (930 <= hm <= 1500):
        return 0
    zb_set = zb_break_set(snap, today)
    tmap = zb_time_map(snap, today)
    names = {}
    for p in (st.get("positions") or []):
        c = str(p.get("code") or "")
        if c:
            names[c] = p.get("name") or c
    for c, pv in (st.get("op_prompt") or {}).items():
        if c.startswith("_"):
            continue
        names.setdefault(c, pv.get("name") or c)
    for item in (extra or ()):
        try:
            c, nm = str(item[0]), item[1]
        except (TypeError, IndexError):
            continue
        if c and c not in names:
            names[c] = nm or c
    if not names:
        return 0
    box = st.get("zb_watch")
    if not isinstance(box, dict) or box.get("d") != today:
        box = {"d": today, "codes": {}}
        st["zb_watch"] = box
    prev_codes = box.get("codes") if isinstance(box.get("codes"), dict) else {}
    new_codes, n = {}, 0
    for code in sorted(names):
        q = quotes.get(code)
        if not q or (q.get("volume") or 0) <= 0 or not quote_time_ok(q.get("time"), today, hm):
            if code in prev_codes:
                new_codes[code] = prev_codes[code]
            continue
        at_lim = at_limit_up(code, q)
        is_zb = code in zb_set
        prev = prev_codes.get(code) or {}
        was_zb, prev_sealed = bool(prev.get("zb")), bool(prev.get("sealed"))
        nm = names.get(code) or code
        tt = zb_time_txt(tmap.get(code))
        wh = ("于%s" % tt) if tt else ""
        now_txt = "%02d:%02d" % (int(hm) // 100, int(hm) % 100)
        px, chg = float(q.get("price") or 0), float(q.get("chg") or 0)
        text = None
        key = None
        if is_zb and not was_zb:
            if at_lim:
                text = "炸板回封：%s(%s) 曾%s炸板，现已回封涨停（%.2f，%+.2f%%）" % (
                    nm, code, wh, px, chg)
                key = "zbw:%s:seal" % code
            else:
                text = "炸板：%s(%s) 曾%s炸板，现价%.2f（%+.2f%%）未回封，留意承接" % (
                    nm, code, wh, px, chg)
                key = "zbw:%s:open" % code
        elif is_zb and was_zb:
            if at_lim and not prev_sealed:
                text = "炸板回封：%s(%s) %s炸板后重新封板（%.2f，%+.2f%%，%s 回封）" % (
                    nm, code, wh or "盘中", px, chg, now_txt)
                key = "zbw:%s:seal" % code
            elif (not at_lim) and prev_sealed:
                text = "再次炸板：%s(%s) 封板后再度打开（现价%.2f，%+.2f%%，%s 再开板）" % (
                    nm, code, px, chg, now_txt)
                key = "zbw:%s:open2" % code
        if text and key:
            al = st.setdefault("alerts", [])
            prev_last = al[-1] if al else None
            push_alert(st, dt, "风险", text, key)
            if al and al[-1] is not prev_last:
                n += 1
        new_codes[code] = {"zb": 1 if is_zb else 0, "sealed": 1 if at_lim else 0}
        if len(new_codes) > 300:
            break
    box["codes"] = new_codes
    return n


def zb_emo_alert(st, dt, today, hm, reg, trade_day):
    """市场炸板率偏高时的降仓提示（只提示，自动仓位系数沿用 zbl>=35→×0.6；每档每日最多一次）。"""
    if not USE_ZB_ALERT or not trade_day or not (935 <= hm <= 1500) or today != day_key(dt):
        return 0
    zt, zb = int(reg.get("zt") or 0), int(reg.get("zb") or 0)
    if zt + zb < ZB_EMO_MIN_N:
        return 0
    zbl = float(reg.get("zbl") or 0)
    lvl = 2 if zbl >= 45 else 1 if zbl >= 35 else 0
    if lvl <= 0:
        return 0
    box = st.get("zb_emo_warn")
    if not isinstance(box, dict) or box.get("d") != today:
        box = {"d": today, "lvl": 0}
        st["zb_emo_warn"] = box
    if lvl <= int(box.get("lvl") or 0):
        return 0
    if lvl >= 2:
        txt = "炸板率%.0f%%（涨停%d/炸板%d）≥45%%：炸板偏多，建议明显降仓、暂停追高" % (zbl, zt, zb)
    else:
        txt = "炸板率%.0f%%（涨停%d/炸板%d）≥35%%：情绪转弱，自动仓位×0.6，建议控制新开仓、不追高" % (
            zbl, zt, zb)
    push_alert(st, dt, "风险", txt, "zb_emo_%d" % lvl)
    box["lvl"] = lvl
    return 1


def minute_buy_setup(st, code, c, q, hm, today, sector_up=False):
    """六式买点判定（分钟级真分时回放）。取当日分钟线从开盘逐分钟回放 _intraday_track + buy_setup
    至当前 hm，返回最后一分钟的 setups；分时不可用或关闭时降级为原跨轮快照近似（行为与旧版完全一致）。
    无论走哪条路径都同步刷新 st['intraday'] 持久簿，保证降级时跨轮跟踪连续。"""
    if not USE_MINUTE_SETUP:
        ps = _intraday_track(st, code, q, today, hm)
        return buy_setup(c, q, hm, ps, sector_up)
    mins = fetch_today_minutes(code, today)
    prev = q.get("prev") or 0
    if not mins or prev <= 0 or len(mins) < 5:
        ps = _intraday_track(st, code, q, today, hm)        # 降级：原快照近似
        return buy_setup(c, q, hm, ps, sector_up)
    avgv = _avg_vol_per_min(code, today, st)
    op = mins[0][1]
    hi = lo = mins[0][1]
    book = {}
    setups = []
    tail_base = None                                        # 14:30 基准 (价, 均价, 累计成交额)，用于末段证据
    for (mhm, px, cv, ca) in mins:
        if mhm > hm:
            break
        hi, lo = max(hi, px), min(lo, px)
        vwap = ca / (cv * 100) if cv > 0 else 0
        vr = cv / (avgv * _elapsed_min(mhm)) if avgv else 0
        qq = {"price": px, "open": op, "high": hi, "low": lo, "prev": prev,
              "vwap": vwap, "vol_ratio": round(vr, 2), "amount": round(ca / 1e4, 1),
              "chg": (px / prev - 1) * 100}
        ps = _intraday_track(book, code, qq, today, mhm)
        if mhm >= 1430 and tail_base is None:
            tail_base = (px, vwap, ca)
        elif tail_base and mhm > 1430:
            bpx, bvwap, bca = tail_base
            ps["tail"] = {
                "chg30": round((px / bpx - 1) * 100, 2) if bpx > 0 else 0.0,
                "share30": round((ca - bca) / ca * 100, 1) if ca > 0 else 0.0,
                "vwap_up": round((vwap - bvwap) / bvwap * 100, 3) if bvwap > 0 else 0.0,
            }
        setups = buy_setup(c, qq, mhm, ps, sector_up)
    _intraday_track(st, code, q, today, hm)                 # 同步持久簿（用实时快照 q，与过滤口径一致）
    return setups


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
    """昨日涨停今日表现（赚钱效应）：用 archive 前一日 zt_codes + 实时行情现算；失败回退 prev_perf。
    同时给出「昨日涨停今日竞价高开率」（开盘价 > 昨收家数占比）与平均高开幅度，9:45–10:00 早盘窗口用它判赚钱效应。"""
    vals = []
    for c in zt_codes or []:
        q = quotes.get(c)
        if not q or q.get("prev", 0) <= 0:
            continue
        prev = q["prev"]
        lim = q.get("limit_up") or prev * (1.2 if c.startswith("30") else 1.1)
        adv = q["chg"] >= (lim / prev - 1) * 100 - 0.3
        vals.append((q["chg"], adv))
    g = fm.auction_gap_stats(zt_codes, quotes) or {}     # 竞价高开率同口径：复用快照侧函数，实时行情现算
    gap = {"gap_n": g.get("n") or 0, "gap_hi": g.get("hi"),
           "gap_rate": g.get("rate"), "gap_avg": g.get("avg")}
    if len(vals) >= 8:
        n = len(vals)
        adv = sum(1 for _, a in vals if a)
        out = {"n": n, "adv": adv, "adv_rate": round(adv / n * 100, 1),
               "avg": round(sum(v for v, _ in vals) / n, 2), "src": "live"}
        out.update(gap)
        return out
    prev = prev_archive_day(archive, today)
    pp = (archive.get(prev) or {}).get("prev_perf") or {}
    if pp:
        out = {"n": pp.get("total") or 0, "adv": pp.get("adv") or 0,
               "adv_rate": pp.get("adv_rate") or 0, "avg": pp.get("avg_chg") or 0,
               "src": "archive"}
        out.update(gap)
        return out
    return None


def auction_gap(snap, earning=None):
    """竞价高开率（%）：昨日涨停股今日竞价高开（开盘价 > 昨收）家数占比 + 平均高开幅度。
    优先用实时行情现算（earning，9:25 开盘后每轮刷新），缺失时回退快照 kp.go（fetch_market 同口径）；都无返回 None。"""
    if earning and earning.get("gap_rate") is not None:
        return {"n": earning.get("gap_n") or 0, "hi": earning.get("gap_hi"),
                "rate": float(earning["gap_rate"]), "avg": earning.get("gap_avg")}
    kp = (snap or {}).get("kp") or {}
    if kp.get("go") is not None:
        try:
            avg = None if kp.get("ga") is None else float(kp["ga"])
        except (TypeError, ValueError):
            avg = None
        return {"n": int(kp.get("gn") or 0), "hi": kp.get("gh"),
                "rate": float(kp["go"]), "avg": avg}
    return None


def _sync_snap_gap(snap_path, gap):
    """把实时行情现算的竞价高开率回写快照 kp（值有变化才写，原子替换）：
    9:25 开盘后每轮交易引擎即可刷新，页面「全市场涨跌家数」卡片无需等下一轮全量抓取（更不用等 9:45）。"""
    if not gap or not snap_path or not os.path.exists(snap_path):
        return
    try:
        raw = load_json(snap_path, {})
        kp = raw.get("kp") or {}
        val = {"go": round(float(gap["rate"]), 1), "ga": gap.get("avg"),
               "gn": gap.get("n"), "gh": gap.get("hi")}
        if all(kp.get(k) == v for k, v in val.items()):
            return
        kp.update(val)
        raw["kp"] = kp
        tmp = snap_path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(raw, f, ensure_ascii=False, separators=(",", ":"))
        os.replace(tmp, snap_path)
    except Exception:
        pass


# ---------------- 候选池与打分 ----------------

def chg_cap(code, q, breakout=False):
    """当日涨幅额度上限（%）：常规 = 涨停幅度 × CHASE_RATIO（主板约 5%、20cm 约 10%）；
    breakout=True 时右侧突破型买点（竞价抢筹/二次突破）放宽到主板 7%、20cm 12%，且不超过涨停前 0.4%。"""
    prev = q.get("prev") or 0
    if prev <= 0:
        return 3.3
    lim = q.get("limit_up") or prev * (1.2 if str(code).startswith("30") else 1.1)
    hard = (lim / prev - 1) * 100
    base = hard * CHASE_RATIO
    if not breakout:
        return base
    bk = BREAKOUT_CAP_20CM if str(code).startswith("30") else BREAKOUT_CAP_MAIN
    return min(max(base, bk), hard - 0.4)


def quality_rank_score(c, q):
    """板块内「买点质量排名」口径（全天统一，替代旧涨幅排名）：
    角色定位 + 资金承接 + 均价线上方位置安全 + 低回撤 + 温和放量 + 热榜轻加分；
    涨幅只作额度内的弱加分，不再「谁涨得多谁排前面」。"""
    px, vwap = q.get("price") or 0, q.get("vwap") or 0
    hi = q.get("high") or px
    role = c.get("role") or c.get("layer") or ""
    s = {"核心": 3.0, "卡位": 2.0, "启动": 1.5, "潜伏": 1.0,
         "人气": 2.0, "涨幅": 1.0, "资金": 1.0}.get(role, 0.0)
    main = (c.get("main") or 0) / 1e8
    s += min(max(main, -1.0), 2.0) * 2.0
    if vwap > 0 and px > 0:
        s += 0.5 if px >= vwap else -3.0      # 站上均价只是可买底线，不当优势加分
        dist = (px - vwap) / vwap * 100
        s += 2.0 if 0 <= dist <= 4.0 else (-2.0 if dist > 7.0 else 0.0)
    dd = (hi - px) / hi * 100 if hi > 0 else 99
    s += 2.0 if dd <= 0.5 else (1.0 if dd <= 1.5 else 0.0)
    vr = q.get("vol_ratio") or 0
    s += 2.0 if vr >= 2.0 else 1.0 if vr >= 1.2 else 0.0
    hr = c.get("hot") or 0
    s += 1.5 if 1 <= hr <= 10 else 1.0 if 11 <= hr <= 30 else 0.5 if 31 <= hr <= 100 else 0.0
    return round(s, 2)


ROLE_WORDS = ("核心", "卡位", "启动", "潜伏")
ROLE_ALIAS = {"中军": "核心", "边际": "潜伏"}


def role_of(orig):
    """从快照四层 chip 的 orig 标签提取题材内角色（兼容旧「中军/边际」标签）。"""
    o = str(orig or "")
    for w in ROLE_WORDS:
        if w in o:
            return w
    for old, new in ROLE_ALIAS.items():
        if old in o:
            return new
    return ""


def candidates(snap, quotes, funds):
    """从今日热点方向前 4 主线提取候选，并按「买点质量」计算板块内排名（全天统一）。"""
    themes = (snap.get("th") or [])[:4]
    hot = snap.get("h100") or {}                  # 同花顺热榜前100名次 {代码: 名次}
    out = {}
    theme_buyable = {}
    for ti, t in enumerate(themes):
        name, strength, limits, mtxt = t[0], t[1], t[3], t[5]
        groups = [(t[8] or [], "核心", "核心"), (t[10] or [], "人气", "卡位")]
        if len(t) >= 16:
            groups.append((t[14] or [], "涨幅", "启动"))
            groups.append((t[15] or [], "资金", "潜伏"))
        else:
            groups.append((t[10] or [], "观察", ""))
        rows = {}
        for arr, layer, drole in groups:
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
                    "rank": ti + 1, "theme_board": int(t[4] or 0) if len(t) > 4 else 0,
                    "main": main, "q": q,
                    "boards": parse_boards(str(r[4] or r[2] or "")),
                    "layer_order": 9, "theme": name,
                    "theme_rank": 99, "theme_rank_std": 99,                     "theme_buyable": 0,
                    "hot": int(hot.get(code) or 0),       # 0=不在热榜前100
                    "role": role_of(r[4] if len(r) > 4 else "") or drole,
                })
                if name not in rec["themes"]:
                    rec["themes"].append(name)
                lo = LAYER_ORDER.get(layer, 4)
                if lo < rec["layer_order"]:
                    rec["layer_order"] = lo
                    rec["layer"] = layer
                _role = role_of(r[4] if len(r) > 4 else "") or drole
                if _role and not rec["role"]:
                    rec["role"] = _role
                rec["strength"] = max(rec["strength"], strength)
                if main <= 0 and r[5]:
                    rec["main"] = r[5]
        # 可买池：涨幅在额度内且非涨停的标的，按「买点质量」排序（全天统一，不再按涨幅排序）
        #  · theme_rank_std：常规额度（涨停幅度 ×0.5），给非突破型买点用
        #  · theme_rank：放宽额度（含突破型 主板 7%/20cm 12%），给突破型买点用
        buyable_std, buyable_bk = [], []
        for code, rec in rows.items():
            q = rec["q"]
            chg = q.get("chg") or 0
            if chg <= 0:
                continue
            qs = quality_rank_score(rec, q)
            if chg <= chg_cap(code, q, False) + 0.05:
                buyable_std.append((qs, code))
            if chg <= chg_cap(code, q, True) + 0.05:
                buyable_bk.append((qs, code))
        buyable_std.sort(key=lambda x: (-x[0], x[1]))
        buyable_bk.sort(key=lambda x: (-x[0], x[1]))
        theme_buyable[name] = len(buyable_std)
        for rk, (_, code) in enumerate(buyable_std, 1):
            rows[code]["theme_rank_std"] = rk
        for rk, (_, code) in enumerate(buyable_bk, 1):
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
            if rec.get("theme_rank_std", 99) < cur.get("theme_rank_std", 99):
                cur["theme_rank_std"] = rec.get("theme_rank_std", 99)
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


def _intraday_track(st, code, q, today, hm):
    """跨轮维护候选股当日分时统计（快照级近似分时形态）：前高与前高时点成交额、自前高回踩低点成交额、
    上一波起点成交额（base_amt）与上一轮价格。
    返回上一轮状态快照（无历史返回 {}）；leg2 = 回踩低点以来增量成交额 / 本波增量成交额（前高累计 − 本波起点累计），
    用于判断第二波是否放量（不再用开盘以来全部成交做分母，避免早盘/活跃票分母虚大导致永不触发）。"""
    book = st.setdefault("intraday", {})
    r = book.get(code)
    if not r or r.get("d") != today:
        book[code] = {"d": today, "px": q["price"], "hi": q["high"], "hi_amt": q["amount"],
                      "dip": None, "dip_amt": None, "base_amt": 0.0}
        return {}
    ps = {"px": r["px"], "hi": r["hi"], "hi_amt": r["hi_amt"],
          "dip": r.get("dip"), "leg2": None}
    hi = max(r["hi"], q["high"])
    if hi > r["hi"] * 1.0005:                     # 创出新高：结算上一波回踩的量能比
        if r.get("dip_amt") is not None and r["hi_amt"]:
            base = float(r.get("base_amt") or 0.0)
            den = r["hi_amt"] - base
            if den <= 0:
                den = r["hi_amt"]                # 首次记录/无起点数据时回退全量
            ps["leg2"] = round((q["amount"] - r["dip_amt"]) / max(den, 1.0), 2)
        r["base_amt"] = r["dip_amt"] if r.get("dip_amt") is not None else 0.0
        r["hi"], r["hi_amt"], r["dip"], r["dip_amt"] = hi, q["amount"], None, None
    else:
        dd = (r["hi"] - q["price"]) / r["hi"] * 100 if r["hi"] else 0
        if dd >= 0.5 and (r.get("dip") is None or q["price"] < r["dip"]):
            r["dip"], r["dip_amt"] = q["price"], q["amount"]
    r["px"], r["hi"] = q["price"], hi
    return ps


def buy_setup(c, q, hm, ps, sector_up=False):
    """游资六式买点识别（快照近似；形态来自乌江望月买点拆解：01 竞价抢筹 / 02 弱转强 / 03 均线承接 /
    04 横盘蓄势 / 05 二次突破 / 06 尾盘突袭）。未命中任何一式返回 []（不追半山腰，只等确认买点）。"""
    op, prev = q.get("open") or 0, q.get("prev") or 0
    px, hi, lo, vwap = q["price"], q["high"], q["low"], q.get("vwap") or 0
    if op <= 0 or prev <= 0 or vwap <= 0 or hi <= 0 or lo <= 0:
        return []
    ochg = (op / prev - 1) * 100
    dd = (hi - px) / hi * 100                 # 距日内高点回撤 %
    base_hi = ps.get("hi") or hi              # 突破前平台/区间上沿（有跟踪用前高，避免突破拉大振幅误判）
    base_rng = (base_hi - lo) / lo * 100 if lo else 99
    vr = q.get("vol_ratio") or 0
    upper = px >= vwap * 0.999                # 站在均价上方
    fresh = bool(ps.get("hi")) and (px > ps["hi"] * 1.0005 or (px >= hi * 0.997 and px >= ps["hi"] * 0.999))
    # 突破前高（或突破后稳在前高上方）
    rising = (not ps.get("px")) or px > ps["px"]
    out = []
    # 06 尾盘突袭：全天四层同权（不锁核心/人气层），用「末段盘面证据」区分抢筹与偷袭
    #  · 强证据（末30分超额放量 + 均价线上移 + 末段贡献足够涨幅）→ 尾盘突袭（可进自动开仓）
    #  · 仅形态成立但缺末段证据 → 尾盘异动（只提示不开仓，避免尾盘拉高出货）
    if hm >= 1430 and base_rng <= 6.0 and dd <= 1.0 and q["chg"] >= 1.0 and upper and sector_up \
            and (vr >= 1.5 or fresh) and (not ps.get("hi") or fresh):
        if TAIL_EVIDENCE:
            tl = ps.get("tail") or {}
            c30, s30 = tl.get("chg30"), tl.get("share30")
            strong = (c30 is not None and s30 is not None
                      and c30 >= TAIL_MIN_CHG30 and s30 >= TAIL_MIN_SHARE30
                      and (tl.get("vwap_up") or 0) > TAIL_VWAP_UP
                      and c30 >= q["chg"] * 0.30)
        else:
            strong = (q.get("amount") or 0) >= 5000         # A/B 关证据时回退旧流动性形态口径
        out.append("尾盘突袭" if strong else "尾盘异动")
    # 01 竞价抢筹：高开 → 首次回落不破开盘价 → 放量再突破前高
    if ochg >= 1.0 and lo >= op * 0.998 and px >= op * 1.005 and dd <= 0.8 and upper \
            and (fresh or (vr >= 1.8 and px >= hi * 0.997)):
        out.append("竞价抢筹")
    # 05 二次突破：带量冲过前高（回踩低点以来增量成交额不低于前高累计量的 25%，量比放大）
    if fresh and dd <= 0.6 and upper and px >= hi * 0.997 and vr >= 1.5 \
            and (ps.get("leg2") is None or ps["leg2"] >= 0.25):
        out.append("二次突破")
    # 04 横盘蓄势：日内窄幅平台 → 放量突破平台上沿
    if hm >= 1030 and base_rng <= 3.5 and dd <= 0.5 and upper and q["chg"] >= 1.0 \
            and (vr >= 1.8 or fresh) and (not ps.get("hi") or fresh):
        out.append("横盘蓄势")
    # 02 弱转强：低开 → 翻红 → 回踩昨收守住 → 再往上拐
    if ochg <= -0.3 and px > prev * 1.002 and lo <= prev * 1.005 and dd <= 1.5 and upper \
            and (rising or px >= hi * 0.995):
        out.append("弱转强")
    # 03 均线承接：回落到分时均价附近缩量（未有效跌破）→ 放量抬头
    ref_lo = ps.get("dip") or lo
    if q["chg"] > 0 and vwap * 0.97 <= ref_lo <= vwap * 1.01 and px >= vwap * 1.004 \
            and dd <= 2.0 and upper and (rising or px >= hi * 0.995):
        out.append("均线承接")
    return out


def scan_hot_setups(st, snap, dt, today, hm, theme_chg, skip_codes=()):
    """盘中热榜票分时买点扫描：
    同花顺人气热榜（1h/日榜各前 HOT_SCAN_N）→ 批量实时行情 → 可买口径过滤（涨幅额度/站上均价/回撤/成交额/
    非涨停/非 ST/非 N、C 次新）→ 游资六式买点，命中即写「盘中变动提示」（同票同日只提示一次）。
    每 HOT_SCAN_GAP 秒最多扫一次；与主线候选/持仓重复的票（skip_codes）不重复提示与开仓。
    返回命中列表（含实时行情 q，供 run 里「游资买点仓位」开仓，未命中/节流返回 []）；明细写入 st["hot_scan"]。"""
    hs = st.get("hot_scan") or {}
    try:
        if hs.get("d") == today and dt.timestamp() - float(hs.get("ts") or 0) < HOT_SCAN_GAP:
            return []
    except (TypeError, ValueError):
        pass
    hh = fetch_ths_hot(top=HOT_SCAN_N)
    if not hh:
        return []
    rank = {}
    for key in ("h1", "d1"):
        for x in (hh.get(key) or []):
            c = str(x.get("c") or "")
            nm = str(x.get("n") or "")
            if not re.match(r"^(60|00|30)\d{4}$", c) or "ST" in nm.upper() or nm[:1].upper() in ("N", "C"):
                continue
            cur = rank.get(c)
            rk = int(x.get("r") or 999)
            if cur is None or rk < cur["r"]:
                rank[c] = {"r": rk, "n": nm, "cs": list(x.get("cs") or []),
                           "lb": "1h" if key == "h1" else "日"}
    codes = [c for c in rank if c not in skip_codes]
    if not codes:
        return []
    qs = live_quotes(codes)
    theme_up = {str(t[0] or "") for t in (snap.get("th") or [])[:4]
                if int(t[1] or 0) >= 60 or theme_chg.get(str(t[0] or ""), 0) > 0}
    # 连板高度（快照 hn 为 lbc≥2 连板天梯：[名称, 代码, 连板数, ...]）：热榜票也套主线同款连板过滤
    ladder = {str(r[1]): int(r[2] or 0) for r in (snap.get("hn") or []) if len(r) > 2 and r[1]}
    max_board = max([int(t[4] or 0) for t in (snap.get("th") or [])[:4]] or [0])
    zb_set = zb_break_set(snap, today)

    def _hot_pass(code):
        q = qs.get(code)
        if not q or (q.get("volume") or 0) <= 0 or not quote_time_ok(q.get("time"), today, hm):
            return None
        prev, px = q.get("prev") or 0, q.get("price") or 0
        vwap, hi = q.get("vwap") or 0, q.get("high") or px
        if prev <= 0 or px <= 0:
            return None
        lim_up = q.get("limit_up") or prev * (1.2 if code.startswith("30") else 1.1)
        chg = q.get("chg") or 0
        std_cap = chg_cap(code, q, False)
        bk_cap = chg_cap(code, q, True)
        if chg < 0.8 or chg > bk_cap + 0.05 or chg >= (lim_up / prev - 1) * 100 - 0.4:
            return None                            # 涨幅额度：常规按 5%/10%，突破型买点放宽到 7%/12%；不追涨停/接近涨停
        if px < vwap * 0.995 or (hi - px) / hi * 100 > 3.0:
            return None                            # 跌破均价不接；日内回撤 >3% 不追
        if (q.get("amount") or 0) < amt_floor(hm):
            return None                            # 分段成交额底线（与主线一致）
        boards = ladder.get(code, 0)
        if boards > MAX_BOARD:
            return None                            # 不做 4 板及以上（与主线一致）
        if boards == 2 and max_board <= 2:
            return None                            # 主线最高板 ≤2 时不做 2 板
        if boards == 3 and max_board < BOARD3_MIN_SPACE:
            return None                            # 3 板须主线最高板 ≥3，否则天花板只提示
        return q, px, prev, chg, std_cap, bk_cap, boards, rank[code]

    if USE_MINUTE_SETUP and codes:
        # 并发预取通过前置过滤的热榜票分时 + 均量（均量按天缓存）
        prefetch_minutes([c for c in codes if _hot_pass(c)], today, st)
    hits = []
    for code in codes:
        r = _hot_pass(code)
        if not r:
            continue
        q, px, prev, chg, std_cap, bk_cap, boards, info = r
        up = any(cs in theme_up or (theme_chg.get(cs) or 0) > 0 for cs in info["cs"])
        setups = minute_buy_setup(st, code, {"code": code}, q, hm, today, sector_up=up)
        if not setups:
            continue
        is_bk = any(s in BREAKOUT_SETUPS for s in setups)
        if chg > (bk_cap if is_bk else std_cap) + 0.05:
            continue                               # 突破型买点（竞价抢筹/二次突破）放宽额度，其余仍受常规 5%/10% 限制
        _zb = code in zb_set
        _zbl = _zb and "尾盘突袭" in setups
        hits.append({"code": code, "name": info["n"], "theme": (info["cs"][0] if info["cs"] else ""),
                     "themes": list(info["cs"][:2]), "rank": info["r"], "list": info["lb"],
                     "price": round(px, 2), "chg": round(chg, 2), "setup": "/".join(setups),
                     "setups": setups, "n_setup": len(confirmed_setups({"setups": setups})),
                     "boards": boards, "q": q,
                     "zb": _zb, "zb_late": _zbl,
                     "prompt_late": any(s in PROMPT_ONLY_SETUPS for s in setups),
                     "tail": minute_tail_stats(code, today, hm) if "尾盘突袭" in setups else None})
    hits.sort(key=lambda x: (-x["n_setup"], -x["chg"]))
    st["hot_scan"] = {"d": today, "ts": dt.timestamp(), "t": dt.strftime("%H:%M:%S"),
                      "items": [{k: h[k] for k in ("code", "name", "theme", "rank", "list",
                                                   "price", "chg", "setup", "n_setup")} for h in hits[:8]]}
    for h in hits:
        recs = st.setdefault("rec_picks", {}).setdefault(today, [])
        old = next((x for x in recs if x.get("code") == h["code"]), None)
        pick = {"code": h["code"], "name": h["name"], "theme": h["theme"] or "",
                "price": h["price"], "chg": h["chg"], "score": 0.0}
        if old is None:
            old = {"t": dt.strftime("%m-%d %H:%M:%S")}
            recs.append(old)
        old.update(pick)
        if not old.get("t"):
            old["t"] = dt.strftime("%m-%d %H:%M:%S")
    return hits


def dragon_watch(snap, quotes, today, hm):
    """龙头战法观察池（独立通道，只提示不自动开仓）：连板天梯 ≥2 板 + 今日主线方向，
    输出连板高度、首封时间、炸板次数与所属主线。高标接力（打板/竞价/断板止损）口径与低吸不同，
    这里只做观察与留痕，不混入主线/热榜低吸的阈值与仓位。"""
    th = (snap.get("th") or [])[:3]
    theme_names = [str(t[0] or "") for t in th]
    top_board = max([int(t[4] or 0) for t in th] or [0])
    rows = []
    for r in (snap.get("hn") or []):
        if len(r) < 3:
            continue
        code = str(r[1] or "")
        if not re.match(r"^(60|00|30)\d{4}$", code):
            continue
        nm = str(r[0] or "")
        if "ST" in nm.upper() or "退" in nm:
            continue
        boards = int(r[2] or 0)
        if boards < 2:
            continue
        q = quotes.get(code) or {}
        reason = str(r[5] or "") if len(r) > 5 else ""
        theme = next((t for t in theme_names if t and t in reason), "")
        rows.append({"code": code, "name": nm, "boards": boards,
                     "fbt": str(r[3] or "") if len(r) > 3 else "",
                     "zbc": int(r[4] or 0) if len(r) > 4 else 0,
                     "theme": theme or "高标", "reason": reason[:40],
                     "price": round(float(q.get("price") or 0), 2),
                     "chg": round(float(q.get("chg") or 0), 2),
                     "seal": (int(r[8]) if len(r) > 8 and r[8] is not None else None)})
    rows.sort(key=lambda x: (-x["boards"], x["zbc"]))
    return {"t": "", "top_board": top_board, "themes": theme_names, "items": rows[:10],
            "note": "龙头战法独立观察通道（仅提示）：%d 板高度，梯队 %d 只；打板/接力需单独风控，不自动开仓" % (
                top_board, len(rows))}


def hot_risk(h):
    """热榜游资买点单笔风险档位：命中买点越多风险预算越高（1式 1.8% / 2式 2.2% / 3式及以上 2.5%）。"""
    n = int(h.get("n_setup") or len(confirmed_setups(h)) or 1)
    return HOT_RISK_TIERS[min(max(n, 1), len(HOT_RISK_TIERS)) - 1]


def hot_reason(h, reg):
    """热榜游资买点仓位的开仓逻辑一句话。"""
    return ("游资买点[%s]；热榜%s榜第%d、%s概念，现价%+.2f%%站上分时均价，承接/突破由六式形态确认，%s，"
            "按 %d 式共振单笔风险 %.1f%% 反推仓位（单票上限%.0f%%，优先占用仓位）" % (
                "/".join(h.get("setups") or []), h.get("list") or "", h.get("rank") or 0,
                "、".join(h.get("themes") or [h.get("theme") or "--"]), h.get("chg") or 0,
                reg.get("name") or "", int(h.get("n_setup") or 1), hot_risk(h) * 100,
                HOT_MAX_POS_PCT * 100)
            + ("；当日曾炸板，自动仓位减半" if h.get("zb") else "")
            + ("；" + tail_note(h["tail"]) if h.get("tail") else ""))


def _book_buy(st, c, sc, dt, today, equity, room, scale, logic, slip, risk=None, max_pct=None,
              held_entries=None, theme_cap=None):
    """按单笔风险预算模拟买入并记账（10 日线下方/预算不足/现金不足/同主线超限返回 (None, 0, 0)）。
    risk 缺省用 RISK_PER_TRADE，热榜游资买点按多式共振档位传入更高单笔风险；
    max_pct 缺省 50%，热榜通道传 HOT_MAX_POS_PCT(40%)；止损距离用 ATR(14) 动态值（失败回退固定 5%/7.5%）。
    v11：3 板按 BOARD3_RISK_SCALE 半仓（风险与单票上限各减半）；给定 held_entries/theme_cap 时
    核对同主线合计市值 ≤ theme_cap×equity；half_r 为卖半 R 倍数（同主线第 2 只补涨仓 =1.0）。"""
    code, q = c["code"], c["q"]
    if stock_above_ma10(code, q["price"]) is False:
        return None, 0.0, 0.0                        # 个股在 10 日线下方不入场
    b3 = _board3_scale(c.get("boards"))
    if b3 < 1.0:
        risk = (RISK_PER_TRADE if risk is None else risk) * b3
        max_pct = (MAX_POS_PCT if max_pct is None else max_pct) * b3
    sp = stop_pct_for(code, q["price"])
    budget = order_budget(equity, code, min(room, st["cash"] * 0.995), scale,
                          stop_pct=sp, risk=risk, max_pct=max_pct)
    fill = round(q["price"] * (1 + slip), 2)
    shares = round100(budget / fill)
    if shares < 100:
        return None, 0.0, 0.0
    amount = round(shares * fill, 2)
    f = fee_buy(amount)
    if amount + f > st["cash"]:
        return None, 0.0, 0.0
    if theme_cap is not None and held_entries:
        ths = _entry_themes(c)
        same_val = sum(float(e.get("amount") or e.get("budget") or 0) for e in held_entries
                       if ths & _entry_themes(e))
        if same_val + amount + f > equity * theme_cap:
            return None, 0.0, 0.0                    # 同主线合计仓位上限，防题材退潮双杀
    st["cash"] = round(st["cash"] - amount - f, 2)
    p = {
        "code": code, "name": c["name"], "theme": c.get("theme") or (c.get("themes") or [""])[0],
        "open_date": today, "open_time": dt.strftime("%Y%m%d%H%M%S"),
        "open_price": fill, "open_chg": q["chg"],
        "shares": shares, "amount": amount, "fee": f,
        "open_low": q["low"], "score": sc, "logic": logic, "hold_days": 0,
        "high": fill, "tp_stage": 0, "boards": c.get("boards") or 0,
        "setups": list(c.get("setups") or []),
        "stop_pct": sp, "themes": list(c.get("themes") or []),
        "src": c.get("src") or "main",          # 持仓来源：main=主线常规仓 / hot=热榜游资买点仓
        "open_regime": c.get("open_regime") or c.get("regime") or "",
        "open_strength": c.get("open_strength") or c.get("strength") or 0,
        "zb": 1 if c.get("zb") else 0,          # 当日曾炸板（仓位已按 ZB_POS_SCALE 减半）
        "half_r": c.get("half_r") or TAKE_HALF_R,  # 卖半 R 倍数：同主线第 2 只补涨仓 +1R 卖半
    }
    st["positions"].append(p)
    return p, amount, f


def confirmed_setups(c):
    """只返回六式确认买点：尾盘异动等只提示档不加分、不计共振、不提仓位档。"""
    return [s for s in (c.get("setups") or []) if s not in PROMPT_ONLY_SETUPS]


def rec_key(sc, c):
    """候选排序键：按全天统一的综合评分（买点质量 × 位置安全 × 板块协同）降序，
    确认买点多式共振只作同分并列时的次级加权。机会 TOP3 / 主线 TOP4 与模拟盘下单顺序同源。"""
    return (-sc, -len(confirmed_setups(c)))


def score_breakdown(c):
    """百分制综合评分的六维明细（预算合计 100，用于定位每一分的来源）。"""
    q, main = c["q"], c["main"]
    vwap, px = q.get("vwap") or 0, q.get("price") or 0
    hi = q.get("high") or px
    amt = q.get("amount") or 0                      # 万元
    chg = q.get("chg") or 0
    vr = q.get("vol_ratio") or 0
    oc = q.get("open_chg") or 0
    main_y = main / 1e8
    main_ratio = main / (amt * 1e4) * 100 if amt > 0 else 0.0   # 主力净入/成交额(%)，消除体量偏差
    dd = (hi - px) / hi * 100 if hi else 99.0                   # 日内回撤(%)，提前计算供③④共用

    # ① 板块环境 ≤18：强度×0.08(≤8) + 主线名次(≤4) + 强主线(≤2) + 板块最高连板(≤4，题材空间高度)
    # 空间高度按题材演进给分：0板无赚钱效应 −2，1板首日启动(最佳潜伏期) +1，2板 +2，3-4板空间打开 +3，≥5板 +4；
    # 个股自身 ≥3 板仍在⑥扣分（题材高度利好低位票，不等于可追高位）
    env = min(c.get("strength") or 0, 100) * 0.08
    env += 4 if c.get("rank") == 1 else 2 if c.get("rank") == 2 else 1 if c.get("rank") else 0
    env += 2 if (c.get("strength") or 0) >= 70 else 0
    tb = int(c.get("theme_board") or 0)
    # ≥6板处于题材加速后期/分歧前夜，高度已打开但性价比下降，加分从 +4 回调 +3
    env += 4 if tb == 5 else 3 if tb >= 3 else 2 if tb == 2 else 1 if tb == 1 else -2

    # ② 题材地位/热度 ≤8：角色(≤3) + 板块内质量排名(≤3) + 热榜(≤2)
    role = c.get("role") or c.get("layer") or ""
    status = {"核心": 3.0, "卡位": 2.0, "启动": 1.5, "潜伏": 1.0,
              "人气": 2.0, "涨幅": 1.0, "资金": 1.0}.get(role, 0.0)
    tr = c.get("theme_rank") or 99
    status += 3.0 if tr == 1 else 1.5 if tr == 2 else 0.5 if tr == 3 else 0.0
    hr = c.get("hot") or 0
    # 热榜细分：前 10 是资金/情绪焦点（A股最强关注度），11–30 次之，31–100 仅弱加分
    status += 2.0 if 1 <= hr <= 10 else 1.5 if 11 <= hr <= 30 else 0.5 if 31 <= hr <= 100 else 0.0

    # ③ 资金与量能 ≤16：净入占比(≤6) + 净入规模(≤4) + 量比(≤5) + 流动性底线(+1)
    funds = 6.0 if main_ratio >= 6 else 4.0 if main_ratio >= 3 else 2.0 if main_ratio >= 1 else (
        1.0 if main_ratio >= 0 else -4.0 if main_ratio < -2 else 0.0)
    funds += 4.0 if main_y >= 3 else 3.0 if main_y >= 1.5 else 2.0 if main_y >= 0.5 else 1.0 if main_y > 0 else 0.0
    # 量比口径修正：
    #  · 开盘 9:45 前量比按开盘分钟折算会天然虚高（常见 5–10），不按 >4 降档，放量即给足 5 分；
    #  · 承接族（均线承接/弱转强/横盘蓄势）回踩缩量是健康形态，量比 <0.8 不扣分；
    #  · >4 的高位放量：贴日高（≤1% 回撤）是攻击 +3，已回落则视为分歧/出货 -1（不再给 0 分混过去）。
    su_all = list(c.get("setups") or [])
    _qm = str(q.get("time") or "")
    _early = len(_qm) == 14 and _qm[8:12] < "0945"
    _takeover = any(SETUP_FAMILY.get(s) == "承接" for s in su_all)
    if vr > 4:
        funds += 5.0 if _early else (3.0 if dd <= 1.0 else -1.0)
    elif 1.2 <= vr <= 4:
        funds += 5.0
    elif vr >= 0.8:
        funds += 1.0
    elif vr > 0:
        funds += 0.0 if _takeover else -3.0
    # 流动性与筹码结构（≤1，负项风控）：成交额 ≥2 亿 或 换手 3–15% 为活跃健康换手 +1；
    # A股筹码视角：换手 >30% 过度换手/筹码松动 −2，换手 <1% 无资金关注 −1
    turn = q.get("turnover") or 0
    funds += 1.0 if (amt >= 20000 or 3.0 <= turn <= 15.0) else 0.0
    if turn > 30.0:
        funds -= 2.0
    elif 0 < turn < 1.0:
        funds -= 1.0

    # ④ 位置与形态 ≤14：均价底线(≤0.5) + 均价乖离(≤1，阈值按板种缩放) + 回撤(≤3)
    #   + 涨幅倒U按「占涨停空间比例」(≤4，主板/创业板自适应) + 竞价开盘(≤3)
    pos = 0.5 if vwap and px >= vwap else -10.0
    dist = (px - vwap) / vwap * 100 if vwap and px else 0.0
    dist_hi = 1.5 if str(c.get("code") or "").startswith("30") else 1.0    # 20cm 乖离阈值×1.5
    if 0.3 <= dist <= 3.5 * dist_hi:
        pos += 1.0
    elif dist > 5.0 * dist_hi:
        pos -= 6.0
    elif dist > 3.5 * dist_hi:
        pos -= 2.5
    pos += 3.0 if dd <= 0.5 else 1.5 if dd <= 1.5 else (-5.0 if dd > 4 else -2.5 if dd > 2.5 else 0.0)
    # 涨幅倒U：按占涨停空间比例分档，主板 2%/5%/7.5% ↔ 创业板 3%/7.5%/11.25% 同一比例线
    hard = 15.0 if str(c.get("code") or "").startswith("30") else 10.0
    ratio = chg / hard * 100 if hard else 0.0
    pos += 4.0 if 20 <= ratio < 50 else 2.0 if 50 <= ratio < 75 else 1.0 if 0 <= ratio < 20 else (
        -2.0 if ratio >= 75 else 0.0)
    # 竞价开盘：温和高开最强，3-5% 为竞价抢筹战法常见区给次优档，>7% 过分离才扣；
    # 买点联动：弱转强天生低开（核按钮后翻红走强是强确认），低开不再按 −5 重罚；
    # 竞价抢筹本就是高开抢筹，>7% 的高开不再扣 −3（过分离的追高风险交给均价乖离项）。
    if oc < -1 and "弱转强" in su_all:
        pos += -1.0
    elif oc > 7 and "竞价抢筹" in su_all:
        pos += 0.0
    else:
        pos += 3.0 if 0.5 <= oc <= 3 else 2.0 if 3 < oc <= 5 else 1.0 if 0 <= oc < 0.5 else (
            -5.0 if oc < -1 else -3.0 if oc > 7 else 0.0)

    # ⑤ 六式确认买点 ≤40：单式 20~24，共振加分按「证据族」区分——
    #   同族（竞价抢筹/二次突破同属放量突破，只是同一动作的重复标签）+4；
    #   跨族（如弱转强 + 二次突破：回踩承接 + 放量突破两套独立证据）+8；最多计 3 式。
    #   尾盘异动/站均价不给优势分，也不计共振。
    su = confirmed_setups(c)
    setup = 0.0
    if su:
        ranked = sorted(su, key=lambda s: -SETUP_WEIGHT.get(s, SETUP_BONUS))[:SETUP_MAX_COUNT]
        setup = SETUP_WEIGHT.get(ranked[0], SETUP_BONUS)
        seen_fam = {SETUP_FAMILY.get(ranked[0])}
        for x in ranked[1:]:
            fam = SETUP_FAMILY.get(x)
            if fam in seen_fam:
                setup += SETUP_SAME_FAMILY_BONUS
            else:
                setup += SETUP_STACK_BONUS
                seen_fam.add(fam)
        setup = min(setup, 40.0)

    # ⑥ 协同与板位 ≤4：多主线 +2、首板 +2、≥3板 -8；当日曾炸板 -2（分歧大、次日低开概率高）
    syn = 2.0 if len(c.get("themes") or []) >= 2 else 0.0
    boards = c.get("boards") or 0
    syn += 2.0 if boards == 1 else (-8.0 if boards >= 3 else 0.0)
    if c.get("zb"):
        syn -= 2.0

    return {"env": round(env, 2), "status": round(status, 2), "funds": round(funds, 2),
            "pos": round(pos, 2), "setup": round(setup, 2), "syn": round(syn, 2)}


def entry_score(c):
    """全天统一的百分制开仓综合打分（满分 100）：
    ①板块环境18 + ②题材地位/热度8 + ③资金与量能16 + ④位置与形态14
    + ⑤六式确认买点40 + ⑥协同与板位4；负项为风控扣分，最终截断至 [0,100]。
    核心是「六式确认买点 × 资金密度 × 位置安全」，站均价/尾盘异动只是底线或提示、不给优势分。
    确认度系数（A股实战：没有买点确认的票不配与确认票同台）：
      有确认买点 ×1.0；仅尾盘异动提示档 ×0.92；无任何买点 ×0.85（降权参与排行、不占前排）。"""
    d = score_breakdown(c)
    raw = sum(d.values())
    su = confirmed_setups(c)
    if su:
        k = 1.0
    elif any(s in PROMPT_ONLY_SETUPS for s in (c.get("setups") or [])):
        k = CNF_TIER_PROMPT
    else:
        k = CNF_TIER_NO_SETUP
    return round(min(SCORE_CAP, max(0.0, raw * k)), 1)


def pick_reason(c):
    """机会票一句话选股原因（面板直接展示，不依赖悬停）。"""
    q, main = c["q"], (c.get("main") or 0) / 1e8
    conf = confirmed_setups(c)
    weak = [s for s in (c.get("setups") or []) if s in PROMPT_ONLY_SETUPS]
    parts = (["买点" + "/".join(conf)] if conf else []) + ["提示" + s for s in weak]
    if not parts:
        parts = ["站上均价" if q["price"] >= q["vwap"] else "日内承接"]
    _role = c.get("role")
    if _role:
        parts.append(_role + "层")
    elif c.get("layer"):
        parts.append(c["layer"] + "层")
    if main >= 0.1:
        parts.append("主力+%.1f亿" % main)
    hr = int(c.get("hot") or 0)
    if 1 <= hr <= 100:
        parts.append("热榜%d" % hr)
    tl = c.get("tail") or {}
    if tl and (tl.get("chg30") or 0) >= TAIL_MIN_CHG30:
        parts.append("末30分%+.1f%%/占%.0f%%" % (tl["chg30"], tl.get("share30") or 0))
    vr = q.get("vol_ratio") or 0
    if vr >= 2:
        parts.append("量比%.1f" % vr)
    if c.get("zb"):
        parts.append("曾炸板")
    return " · ".join(parts)


def build_rec(st, snap, quotes, dt, today, hm, cands, theme_up, max_board,
              hint_mode=False, post_close=False):
    """按统一纯市场可买标准筛出推荐候选 rec 与板块前三之外/offrank 游资买点票。"""
    snap_hot = snap.get("h100") or {}              # 同花顺热榜前100（仅供可选旧门槛与弱加分）
    rec, offrank = [], []
    if USE_MINUTE_SETUP and cands:
        # 先并发预取通过前置过滤候选的当日分钟线 + 均量（均量按天缓存），再逐只回放判定
        prefetch_minutes([c["code"] for c in cands
                          if _pre_minute_ok(c, c["q"], c["main"], hint_mode, post_close,
                                            max_board, today, hm)], today, st)
    for c in cands:
        q, main = c["q"], c["main"]
        code = c["code"]
        if q["volume"] <= 0 or not quote_time_ok(q["time"], today, hm):
            continue
        ps = _intraday_track(st, code, q, today, hm)
        if not _pre_minute_ok(c, q, main, hint_mode, post_close, max_board, today, hm):
            continue
        chg = q["chg"]
        cap = chg_cap(code, q, False)              # 常规涨幅额度（主板约5%、20cm约10%）
        setups = minute_buy_setup(st, code, c, q, hm, today, sector_up=(c["theme"] in theme_up))
        if not setups:
            continue                                   # 未走出游资六式买点不追（等确认，不买半山腰）
        if c.get("zb") and "尾盘突袭" in setups:
            c["zb_late"] = True                        # 当日曾炸板：尾盘突袭仅提示不自动买
        if "尾盘突袭" in setups:
            c["tail"] = minute_tail_stats(code, today, hm)   # 尾盘量能/拉速：只记录进文案
        is_bk = any(s in BREAKOUT_SETUPS for s in setups)
        if not is_bk and chg > cap + 0.05:
            continue                                   # 常规涨幅额度 ≤ 涨停幅度×0.5（主板约5%、20cm约10%）
        rank_ok = c.get("theme_rank") if is_bk else c.get("theme_rank_std", c.get("theme_rank", 99))
        if USE_HOT_GATE and snap_hot and not snap_hot.get(code):
            # 可选旧热度门槛（默认关）：全天四层同权，热榜只加分、不作否决
            if not (c.get("layer") == "核心" and (q.get("amount") or 0) >= 10000
                    and (hint_mode or main >= 3e7) and len(setups) >= 2):
                continue
        c["setups"] = setups
        # 尾盘证据不足 / 曾炸板尾盘突袭：只进提示池，不自动开仓
        prompt_only = any(s in PROMPT_ONLY_SETUPS for s in setups) or (c.get("zb") and "尾盘突袭" in setups)
        if prompt_only or rank_ok > TOPN_THEME:
            # 只做板块买点质量前 3 开仓；其余游资买点票照样提示（不开仓）
            offrank.append((c, c["theme"], setups))
            continue
        rec.append((entry_score(c), c, c["theme"]))
    rec.sort(key=lambda x: rec_key(x[0], x[1]))
    return rec, offrank


def display_buyable(code, q, boards=0, hm=None):
    """机会展示的统一可买底线：涨停/接近涨停、超涨幅额度、破均价、高回撤、低成交额、4板+ 一律不进卡片。"""
    if not q or (q.get("volume") or 0) <= 0:
        return False
    prev, px = q.get("prev") or 0, q.get("price") or 0
    if prev <= 0 or px <= 0:
        return False
    lu = q.get("limit_up") or prev * (1.2 if code.startswith("30") else 1.1)
    chg = (px / prev - 1) * 100
    hi = q.get("high") or px
    if chg >= (lu / prev - 1) * 100 - 0.4 or px >= lu * 0.999:
        return False
    if chg < 0.8 or chg > chg_cap(code, q, True) + 0.05:
        return False
    if px < (q.get("vwap") or 0) * 0.995 or (q.get("amount") or 0) < amt_floor(hm if hm is not None else 1500):
        return False
    if hi > 0 and (hi - px) / hi * 100 > 3.0:
        return False
    return boards <= MAX_BOARD


def display_pool(st, snap, quotes, dt, today, hm, rec, cands=None):
    """机会 TOP1-2-3 / 主线方向 TOP4 统一候选池（全天同口径）：
    rec + 推荐池 rec_picks + 全部主线可买候选 cands 合并，按同一 display_buyable 底线复核；
    六式买点只作 entry_score 加分，不再作为展示/排行的硬门槛，未命中买点的票同样
    按质量评分参与板块内排行、机会 TOP3 与热点方向★标注。不涨停、不凑数、无特例放宽。"""
    ths = (snap.get("th") or [])[:4]
    h100 = snap.get("h100") or {}
    theme_up = {str(t[0] or "") for t in ths if int(t[1] or 0) >= 60}
    ladder = {str(r[1]): int(r[2] or 0) for r in (snap.get("hn") or []) if len(r) > 2 and r[1]}
    zbset = zb_break_set(snap, today)
    cmap = {c["code"]: c for c in (cands or [])}
    where = {}
    for ti, t in enumerate(ths):
        tname, strength = str(t[0] or ""), int(t[1] or 0)
        for arr, layer, drole in ((t[8] or [], "核心", "核心"), (t[10] or [], "人气", "卡位"),
                                  (t[14] if len(t) >= 16 else [], "涨幅", "启动"),
                                  (t[15] if len(t) >= 16 else [], "资金", "潜伏")):
            for r in arr:
                code = str(r[6] or "")
                if len(code) == 6 and code.isdigit():
                    cur = where.get(code)
                    if cur is None:
                        where[code] = {"theme": tname, "strength": strength, "rank": ti + 1,
                                       "theme_board": int(t[4] or 0) if len(t) > 4 else 0,
                                       "layer": layer, "lo": LAYER_ORDER.get(layer, 4),
                                       "role": role_of(r[4] if len(r) > 4 else "") or drole}
    pool, seen = [], set()

    def _add(c, th, try_setup=True):
        code = c["code"]
        if code in seen or code not in quotes:
            return
        q = quotes[code]
        boards = ladder.get(code, 0)
        if not display_buyable(code, q, boards, hm):
            return
        w = where.get(code) or {}
        c["q"] = q
        c["boards"] = c.get("boards") or boards
        c["hot"] = int(h100.get(code) or 0)
        if code in zbset:
            c["zb"] = 1
        if w:
            c["strength"] = max(c.get("strength") or 0, w["strength"])
            c["rank"] = min(c.get("rank") or 9, w["rank"])
            c["theme_board"] = max(c.get("theme_board") or 0, w.get("theme_board") or 0)
            if not c.get("layer"):
                c["layer"] = w["layer"]
            if c.get("layer_order") is None:
                c["layer_order"] = w["lo"]          # 仅兼容可选 HOT_GATE，不参与默认排序
            if w.get("role") and not c.get("role"):
                c["role"] = w["role"]
            if w["theme"] not in (c.get("themes") or []):
                c["themes"] = list(c.get("themes") or []) + [w["theme"]]
        if try_setup and not c.get("setups"):
            try:
                c["setups"] = buy_setup(c, q, hm, {}, sector_up=(c.get("theme") in theme_up))
            except Exception:
                c["setups"] = []
        seen.add(code)
        pool.append((entry_score(c), c, c.get("theme") or th or ""))

    for _sc, c, th in rec:
        _add(c, th)
    days = sorted((st.get("rec_picks") or {}).keys())[-2:]
    for d in days:
        for x in (st.get("rec_picks") or {}).get(d) or []:
            code = str(x.get("code") or "")
            if len(code) != 6 or not code.isdigit() or code in seen:
                continue
            base = dict(cmap.get(code) or {})
            base.update({"code": code, "name": x.get("name") or base.get("name") or "",
                         "main": base.get("main") or float(x.get("main") or 0) * 1e8,
                         "theme": x.get("theme") or base.get("theme") or "",
                         "themes": list(base.get("themes") or ([x["theme"]] if x.get("theme") else [])),
                         "strength": base.get("strength") or 60, "rank": base.get("rank") or 9,
                         "layer": base.get("layer") or "", "layer_order": base.get("layer_order"),
                         "theme_rank": base.get("theme_rank") or 99,
                         "theme_rank_std": base.get("theme_rank_std") or 99,
                         "boards": base.get("boards") or 0, "setups": list(base.get("setups") or [])})
            _add(base, base["theme"])
    # 六式买点只加分不设门槛：全部主线可买候选（含未命中买点的原「备选」票）统一入池，
    # 按同一质量评分参与机会 TOP5 / 板块 5 排 / 热点方向★标注，不强行补 setups
    for c in (cands or []):
        _add(dict(c), c.get("theme") or "", try_setup=False)
    pool.sort(key=lambda x: rec_key(x[0], x[1]))
    return pool


def write_display_top(st, snap, rec, dt, cands=None, star_day=None):
    """机会 TOP1-5 + 主线方向 TOP4（每方向 5 排）：统一纯市场可买标准（不受模拟盘持仓/已买影响）。
    rec 已由 display_pool 合并全部守 display_buyable 底线的主线候选；六式买点只作评分加分，
    不再区分「买点票/备选票」，各方向固定 5 排，不足留占位，不凑涨停/高位票。
    全池机会前 5 票写入 orank（1–5），前端在主线行内用橙色编号标注、普通排名灰色编号。
    展示票同步写入 top_stars（热点方向模块★数据源）。
    时间直接取所用快照的 u（与页面顶部快照时间一致：非交易时段为最新一次刷新，
    交易日 08:00–16:00 内即该窗口最后一份快照），快照缺 u 时才回退当前运行时间。"""
    _t = str(snap.get("u") or "")
    if not re.match(r"^\d\d-\d\d \d\d:\d\d$", _t):
        _t = dt.strftime("%m-%d %H:%M")
    op_rank = {c["code"]: i + 1 for i, (_sc, c, _th) in enumerate(rec[:5])}
    st["top3"] = {"t": _t, "items": [
        {"code": c["code"], "name": c["name"], "theme": th,
         "price": round(c["q"]["price"], 2), "chg": round(c["q"]["chg"], 2),
         "main": round((c.get("main") or 0) / 1e8, 2),
         "score": round(sc, 1), "setup": "/".join(confirmed_setups(c)),
         "hot": int(c.get("hot") or 0), "orank": op_rank.get(c["code"], 0),
         "reason": pick_reason(c) + " · 评分%.1f/100" % sc} for sc, c, th in rec[:5]]}
    tgroups = []
    stars = {}
    for it in st["top3"]["items"]:
        stars[it["code"]] = {"code": it["code"], "name": it["name"], "t": _t}
    for t in (snap.get("th") or [])[:4]:
        tname, tsv = str(t[0] or ""), int(t[1] or 0)
        rows = [(sc, c) for sc, c, _th in rec if tname in (c.get("themes") or [])]
        rows.sort(key=lambda x: rec_key(x[0], x[1]))
        items = []
        for sc, c in rows[:5]:
            it = {"code": c["code"], "name": c["name"],
                  "price": round(c["q"]["price"], 2), "chg": round(c["q"]["chg"], 2),
                  "score": round(sc, 1), "setup": "/".join(confirmed_setups(c)),
                  "hot": int(c.get("hot") or 0), "orank": op_rank.get(c["code"], 0),
                  "reason": pick_reason(c) + " · 评分%.1f/100" % sc}
            items.append(it)
            stars[it["code"]] = {"code": it["code"], "name": it["name"], "t": _t}
        tgroups.append({"theme": tname, "strength": tsv, "items": items})
    st["theme_top3"] = {"t": _t, "items": tgroups}
    _sd = str(star_day or "")
    if not re.match(r"^\d{8}$", _sd):
        _m = re.match(r"^(\d\d)-(\d\d)$", str(snap.get("td") or ""))
        if _m:
            yy = dt.year - 1 if (int(_m.group(1)), int(_m.group(2))) > (dt.month, dt.day) else dt.year
            _sd = "%04d%s%s" % (yy, _m.group(1), _m.group(2))
        else:
            _sd = dt.strftime("%Y%m%d")
    ts_map = st.get("top_stars")
    if not isinstance(ts_map, dict):
        ts_map = {}
    ts_map[_sd] = list(stars.values())
    st["top_stars"] = dict(sorted(ts_map.items())[-30:])


def watch_sell_signal(q):
    """观察票的游资卖点（分时结构走坏）。"""
    px = q.get("price") or 0
    prev = q.get("prev") or 0
    vwap = q.get("vwap") or 0
    hi = q.get("high") or px
    lu = q.get("limit_up") or 0
    op = q.get("open") or 0
    ochg = (op / prev - 1) * 100 if prev and op else 0
    if lu and hi >= lu * 0.999 and px < lu * 0.985:
        return "炸板未回封"
    if ochg >= 0.5 and op and px < op * 0.997:
        return "高开低走破开盘价"
    if hi and (hi - px) / hi * 100 >= 3.0 and vwap and px < vwap * 0.998:
        return "冲高回落跌破均价"
    return ""


def watch_weak_reason(q):
    """买点失效/破位走弱原因。"""
    px, vwap = q.get("price") or 0, q.get("vwap") or 0
    hi = q.get("high") or px
    if vwap and px < vwap * 0.995:
        return "跌破分时均价"
    if hi and (hi - px) / hi * 100 > 3.0:
        return "日内回撤%.1f%%" % ((hi - px) / hi * 100)
    if (q.get("chg") or 0) < 0.8:
        return "涨幅回落至%+.2f%%" % (q.get("chg") or 0)
    return "买点结构走弱"


def op_prompt_alert(st, dt, today, code, name, theme, q, setups, src="游资买点", first_txt=None,
                    zb=False):
    """机会/游资买点留痕：不限时间、不限条数；首次命中、涨跌幅明显变化仍符合买点、
    破位走弱不再满足买点、或出现游资卖点时才追加，避免每轮同质刷屏。
    zb 为该票当日曾炸板标记：保存在状态里，后续同票买点提示也带「当日曾炸板」标注。"""
    op = st.setdefault("op_prompt", {})
    if op.get("_d") != today:
        op.clear()
    op["_d"] = today
    prev = op.get(code)
    zb_flag = bool(zb or (prev or {}).get("zb"))
    chg = round(q.get("chg") or 0, 2)
    px = round(q.get("price") or 0, 2)
    su = "/".join(setups or [])
    before = (prev or {}).get("setup") or ""
    sell = watch_sell_signal(minute_sell_quote(code, q, hhmm(dt), today) or q)   # 卖点分钟回放，不可用降级原快照
    weak = "" if su else watch_weak_reason(q)
    if prev is None:
        if not su:
            return
        txt = first_txt or ("%s：%s(%s) %s·%s %+.2f%%" % (src, name, code, su, theme or "--", chg))
        state = "buy"
    else:
        pchg = float(prev.get("chg") or 0)
        dchg = chg - pchg
        pstate = prev.get("state") or "buy"
        if sell and pstate != "sell":
            txt = "游资卖点：%s(%s) %s，现价%.2f(%+.2f%%)" % (name, code, sell, px, chg)
            state = "sell"
        elif (not su or weak) and pstate != "weak":
            txt = "买点失效：%s(%s) %s，涨幅%+.2f%%→%+.2f%%" % (
                name, code, weak or "不再满足买点", pchg, chg)
            state = "weak"
        elif su and pstate in ("weak", "sell") and abs(dchg) >= SETUP_CHG_STEP:
            txt = "买点恢复：%s(%s) %s %+.2f%%→%+.2f%%" % (name, code, su, pchg, chg)
            state = "buy"
        elif su and abs(dchg) >= SETUP_CHG_STEP:
            nsu = len([x for x in su.split("/") if x])
            osu = len([x for x in before.split("/") if x])
            if nsu > osu:
                txt = "买点升级：%s(%s) %s→%s %+.2f%%→%+.2f%%" % (
                    name, code, before or "无", su, pchg, chg)
            else:
                txt = "机会变化：%s %s(%s) %s·%s %+.2f%%→%+.2f%%" % (
                    src, name, code, su, theme or "--", pchg, chg)
            state = "buy"
        else:
            return
    if txt and state == "buy" and "尾盘突袭" in su:
        _tn = tail_note(minute_tail_stats(code, today, hhmm(dt)))
        if _tn:
            txt += "；" + _tn
    if txt and state == "buy" and zb_flag and "曾炸板" not in txt:
        txt += "（当日曾炸板）"
    push_alert(st, dt, "机会", txt, "op:" + code)
    op[code] = {"d": today, "chg": chg, "price": px, "setup": su, "state": state,
                "name": name, "theme": theme or "", "t": dt.strftime("%H:%M"),
                "zb": 1 if zb_flag else 0}
    if len([k for k in op if not k.startswith("_")]) > OP_PROMPT_MAX:
        for kk in list(op):
            if not kk.startswith("_") and kk != code:
                del op[kk]
                if len([k for k in op if not k.startswith("_")]) <= OP_PROMPT_MAX:
                    break


def flush_op_prompts(st, dt, today, hm, quotes, cands, q_today=None, q_hm=None):
    """机会/游资买点统一提示出口：首次或明显变化/失效/卖点时才留痕；提示活动窗口外直接跳过。
    q_today/q_hm 为非交易日行情所属交易日/时间，保证收盘行情能通过新鲜度校验。"""
    if not in_trade_window(dt):
        return
    if not cands and not st.get("op_prompt"):
        return
    if USE_MINUTE_POS and (q_today is None or q_today == today):
        # 观察票卖点回放/异动提示只需分时（不抓均量）：预取候选 + 仍处买点状态、待复查卖点的历史提示票
        _mc = [x[0] for x in cands]
        for _code, _pv in (st.get("op_prompt") or {}).items():
            if _code.startswith("_") or _pv.get("state") in ("weak", "sell"):
                continue
            _q = quotes.get(_code)
            if _q and quote_time_ok(_q.get("time"), today, hm):
                _mc.append(_code)
        if _mc:
            prefetch_minutes(_mc, today, st, need_vol=False)
    seen = set()
    cands.sort(key=lambda x: -len(x[4] or []))
    for item in cands:
        code, name, theme, q, setups, src, first_txt = item[:7]
        zb = bool(item[7]) if len(item) > 7 else False
        if code in seen:
            continue
        seen.add(code)
        op_prompt_alert(st, dt, today, code, name, theme, q, setups, src, first_txt, zb=zb)
    # 本轮不再符合买点但此前提示过的票：检查破位走弱 / 游资卖点
    for code, pv in list((st.get("op_prompt") or {}).items()):
        if code.startswith("_") or code in seen or pv.get("state") in ("weak", "sell"):
            continue
        q = quotes.get(code)
        if not q or not quote_time_ok(q.get("time"), q_today or today, q_hm if q_hm is not None else hm):
            continue
        op_prompt_alert(st, dt, today, code, pv.get("name") or code, pv.get("theme") or "--", q, [],
                        "游资买点", zb=bool(pv.get("zb")))
    # 观察票分钟异动（仅仍处于有效买点状态的提示票；持仓票由持仓循环单独提示，避免重复）
    if USE_MINUTE_ALERT and (q_today is None or q_today == today):
        held = {p.get("code") for p in (st.get("positions") or [])}
        for code, pv in list((st.get("op_prompt") or {}).items()):
            if code.startswith("_") or code in held or pv.get("state") != "buy":
                continue
            q = quotes.get(code)
            if not q or not quote_time_ok(q.get("time"), today, hm):
                continue
            minute_anomaly_notify(st, dt, code, pv.get("name") or code, q, hm, today,
                                  kind="观察", prefix="观察异动", watch_cap=True)


def entry_reason(c, reg):
    q, main = c["q"], c["main"] / 1e8
    return ("游资买点[%s]；%s主线(强度%d/%d涨停)%s层第%d位，竞价开%+.2f%%、现价%+.2f%%站上均价、量比%.1f、主力净入%+.2f亿，"
            "日内回撤%.1f%%，%s，%s顺势开仓" % (
                "/".join(c.get("setups") or []) or "无",
                "/".join(c["themes"][:2]), c["strength"], c["theme_limits"], c["layer"],
                c["theme_rank"], q.get("open_chg") or 0, q["chg"], q.get("vol_ratio") or 0, main,
                (q["high"] - q["price"]) / q["high"] * 100 if q["high"] else 0,
                "首板" if c["boards"] <= 1 else "%d板" % c["boards"],
                reg["name"]) + ("；当日曾炸板，自动仓位减半" if c.get("zb") else "")
            + ("；" + tail_note(c["tail"]) if c.get("tail") else ""))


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
        "src": p.get("src") or "main", "setups": list(p.get("setups") or []),
        "open_regime": p.get("open_regime") or "", "open_strength": p.get("open_strength") or 0,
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


def _queue_close_sell(st, p, shares, reason, sl, dt, today, half=False):
    """14:57–15:00 收盘集合竞价：只登记卖单（按跌停价申报保证价格优先），15:00 按收盘价结算。"""
    shares = min(int(shares), int(p.get("shares") or 0))
    if shares <= 0:
        return
    orders = st.setdefault("close_orders", [])
    for o in orders:
        if o.get("date") == today and o.get("side") == "sell" and o.get("code") == p["code"] \
                and o.get("status") == "pending":
            return                                   # 同一只已申报，不重复挂
    orders.append({
        "date": today, "side": "sell", "code": p["code"], "name": p.get("name"),
        "shares": shares, "reason": reason, "sl": bool(sl), "half": bool(half),
        "at": dt.strftime("%H:%M:%S"), "status": "pending",
    })


def manage_position(st, p, q, ctx):
    """返回本次触发的动作列表（空 = 持有）。ctx 提供 hm/themes_now/funds/today/dt。
    close_auc=True（14:57–15:00）时只登记收盘集合竞价申报，不按虚拟价成交。"""
    dt, today, hm = ctx["dt"], ctx["today"], ctx["hm"]
    close_auc = bool(ctx.get("close_auc"))
    cost = p["open_price"]
    price = q["price"]
    sp = float(p.get("stop_pct") or stop_pct_for(p.get("code")))
    sl = -sp
    # 跌停排队未成交（收盘竞价封死跌停保留持仓）→ 次日开盘卖出加额外滑点（2×SLIP），9:35 后恢复正常
    extra_slip = float(p.get("queue_slip") or 0) if hm <= 935 else 0.0
    # 盘后固定价格交易/15:00 收盘后按收盘价成交，无滑点
    sell_px = price if (ctx.get("after_hours") or hm >= 1500) else price * (1 - SLIP - extra_slip)
    if price > float(p.get("high") or cost):
        p["high"], p["high_hm"], p["high_d"] = price, hm, today
        # high_hm/high_d：最高价出现时刻与日期（高位停滞只按当日最高时点算）
    high = float(p.get("high") or cost)
    ret = price / cost - 1
    peak = high / cost - 1
    pp = profit_params(sp, p.get("half_r"))
    # 当日分时结构跟踪：优先用当日分钟线逐分钟重建（精确到分钟，与回测同口径）；
    # 分时不可用/关闭时沿用旧的跨轮快照近似（当日首轮只建跟踪不触发，避免单点快照误判）
    _ms = minute_sell_state(p, q, hm, today)
    tracked = "d_low" in p
    prev_rb = p.get("reb_high") or 0
    last_px = p.get("last_px")
    if _ms is not None:
        jq, jpx, jlast = _ms[0], _ms[0]["price"], _ms[1]          # 分钟回放重建的判定快照
        tracked, prev_rb = True, p.get("reb_high") or 0
    else:
        if p.get("d_day") != today:
            # 跨日重置：当日分时结构只属于当天，避免沿用昨日高低点
            for _k in ("d_high", "d_low", "reb_high", "rebounded", "last_px"):
                p.pop(_k, None)
            p["d_day"] = today
            tracked, prev_rb, last_px = False, 0, None
        if not tracked:
            p["d_high"], p["d_low"] = q.get("high") or price, q.get("low") or price
        else:
            if (q.get("high") or 0) > (p.get("d_high") or 0):
                p["d_high"], p["reb_high"] = q["high"], None
            if q.get("low") and q["low"] < (p.get("d_low") or q["low"]):
                p["d_low"] = q["low"]
            if p.get("d_high") and price < p["d_high"] * 0.998:
                if not p.get("reb_high") or price > p["reb_high"]:
                    p["reb_high"] = price
            if p.get("d_low") and price > p["d_low"] * 1.01:
                p["rebounded"] = 1
        jq, jpx, jlast = q, price, last_px
    qop, qprev = q.get("open") or 0, q.get("prev") or 0
    ochg = (qop / qprev - 1) * 100 if (qop > 0 and qprev > 0) else 0

    def _exit(shares, px, reason, sl_flag=False, act="", half=False):
        if close_auc:
            _queue_close_sell(st, p, shares, reason, sl_flag, dt, today, half=half)
            push_alert(st, dt, "持仓",
                       "竞价卖出申报 %s：%s %d股" % (p.get("name") or p["code"], reason, shares),
                       "auc_sell_" + str(p["code"]))
            return "收盘竞价申报"
        rec = _sell(st, p, shares, px, reason, today, dt, sl=sl_flag, extra={"chg": q["chg"]})
        if rec:
            # 卖出留痕到「盘中研判 / 机会提示」记录框（止损/游资卖点/止盈/移动止盈都进记录）
            push_alert(st, dt, "持仓" if sl_flag else "成交",
                       "卖出 %s：%s %.2f×%d 盈亏%+.0f(%+.1f%%)%s" % (
                           p.get("name") or p["code"], reason, px, int(rec.get("shares") or shares),
                           float(rec.get("pnl") or 0), float(rec.get("pnl_pct") or 0),
                           (" [%s]" % "/".join(p.get("setups") or [])) if p.get("setups") else ""),
                       "sell_%s_%d" % (p.get("code"), hm))
        return act

    limit_dn = q.get("limit_down") or (q["prev"] * (0.8 if str(p.get("code", "")).startswith("30") else 0.9))
    at_limit_down = limit_dn > 0 and price <= limit_dn * 1.001

    def _stop(px, reason, act, sl_flag=True):
        """止损/保本/移动止盈离场：跌停封死只能排队，否则立即执行（收盘竞价窗口只登记申报）。"""
        p["armed"] = True
        if at_limit_down:
            return ["跌停排队"]
        return [_exit(p["shares"], px, reason, sl_flag=sl_flag, act=act)]

    # 1) 低开破止损（竞价/开盘价直接判）；跌停封死只能挂单排队
    if q["open"] > 0 and q["open"] / cost - 1 <= sl:
        fill = q["open"] if hm <= 930 else sell_px   # 仅 9:30 开盘首分钟可按开盘价离场，之后按现价，避免回填开盘价偏差
        if hm <= 930 and extra_slip:
            fill = round(q["open"] * (1 - extra_slip), 2)   # 前日收盘跌停排队未成交 → 次日开盘再加滑点
            p.pop("queue_slip", None)
        return _stop(fill, "低开跌破 -%.1f%% 止损线，开盘离场" % (sp * 100), "低开止损")
    # 2) 已触发止损 → 无条件离场（跌停时继续尝试）
    if p.get("armed"):
        return _stop(sell_px, "止损已触发，执行离场", "止损离场")
    # 3) 初始硬止损（-R）
    if ret <= sl:
        return _stop(sell_px, "跌破 -%.1f%% 初始止损线，纪律离场" % (sp * 100), "硬止损")
    # 4) 结构止损：跌破开仓日低点（缓冲 0.3R：主板 1.5%、20cm 2.25%）
    if p.get("open_low") and price <= p["open_low"] * (1 - 0.3 * sp) and price < cost:
        return _stop(sell_px, "跌破开仓日低点，承接失效止损", "结构止损")
    # 4.5) 游资六式卖点（分时结构走坏；分钟回放成功时 jpx/jq/jlast 为分钟重建状态，否则为实时快照）
    if tracked:
        lu = jq.get("limit_up") or 0
        if lu and (jq.get("high") or 0) >= lu * 0.999 and jpx < lu * 0.985 \
                and (jlast is None or jpx < jlast):
            return [_exit(p["shares"], sell_px, "涨停打开（炸板）未回封，按游资卖点离场", act="炸板离场")]
        if ochg >= 0.5 and qop and jpx < qop * 0.997 and (jlast is None or jpx < jlast):
            return [_exit(p["shares"], sell_px,
                          "高开低走（高开%+.2f%%）跌破开盘价未站回，离场" % ochg, act="高开低走")]
        dh, rb = p.get("d_high") or 0, prev_rb
        if dh and rb and rb < dh * 0.997 and jpx < rb * 0.994 and jpx < dh * 0.992 \
                and (jlast is None or jpx <= jlast):
            return [_exit(p["shares"], sell_px,
                          "冲高回落（前高%.2f、二次上冲仅%.2f未过前高）拐头向下，离场" % (dh, rb),
                          act="冲高回落")]
        dl = p.get("d_low") or 0
        if dl and int(p.get("rebounded") or 0) >= 1 and jpx <= dl * 1.002 \
                and (jlast is None or jpx < jlast):
            return [_exit(p["shares"], sell_px, "跌破前低（%.2f）反抽受压，离场" % dl, act="跌破前低")]
    # 5) 保本 / 移动止盈（止损线随浮盈上移，只上不下；不等到 +4% 才管）
    estop, etag = effective_stop(cost, high, sp)
    if estop > cost * (1 - sp) + 0.005 and price <= estop:
        return _stop(sell_px,
                     "%s：最高浮盈%+.1f%%，回落至 %.2f 触及上移止损线 %.2f，离场锁定" % (
                         etag, peak * 100, price, estop), etag, sl_flag=False)
    # 5.5) 游资卖点：板块在涨它却跌（掉队）/ 所属板块退潮 / 昨日涨停今日未转强
    vwap = jq.get("vwap") or 0
    th_chg = ctx.get("theme_chg")
    theme = p.get("theme")
    if th_chg is not None:
        tc = th_chg.get(theme)
        if theme and theme not in ctx["themes_now"] and tc is not None and tc < -0.5 \
                and vwap and jpx < vwap * 0.998 and (jlast is None or jpx < jlast):
            return [_exit(p["shares"], sell_px,
                          "所属板块「%s」退潮（%+.2f%%）且跌破均价，离场" % (theme, tc), act="板块退潮")]
        if theme in ctx["themes_now"] and tc is not None and tc > 0.5 \
                and (jq.get("chg") or 0) < -0.5 and vwap and jpx < vwap * 0.998 \
                and (jlast is None or jpx < jlast):
            return [_exit(p["shares"], sell_px,
                          "板块「%s」上涨（%+.2f%%）个股掉队（%+.2f%%），离场" % (theme, tc, jq.get("chg") or 0),
                          act="板块掉队")]
    zt_prev = ctx.get("zt_prev")
    if zt_prev and p["code"] in zt_prev and (jq.get("chg") or 0) < 0 and vwap and jpx < vwap * 0.998 \
            and qop and jpx < qop:
        return [_exit(p["shares"], sell_px,
                      "昨日涨停今日未能转强（%+.2f%%）且跌破均价，离场" % (jq.get("chg") or 0), act="昨日涨停转弱")]
    # 6) 获利后的走弱信号（统一以 +1.5R 为门槛，避免在 0.5R 就把强势票卖飞）
    #    a 跌破分时均价  b 高位停滞 45 分钟未创新高且回落
    vwap = jq.get("vwap") or 0
    if peak >= pp["half_at"] and ret > 0 and vwap and jpx < vwap * 0.998:
        return [_exit(p["shares"], sell_px,
                      "获利后跌破分时均价（%.3f），承接走弱止盈" % vwap, act="破均价止盈")]
    hh = p.get("high_hm") if p.get("high_d") == today else None
    if peak >= pp["half_at"] and hh and price < high * 0.99 and _hm_min(hm) - _hm_min(hh) >= STAGNANT_MIN:
        return [_exit(p["shares"], sell_px,
                      "高位停滞%d分钟未创新高且回落，止盈离场" % (_hm_min(hm) - _hm_min(hh)),
                      act="高位停滞止盈")]
    # 7) 趋势线：曾有过 ≥1R 浮盈且已跌破 10 日线 → 趋势结束离场
    ma = (ctx.get("ma10") or {}).get(p["code"])
    if ma and peak >= pp["trail_on"] and ret > 0.005 and price < ma:
        return [_exit(p["shares"], sell_px,
                      "获利后跌破10日线（%.2f）趋势转弱，趋势止盈离场" % ma, act="跌破趋势线止盈")]
    # 8) 到 +1.5R 先卖一半落袋（主板 +7.5%、20cm +11.25%），余仓继续按保本/移动止盈跟踪
    if int(p.get("tp_stage") or 0) == 0 and price >= cost * (1 + pp["half_at"]):
        sh = round100(p["shares"] * 0.5)
        if 100 <= sh < p["shares"]:
            act = _exit(sh, sell_px, "涨到 +%.1f%%（%.1fR）先卖一半落袋，余仓按移动止盈跟踪" % (
                ret * 100, pp["half_at"] / sp if sp else TAKE_HALF_R),
                        act="止盈减半", half=True)
            if not close_auc:
                p["tp_stage"] = 1
            return [act]
    # 9) 主线退潮 + 主力流出
    if p.get("theme") not in ctx["themes_now"] and ret < -0.02 and \
            (ctx["funds"].get(p["code"]) or {}).get("main", 0) < -2e7:
        return [_exit(p["shares"], sell_px, "所属主线退潮且主力大幅流出，主动止损",
                      sl_flag=True, act="主线退潮止损")]
    # 10) 时间止损：持有 3 日仍亏损且未站上 10 日线；满 5 日（14:30 后）仍未达标；站上 10 日线且浮盈可延长到 10 日
    if p.get("hold_days", 0) >= MAX_HOLD_DAYS_LOSS and ret <= 0 and not (ma and price >= ma) and hm >= 1430:
        return [_exit(p["shares"], sell_px,
                      "持有 %d 日仍亏损且未站上 10 日线，时间止损离场" % p["hold_days"],
                      act="时间止损")]
    hold_limit = MAX_HOLD_DAYS
    if ma and price >= ma and ret > 0:
        hold_limit = MAX_HOLD_DAYS_TREND
    if p.get("hold_days", 0) >= hold_limit and hm >= 1430:
        return [_exit(p["shares"], sell_px,
                      "持有满 %d 个交易日未达目标且趋势走平，时间止损离场" % hold_limit,
                      act="时间止损")]
    p["last_px"] = price
    return []


def _settle_close_orders(st, quotes, dt, today, hm):
    """15:00 收盘集合竞价撮合后结算 14:57–15:00 登记的申报：
      · 集合竞价无连续竞价 ±2% 价格笼子：买单按涨停价申报、卖单按跌停价申报，按价格优先参与撮合；
      · 成交价统一为 15:00 撮合出的收盘价（不是 14:57–14:59 的虚拟匹配价），不另加滑点；
      · 仅收盘封死跌停的卖单无对手方（排队未成交），保留持仓次日继续；买单（非涨停票）按收盘价成交。
    返回是否发生变更；未拿到 15:00 后行情时保留 pending 待下一轮。"""
    orders = st.get("close_orders") or []
    # 清理跨日未结算申报
    for o in orders:
        if o.get("status") == "pending" and o.get("date") != today:
            o["status"] = "expired"
    pending = [o for o in orders if o.get("status") == "pending" and o.get("date") == today]
    if not pending or hm < 1500:
        st["close_orders"] = orders[-60:]
        return False
    changed = False
    for o in pending:
        q = quotes.get(o["code"]) or {}
        ts = str(q.get("time") or "")
        if not q or float(q.get("price") or 0) <= 0:
            continue
        if len(ts) != 14 or ts[:8] != today or ts[8:12] < "1500":
            continue                       # 尚未拿到 15:00 撮合后的收盘价，留待下一轮
        close = round(float(q["price"]), 2)
        prev = float(q.get("prev") or close)
        if o["side"] == "buy":
            if len(st["positions"]) >= MAX_POSITIONS + HOT_SLOT_EXTRA:
                o["status"], o["reason"] = "unfilled", "收盘结算时持仓已满（总上限%d只）" % (MAX_POSITIONS + HOT_SLOT_EXTRA)
                changed = True
                continue
            if o.get("src") != "hot" and sum(1 for x in st["positions"]
                                             if (x.get("src") or "main") != "hot") >= MAX_POSITIONS:
                o["status"], o["reason"] = "unfilled", "收盘结算时主线常规仓已满（%d只）" % MAX_POSITIONS
                changed = True
                continue
            limit_up = q.get("limit_up") or (prev * (1.2 if str(o["code"]).startswith("30") else 1.1))
            if limit_up and close >= limit_up * 0.999:
                o["status"], o["reason"] = "unfilled", "收盘涨停封板：涨停价买单集合竞价按时间优先排不到，按未成交处理"
                push_alert(st, dt, "成交",
                           "收盘竞价未成交：%s 收盘封死涨停（%.2f），涨停价买单集合竞价排队排不到，按未成交处理" % (
                               o.get("name") or o["code"], close),
                           "close_auc_limit_buy_" + o["code"])
                changed = True
                continue
            budget = min(float(o.get("budget") or 0), st["cash"] * 0.995)
            shares = round100(budget / close) if close > 0 else 0
            if shares < 100:
                o["status"], o["reason"] = "rejected", "资金不足或不足 100 股"
                changed = True
                continue
            amount = round(shares * close, 2)
            f = fee_buy(amount)
            if amount + f > st["cash"]:
                shares = round100((st["cash"] - f) / close)
                if shares < 100:
                    o["status"], o["reason"] = "rejected", "资金不足"
                    changed = True
                    continue
                amount = round(shares * close, 2)
                f = fee_buy(amount)
            st["cash"] = round(st["cash"] - amount - f, 2)
            code = o["code"]
            rec = {
                "code": code, "name": o["name"], "theme": o.get("theme"),
                "open_date": today, "open_time": dt.strftime("%Y%m%d%H%M%S"),
                "open_price": close, "open_chg": round((close / prev - 1) * 100, 2) if prev else 0,
                "shares": shares, "amount": amount, "fee": f,
                "open_low": q.get("low") or close, "score": o.get("score") or 0,
                "logic": o.get("logic") or "", "hold_days": 0,
                "setups": list(o.get("setups") or []),
                "high": close, "tp_stage": 0, "boards": o.get("boards") or 0,
                "mode": "收盘竞价", "stop_pct": float(o.get("stop_pct") or stop_pct_for(code)),
                "themes": list(o.get("themes") or [o.get("theme")]),
                "src": o.get("src") or "main",
                "open_regime": o.get("regime") or "", "open_strength": o.get("strength") or 0,
                "half_r": o.get("half_r") or TAKE_HALF_R,
            }
            st["positions"].append(rec)
            marks = st.setdefault("marks", {}).setdefault(today, [])
            marks.insert(0, {"code": code, "name": rec["name"], "logic": rec["logic"]})
            st["marks"][today] = marks[:20]
            o["status"], o["fill_price"] = "filled", close
            o["fill_time"] = dt.strftime("%H:%M:%S")
            push_alert(st, dt, "成交",
                       "收盘成交：%s（%s）%.2f 仓位%.1f%%" % (
                           rec["name"], rec.get("theme") or "--", close,
                           amount / max(1.0, st["cash"] + amount) * 100),
                       "close_auc_buy_" + code)
            changed = True
        else:
            p = next((x for x in st["positions"] if x["code"] == o["code"]), None)
            if not p:
                o["status"], o["reason"] = "cancelled", "持仓已不存在"
                changed = True
                continue
            limit_dn = q.get("limit_down") or (prev * (0.8 if str(o["code"]).startswith("30") else 0.9))
            if close <= limit_dn * 1.001:
                o["status"], o["reason"] = "unfilled", "收盘跌停封死，跌停价卖出排队未成交"
                p["queue_slip"] = round(2 * SLIP, 4)      # 次日开盘卖出加额外滑点（跌停排队打开即成交的滑点模型）
                push_alert(st, dt, "持仓",
                           "收盘未成交：%s 跌停封死，持仓顺延" % o["name"],
                           "close_auc_unfilled_" + o["code"])
                changed = True
                continue
            sh = min(int(o.get("shares") or 0), int(p["shares"]))
            rec = _sell(st, p, sh, close, o.get("reason") or "收盘竞价卖出", today, dt,
                        sl=bool(o.get("sl")),
                        extra={"chg": round((close / prev - 1) * 100, 2) if prev else None})
            if rec:
                if o.get("half") and p in st["positions"]:
                    p["tp_stage"] = 1
                if o.get("sl"):
                    st.setdefault("cool", {})[o["code"]] = today
                o["status"], o["fill_price"] = "filled", close
                o["fill_time"] = dt.strftime("%H:%M:%S")
                push_alert(st, dt, "成交",
                           "收盘卖出：%s %.2f×%d（%s）" % (
                               o["name"], close, sh, o.get("reason") or ""),
                           "close_auc_sell_" + o["code"])
                changed = True
    st["close_orders"] = orders[-60:]
    return changed


def _auction_confirm_sells(st, quotes, dt, today):
    """9:25 实际开盘价确认：竞价虚拟价触发的止损锁定（armed）在开盘价回到止损线上方时撤销，
    避免 9:20–9:24 虚拟撮合价把隔夜持仓误杀；开盘价仍跌破 -R 的由 9:30 低开止损分支正常离场。"""
    changed = False
    for p in st.get("positions") or []:
        if not p.get("auction_sell_alert") or not p.get("armed") or p.get("auction_checked") == today:
            continue
        q = quotes.get(p["code"])
        if not q or float(q.get("open") or 0) <= 0:
            continue
        sp = float(p.get("stop_pct") or stop_pct_for(p.get("code")))
        op = float(q["open"])
        p["auction_checked"] = today
        if op > p["open_price"] * (1 - sp):
            p["armed"] = False
            p["auction_sell_alert"] = False
            push_alert(st, dt, "隔夜止损",
                       "竞价确认：%s 开盘 %.2f 回到止损线上方，撤销竞价止损锁定" % (p["name"], op),
                       "auction_sell_cancel_" + p["code"])
            changed = True
    return changed


def _agg_trades(rows):
    """闭环统计：笔数/胜率/盈亏比/盈亏总额。"""
    n = len(rows)
    if not n:
        return {"n": 0, "win": 0, "win_rate": 0.0, "total_pnl": 0.0, "avg_pnl": 0.0,
                "avg_win": 0.0, "avg_loss": 0.0, "pl_ratio": None, "profit_factor": None}
    wins = [float(r.get("pnl") or 0) for r in rows if float(r.get("pnl") or 0) > 0]
    losses = [float(r.get("pnl") or 0) for r in rows if float(r.get("pnl") or 0) <= 0]
    avg_win = sum(wins) / len(wins) if wins else 0.0
    avg_loss = sum(losses) / len(losses) if losses else 0.0
    return {
        "n": n, "win": len(wins), "win_rate": round(len(wins) / n * 100, 1),
        "total_pnl": round(sum(float(r.get("pnl") or 0) for r in rows), 2),
        "avg_pnl": round(sum(float(r.get("pnl") or 0) for r in rows) / n, 2),
        "avg_win": round(avg_win, 2), "avg_loss": round(avg_loss, 2),
        "pl_ratio": round(avg_win / abs(avg_loss), 2) if avg_loss < 0 else None,
        "profit_factor": round(sum(wins) / abs(sum(losses)), 2) if losses and sum(losses) < 0 else None,
    }


def build_review_stats(st, dt=None):
    """复盘闭环统计（按买点类型/来源/开仓情绪档位）：胜率、盈亏比、盈亏总额 + 权益曲线最大回撤。
    写入 st["review_stats"]，供前端展示与后续参数校准（风险档位/买点门槛用实盘闭环数据检验）。"""
    closed = [c for c in (st.get("closed") or []) if c.get("pnl") is not None]
    by_setup, by_src, by_regime = {}, {}, {}
    for c in closed:
        setups = c.get("setups") or []
        if isinstance(setups, str):
            setups = [s for s in setups.split("/") if s]
        for s in (setups or ["无买点(旧)"]):
            by_setup.setdefault(s, []).append(c)
        src = c.get("src") or "main"
        by_src.setdefault("热榜游资" if src == "hot" else "主线常规", []).append(c)
        reg = c.get("open_regime") or "未知"
        by_regime.setdefault(reg, []).append(c)
    eq = [float(d.get("equity") or 0) for d in (st.get("daily") or []) if d.get("equity")]
    mdd, pk = 0.0, 0.0
    for v in eq:
        pk = max(pk, v)
        if pk > 0:
            mdd = max(mdd, (pk - v) / pk * 100)
    return {
        "t": dt.strftime("%Y-%m-%d %H:%M") if dt else "",
        "n": len(closed), "overall": _agg_trades(closed),
        "by_setup": {k: _agg_trades(v) for k, v in sorted(by_setup.items(), key=lambda kv: -len(kv[1]))},
        "by_src": {k: _agg_trades(v) for k, v in by_src.items()},
        "by_regime": {k: _agg_trades(v) for k, v in by_regime.items()},
        "max_dd_pct": round(mdd, 2),
    }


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


def stop_pct_for(code, price=None):
    """硬止损距离 R：优先 ATR(14) 动态值（1.2×ATR/价格，主板 4%–9%、20cm 5%–12%）；
    price 未提供或日K不足时回退固定值（主板 5%、创业板 7.5%），与单笔风险反推仓位口径一致。"""
    if price:
        sp = atr_stop_pct(code, price)
        if sp:
            return sp
    return 0.05 if str(code)[:2] in ("60", "00") else 0.075


def order_budget(equity, code, room=None, scale=1.0, stop_pct=None, risk=None, max_pct=None):
    """单笔预算 = 单笔风险额 ÷ 止损距离（默认 1.5%：主板 30%、20cm 20%；热榜游资买点按 HOT_RISK_TIERS
    给 1.8%/2.2%/2.5%），再乘降杠杆系数、受单票上限（默认 50%，热榜 40%）与剩余额度约束。"""
    if stop_pct is None:
        stop_pct = stop_pct_for(code)
    risk = RISK_PER_TRADE if risk is None else risk
    cap_pct = MAX_POS_PCT if max_pct is None else min(MAX_POS_PCT, max_pct)
    b = min(equity * risk * scale / stop_pct, equity * cap_pct)
    if room is not None:
        b = min(b, room)
    return max(0.0, b)


# ---------------- 开盘集合竞价（9:15–9:25）打板 ----------------

# ---------------- 竞价弱转强（隔日超预期，v3） ----------------
def weak_pool(archive, prev_key):
    """昨日弱档池（供次日竞价「超预期」比较，约 50–120 只）：
      A 炸板弱：昨日封板后炸开（东财炸板池，按昨日日期取）
      B 断板弱：前日连板（lbc≥2）→ 昨日断板（不在昨日涨停池）
      D 跌停弱：昨日跌停（东财跌停池）
    返回 {code: {"kind": "炸板"|"断板"|"跌停", "e0": float, "name": str}}。
    C 类「高开低走」需全市场昨日日K，成本高，暂不做。"""
    out = {}
    prev = archive.get(prev_key) or {}
    if not prev:
        return out
    zt_prev = set(str(c) for c in (prev.get("zt_codes") or []))
    try:
        _tc, zbs = fm.em_pool("getTopicZBPool", "fbt:asc", prev_key)
    except Exception:
        zbs = []
    for c in zbs or []:
        c = str(c)
        if re.match(r"^(60|00|30)\d{4}$", c):
            out[c] = {"kind": "炸板", "e0": WEAK_E0["炸板"], "name": ""}
    # 断板：归档前一日连板名单 − 昨日涨停池（昨天重新涨停的不叫断板）
    days = sorted(k for k in archive if len(k) == 8 and k.isdigit())
    if prev_key in days:
        i = days.index(prev_key)
        if i > 0:
            for row in ((archive.get(days[i - 1]) or {}).get("hn") or []):
                if len(row) > 2 and re.match(r"^\d{6}$", str(row[1])) and int(row[2] or 0) >= 2:
                    c = str(row[1])
                    if c not in zt_prev and c not in out:
                        out[c] = {"kind": "断板", "e0": WEAK_E0["断板"], "name": str(row[0] or "")}
    try:
        _tc, dts = fm.em_pool("getTopicDTPool", "fund:asc", prev_key)
    except Exception:
        dts = []
    for c in dts or []:
        c = str(c)
        if re.match(r"^(60|00|30)\d{4}$", c) and c not in out:
            out[c] = {"kind": "跌停", "e0": WEAK_E0["跌停"], "name": ""}
    return out


def weak_step(st, wp, quotes, dt, today, hm):
    """竞价弱转强 v3（只提示不下单；样本 <60 交易日，阈值参数化待回测校准）：
      9:20–9:25 竞价超预期（g − e0 ≥ 2.5pp、−1%≤g≤7%、竞价额达标）→ state=cand
      9:25–9:30 竞价定格：记 auc_px；较首次观测回落 >0.5pp 判「假强」→ invalid
      9:30–9:42 承接确认：不破开盘价、站上 VWAP、自高点回撤 ≤1.5%、累计成交额 ≥1500 万、追高 ≤+5% → t1
      >9:42 未确认 → expired（当日不再评）
    状态：st["weak_track"][today][code] = {name, kind, e0, g, excess, amt, state, t, auc_px, ...}"""
    changed = False
    tr = st.setdefault("weak_track", {}).setdefault(today, {})
    if not wp or not (WEAK_AUC_FROM <= hm <= WEAK_CONFIRM_TO + 8):
        return False
    if WEAK_AUC_FROM <= hm < WEAK_AUC_TO:
        for code, meta in wp.items():
            q = quotes.get(code)
            if not q or q["price"] <= 0 or (q.get("volume") or 0) <= 0:
                continue
            if not quote_time_ok(q.get("time"), today, hm):
                continue
            g = round((q["price"] / q["prev"] - 1) * 100, 2)
            rec = tr.get(code)
            if rec is None:
                rec = {"code": code, "name": q.get("name") or meta.get("name") or code,
                       "kind": meta["kind"], "e0": meta["e0"], "state": "watch",
                       "g_first": g, "t": ""}
                tr[code] = rec
            rec["g"] = g
            rec["excess"] = round(g - meta["e0"], 2)
            rec["amt"] = round(q.get("amount") or 0, 0)
            if rec["state"] != "watch":
                continue
            lu = q.get("limit_up") or q["prev"] * (1.2 if code.startswith("30") else 1.1)
            if q["price"] >= lu * 0.999:          # 竞价一字/涨停价：排不到，不入样本
                rec["state"] = "skip_limit"
                continue
            if rec["excess"] < WEAK_MIN_EXCESS or not (WEAK_MIN_G <= g <= WEAK_MAX_G):
                continue
            if (q.get("amount") or 0) < WEAK_AUC_AMT:
                continue
            rec["state"] = "cand"
            rec["t"] = dt.strftime("%H:%M:%S")
            changed = True
            push_alert(st, dt, "竞价弱转强",
                       "%s 竞价弱转强候选：%s（%s·%s弱，预期%+.1f%%）竞价%+.2f%%，超预期 %+.1fpp，竞价额%.0f万；"
                       "9:30 后看承接（不破开盘价 + 站上均价）才确认" % (
                           rec["t"], rec["name"], code, meta["kind"], meta["e0"], g, rec["excess"], rec["amt"]),
                       "weak_cand_" + code)
    elif 925 <= hm < WEAK_CONFIRM_FROM:
        for code, rec in tr.items():
            if rec.get("state") != "cand":
                continue
            q = quotes.get(code)
            if q and q["price"] > 0 and quote_time_ok(q.get("time"), today, hm):
                rec["auc_px"] = q["price"]
                rec["auc_chg"] = round((q["price"] / q["prev"] - 1) * 100, 2)
                # 9:20 不可撤单期还在往下走 → 虚挂撤单，判「假强」
                if rec.get("g_first") is not None and rec["auc_chg"] < rec["g_first"] - 0.5:
                    rec["state"] = "invalid"
                    rec["t_invalid"] = dt.strftime("%H:%M:%S")
                    changed = True
                    push_alert(st, dt, "竞价弱转强",
                               "%s 竞价回落失效：%s 9:20 竞价%+.2f%% → 9:25 %+.2f%%，不可撤单期回落 >0.5pp，判假强" % (
                                   rec["t_invalid"], rec["name"], rec["g_first"], rec["auc_chg"]),
                               "weak_invalid_" + code)
    elif WEAK_CONFIRM_FROM <= hm <= WEAK_CONFIRM_TO:
        for code, rec in tr.items():
            if rec.get("state") != "cand":
                continue
            q = quotes.get(code)
            if not q or q["price"] <= 0 or not quote_time_ok(q.get("time"), today, hm):
                continue
            op = q.get("open") or rec.get("auc_px") or 0
            px = q["price"]
            if op <= 0:
                continue
            if px < op * 0.995:                    # 破开盘价：承接失败
                rec["state"] = "invalid"
                rec["t_invalid"] = dt.strftime("%H:%M:%S")
                changed = True
                push_alert(st, dt, "竞价弱转强",
                           "%s 竞价弱转强失效：%s 跌破开盘价 %.2f（现 %.2f），承接失败，当日不再评" % (
                               rec["t_invalid"], rec["name"], op, px), "weak_invalid_" + code)
                continue
            if hm < 932:                           # 开盘满 2 分钟才确认（首笔噪声）
                continue
            vwap = q.get("vwap") or 0
            hi = q.get("high") or px
            pull = (hi - px) / hi * 100 if hi > 0 else 0
            lu = q.get("limit_up") or q["prev"] * (1.2 if code.startswith("30") else 1.1)
            auc_px = rec.get("auc_px") or op
            ok = (px >= op * 0.995 and (vwap <= 0 or px >= vwap) and pull <= WEAK_T1_PULLBACK
                  and (q.get("amount") or 0) >= WEAK_T1_AMT
                  and px <= auc_px * (1 + WEAK_T1_CHASE / 100.0)
                  and px < lu * 0.999)
            if not ok:
                continue
            rec["state"] = "t1"
            rec["t"] = dt.strftime("%H:%M:%S")
            rec["t1_px"] = px
            changed = True
            push_alert(st, dt, "竞价弱转强",
                       "%s 竞价弱转强 · 承接确认：%s（%s弱）开盘%+.2f%% 现价%.2f（%+.2f%%）站上均价、回撤%.1f%%、"
                       "成交%.0f万；【只提示】样本不足 60 日，暂不自动开仓" % (
                           rec["t"], rec["name"], rec["kind"], (op / q["prev"] - 1) * 100 if q.get("prev") else 0,
                           px, (px / q["prev"] - 1) * 100 if q.get("prev") else 0, pull, q.get("amount") or 0),
                       "weak_t1_" + code)
    elif hm > WEAK_CONFIRM_TO:
        for code, rec in tr.items():
            if rec.get("state") == "cand":
                rec["state"] = "expired"
                changed = True
    return changed


WEAK_TRACK_KEEP = 10          # weak_track 明细只留最近 N 个交易日（防 state 膨胀）；
                              # 验收用的累计统计在 st["weak_cum"]（只增不裁），明细可裁不影响


def weak_tally(st, today):
    """把当日弱转强记录计入累计验收统计 st["weak_cum"]（每日只计一次）。"""
    done = st.setdefault("weak_tally", {})
    if today in done:
        return False
    cum = st.setdefault("weak_cum", {})
    tr = (st.get("weak_track") or {}).get(today) or {}
    n = 0
    for rec in tr.values():
        stt = rec.get("state")
        if stt not in ("cand", "t1", "expired", "invalid"):
            continue
        n += 1
        cum["cand"] = cum.get("cand", 0) + 1
        if rec.get("zt"):
            cum["t0_zt"] = cum.get("t0_zt", 0) + 1
        if stt == "t1":
            cum["t1"] = cum.get("t1", 0) + 1
            if rec.get("zt"):
                cum["t1_zt"] = cum.get("t1_zt", 0) + 1
            if rec.get("day_chg") is not None:
                cum["chg_n"] = cum.get("chg_n", 0) + 1
                cum["chg_sum"] = round(cum.get("chg_sum", 0.0) + float(rec["day_chg"]), 2)
    done[today] = 1 if n else 0
    if n:
        days = sorted(set(cum.get("days") or []) | {today})
        cum["days"] = days[-70:]
    return True


def weak_post_update(st, quotes, dt, today, hm):
    """竞价弱转强 · 盘中/收盘回填（只记录，不提示）：这条线用分时回测做不了
    （腾讯历史分时没有 9:20–9:25 竞价，回测从 9:30 才回放），所以验收靠前向记录：
      · 封板：当日内是否打到涨停（state=cand/t1/expired/invalid 的记录全天跟踪）
      · 收盘：14:50 后记 close_px / day_chg
      · 14:50 起把当日计入 st["weak_cum"]，并把 weak_track 明细裁到最近 WEAK_TRACK_KEEP 天"""
    tr = (st.get("weak_track") or {}).get(today) or {}
    changed = False
    for code, rec in tr.items():
        if rec.get("state") not in ("cand", "t1", "invalid", "expired"):
            continue
        q = quotes.get(code)
        if not q or (q.get("price") or 0) <= 0 or not quote_time_ok(q.get("time"), today, hm):
            continue
        px = q["price"]
        lu = q.get("limit_up") or q["prev"] * (1.2 if code.startswith("30") else 1.1)
        if not rec.get("zt") and px >= lu * 0.999:
            rec["zt"] = 1
            rec["zt_t"] = dt.strftime("%H:%M")
            changed = True
        if hm >= 1450 and rec.get("close_px") is None:
            rec["close_px"] = px
            rec["day_chg"] = round((px / q["prev"] - 1) * 100, 2) if q.get("prev") else None
            changed = True
    if hm >= 1450:
        if weak_tally(st, today):
            st["weak_summary"] = weak_summary(st)
            changed = True
        days = sorted(st.get("weak_track") or {})
        if len(days) > WEAK_TRACK_KEEP:
            for k in days[:-WEAK_TRACK_KEEP]:
                st["weak_track"].pop(k, None)
    return changed


def weak_next_auc(st, quotes, dt, today, hm):
    """竞价弱转强 · 次日竞价溢价回填：昨日 t1 记录在今日 9:25–9:35 记 next_auc（%，
    相对昨日收盘）。要求行情时间 ≥9:25（竞价定格价），记一次即锁并计入 weak_cum。"""
    days = sorted(k for k in (st.get("weak_track") or {}) if k < today)
    if not days:
        return False
    cum = st.setdefault("weak_cum", {})
    changed = False
    for code, rec in (st["weak_track"].get(days[-1]) or {}).items():
        if rec.get("state") != "t1" or rec.get("next_auc") is not None:
            continue
        q = quotes.get(code)
        if not q or (q.get("price") or 0) <= 0 or (q.get("prev") or 0) <= 0:
            continue
        ts = str(q.get("time") or "")
        if len(ts) != 14 or ts[:8] != today or ts[8:12] < "0925":
            continue
        rec["next_auc"] = round((q["price"] / q["prev"] - 1) * 100, 2)
        cum["nauc_n"] = cum.get("nauc_n", 0) + 1
        cum["nauc_sum"] = round(cum.get("nauc_sum", 0.0) + rec["next_auc"], 2)
        changed = True
    if changed:
        st["weak_summary"] = weak_summary(st)
    return changed


def weak_summary(st):
    """竞价弱转强 · 前向验收口径（对照 v3 验收线，读累计 weak_cum）：
      T0 档 = 竞价候选（cand/t1/expired/invalid）当日内封板率
      T1 档 = 承接确认后 t1 的封板率 / 当日收盘涨幅均值 / 次日竞价溢价均值
    样本 <60 交易日只做展示，不用于开仓定档。"""
    cum = st.get("weak_cum") or {}
    if not cum.get("cand"):
        return {}
    n1 = cum.get("t1", 0)
    return {
        "days": len(cum.get("days") or []),
        "cand": cum.get("cand", 0),
        "t0_zt_rate": round(100.0 * cum.get("t0_zt", 0) / cum["cand"], 1),
        "t1": n1,
        "t1_zt_rate": round(100.0 * cum.get("t1_zt", 0) / n1, 1) if n1 else None,
        "t1_day_chg": round(cum["chg_sum"] / cum["chg_n"], 2) if cum.get("chg_n") else None,
        "n_nauc": cum.get("nauc_n", 0),
        "t1_next_auc": round(cum["nauc_sum"] / cum["nauc_n"], 2) if cum.get("nauc_n") else None,
    }


# ---------------- 低位补涨龙（同题材成分内版，只提示） ----------------
_BARS60 = {}


def _bars60(sym):
    """近 60 个交易日日K（前复权，独立缓存，不复用 _fetch_bars 的 20 根短缓存）。"""
    key = (sym, day_key())
    if key in _BARS60:
        return _BARS60[key]
    bars = []
    try:
        r = requests.get("https://proxy.finance.qq.com/ifzqgtimg/appstock/app/newfqkline/get"
                         "?param=%s,day,,,65,qfq" % sym, headers={"User-Agent": fm.UA}, timeout=8)
        node = r.json()["data"][sym]
        today_s = now_bj().strftime("%Y-%m-%d")
        for x in (node.get("qfqday") or node.get("day") or []):
            if len(x) < 5 or x[0] == today_s:
                continue
            try:
                bars.append({"d": x[0], "c": float(x[2]), "h": float(x[3]), "l": float(x[4])})
            except (TypeError, ValueError):
                continue
    except Exception:
        bars = []
    _BARS60[key] = bars
    return bars


def theme_streak(archive, snap, today):
    """今日主线（快照 th 第一名）在归档里的连续出现天数（含今日）；今日/未来 key 不计。"""
    th = snap.get("th") or []
    if not th or not th[0]:
        return "", 0
    name = str(th[0][0])
    n = 1
    keys = sorted((k for k in archive if len(k) == 8 and k.isdigit() and k < today), reverse=True)
    for k in keys[:8]:
        a = (archive.get(k) or {}).get("th") or []
        if a and str(a[0][0]) == name:
            n += 1
        else:
            break
    return name, n


def dip_laggard_notify(st, snap, archive, quotes, dt, today, hm, cands, blocked):
    """低位补涨龙（同题材成分内版，只提示）：主线连续 ≥3 日 → 同题材候选初筛（非涨停/涨幅≥3%/
    成交额≥1亿/主力净入>0/未持仓未买）→ 仅前 10 只拉 60 日 K 确认「低位」→ 推「补涨龙观察」。
    返回命中数。"""
    if not cands:
        return 0
    name, n = theme_streak(archive, snap, today)
    if n < DIP_THEME_DAYS:
        return 0
    pool = []
    for c in cands:
        if c.get("theme") != name:
            continue
        q = c.get("q") or {}
        code = c["code"]
        if code in blocked or "ST" in (c.get("name") or ""):
            continue
        if (q.get("chg") or 0) < DIP_MIN_CHG or (q.get("amount") or 0) < DIP_MIN_AMT:
            continue
        if (c.get("main") or 0) <= 0:
            continue
        lu = q.get("limit_up") or 0
        if lu and (q.get("price") or 0) >= lu * 0.999:
            continue
        pool.append(c)
    if not pool:
        return 0
    pool.sort(key=lambda c: -(c["q"].get("amount") or 0))
    hits = 0
    for c in pool[:DIP_MAX_N]:
        code = c["code"]
        bars = _bars60(_sym(code))
        if len(bars) < 30:
            continue
        win = bars[-60:]
        lo = min(b["l"] for b in win)
        hi = max(b["h"] for b in win)
        px = c["q"].get("price") or 0
        if hi <= lo or px <= 0:
            continue
        pos = (px - lo) / (hi - lo)
        dd = (hi - px) / hi * 100
        if pos <= DIP_LOW_POS and dd >= DIP_MIN_DD:
            hits += 1
            push_alert(st, dt, "补涨龙观察",
                       "低位补涨龙观察：%s(%s) 主线「%s」已 %d 日 · 今日%+.2f%% 成交额%.1f亿 主力%+.0f万 · "
                       "60日位置%.0f%%（距高点-%.0f%%）→ 只提示：1~2 板介入，龙头退潮即走" % (
                           c.get("name") or code, code, name, n, c["q"].get("chg") or 0,
                           (c["q"].get("amount") or 0) / 10000.0, (c.get("main") or 0) / 1e4,
                           pos * 100, dd),
                       "dip_lag_" + code)
    return hits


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
    held_themes = _held_themes(st["positions"])
    picked = {x["code"] for x in (st.get("marks", {}).get(today) or [])}
    cool = st.get("cool") or {}
    for g in groups:
        if g["n"] < 2 or g["high"] < 2 or g["name"] in held_themes:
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


def auction_step(st, snap, archive, quotes, dt, today, hm):
    """集合竞价 9:20:00–9:24:59 不可撤单期评估方向与龙头：只做「开盘机会提示」+ 隔夜止损判断，
    不自动申报/成交；9:25 后冻结开盘快照。"""
    changed = False
    quotes = {k: v for k, v in quotes.items() if quote_time_ok(v.get("time"), today, hm)}
    orders = st.setdefault("auction", [])
    for o in orders:
        if o.get("status") == "pending" and o.get("date") != today:
            o["status"] = "expired"

    if AUCTION_OPEN <= hm < AUCTION_END:
        if hm < AUCTION_START:
            st["note"] = "集合竞价 9:15–9:20 可撤单期（可撤单、数据失真），不参与判定；9:20 进入不可撤单期后再评分"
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
            else:
                # 9:20 有数据后只做「开盘机会提示」，不自动申报、不自动成交（避免实时数据不稳导致误成交）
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
                               "9:25 开盘价确认后可作 9:45 后重点观察（仅提示，不自动下单）" % (
                                   o["at"], c["name"], g["name"], q["chg"], lu, q.get("amount") or 0),
                               "auction_hint_" + c["code"])
                    changed = True
                st["note"] = "竞价机会提示（仅提示，不自动下单）：%s（%s）竞价%+.2f%%，涨停价 %.2f，9:25 按开盘价确认" % (
                    c["name"], g["name"], q["chg"], lu)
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
            # 持仓竞价止损预判：虚拟价跌破止损线 → 9:30 开盘执行离场
            for p in st["positions"]:
                if p.get("open_date") == today or p.get("auction_sell_alert"):
                    continue
                q = quotes.get(p["code"])
                if not q or q["price"] <= 0:
                    continue
                sp = float(p.get("stop_pct") or stop_pct_for(p.get("code")))
                if q["price"] / p["open_price"] - 1 <= -sp:
                    p["auction_sell_alert"] = True
                    p["armed"] = True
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
        else:
            st["note"] = "9:25–9:30 撮合等待：此时不能申报/成交，等 9:30 连续竞价"
        changed = _freeze_open_snap(st, snap, archive, quotes, dt, today, orders, hm) or changed
        sn = (st.get("open_snap") or {}).get(today)
        if sn:
            st["note"] += "；9:25 开盘快照：%s 开盘%+.2f%%%s" % (
                sn["name"], sn["open_chg"],
                ("，竞价额%.0f万" % sn["amt"]) if sn.get("amt") is not None else "")
        mb = ((st.get("mkt_auc") or {}).get(today) or {})
        mb = mb.get("open") or mb.get("auc")
        hh = ((st.get("auc_hot") or {}).get(today) or {}).get("open") or {}
        st["note"] += _broad_note(mb, hh, "全市场")
    elif 930 <= hm < 945:
        # 9:25–9:30 漏轮时的兜底：9:30–9:45 用开盘价补一条快照（此时量已混入连续竞价，竞价额记 null）
        changed = _freeze_open_snap(st, snap, archive, quotes, dt, today, orders, hm) or changed
    return changed


def _broad_note(mb, hot, label="全市场"):
    """把全市场宽度 + 概念/行业板块榜 + 热榜压缩成一句 note 片段（无数据返回空串）。"""
    s = ""
    if mb:
        s += "；%s 高开%d/低开%d 涨停%d/跌停%d 中位%+.2f%%" % (
            label, mb["up"], mb["down"], mb["zt"], mb["dt"], mb["med"])
    hot = hot or {}
    if hot.get("concept"):
        s += "；领涨概念：" + "、".join(
            "%s%+.1f%%(%d涨停)" % (x["name"], x["chg"], x["zt"]) for x in hot["concept"][:3])
    h1 = (hot.get("hot") or {}).get("h1") or []
    if h1:
        s += "；热榜：" + "、".join(x["n"] for x in h1[:3])
        cx = (hot.get("hot") or {}).get("cx") or []
        if cx:
            s += "（概念集中：" + "、".join("%s×%d" % (k, v) for k, v in cx[:2]) + "）"
    return s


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


def refresh_display_offwindow(st, snap, dt, state_path):
    """活动窗口外（含周末/盘后）：只按网站最新快照刷新机会/热点方向展示卡片与快照时间。
    内容与时间都跟随最新快照；提示记录、持仓/资产/研判/note/status 一律不动，
    模拟交易模块仍严格只在交易日 08:00–16:00 变化。返回展示是否有变化。"""
    today = day_key(dt)
    _m = re.match(r"^(\d\d)-(\d\d)$", str(snap.get("td") or ""))
    q_today = today
    if _m:
        mm, dd = int(_m.group(1)), int(_m.group(2))
        qy = dt.year - 1 if (mm, dd) > (dt.month, dt.day) else dt.year
        q_today = "%04d%02d%02d" % (qy, mm, dd)
    # 窗口外展示按活动窗口末刻 16:00 口径判定收盘行情与买点（新浪收盘行情常标 16:15，
    # 与 15:30–16:00 展示窗口同口径；不改实盘 quote_time_ok 的新鲜度纪律）
    q_hm = ALERT_WIN_END
    cand_hint = []
    for t in (snap.get("th") or [])[:4]:
        for arr in (t[8] or [], t[10] or [], t[14] if len(t) >= 16 else [], t[15] if len(t) >= 16 else []):
            cand_hint.extend(str(r[6] or "") for r in arr if len(r) > 6)
    codes = list(dict.fromkeys(c for c in cand_hint if c and re.match(r"^(60|00|30)\d{4}$", c)))
    quotes = live_quotes(codes) if codes else {}
    if not quotes:
        return False
    work = json.loads(json.dumps(st))        # 隔离：分钟回放/跟踪簿等中间状态不落盘
    _codes0 = [c["code"] for c in candidates(snap, quotes, {})]
    try:
        funds = fm.fetch_funds(list(dict.fromkeys(_codes0))) if _codes0 else {}
    except Exception:
        funds = {}
    cands = candidates(snap, quotes, funds)
    zbset = zb_break_set(snap, q_today)
    if zbset:
        for c in cands:
            if c["code"] in zbset:
                c["zb"] = 1
    theme_up = {str(t[0] or "") for t in (snap.get("th") or [])[:4] if int(t[1] or 0) >= 60}
    ladder = {str(r[1]): int(r[2] or 0) for r in (snap.get("hn") or []) if len(r) > 2 and r[1]}
    max_board = max([int(t[4] or 0) for t in (snap.get("th") or [])[:4]] or [0])
    _rec, _off = build_rec(work, snap, quotes, dt, q_today, q_hm, cands, theme_up,
                           max_board, hint_mode=False, post_close=True)
    # 分钟分时接口偶发限流/维护时，沿用同交易日上一轮已确认的买点标签（只提示档仍由 confirmed_setups 排除），
    # 避免展示层因接口抖动把确认买点误降级成「无买点」并错算评分
    _old = {}
    for _it in (st.get("top3") or {}).get("items") or []:
        if _it.get("setup"):
            _old[_it["code"]] = _it["setup"]
    for _g in (st.get("theme_top3") or {}).get("items") or []:
        for _it in (_g.get("items") or []):
            if _it.get("setup"):
                _old[_it["code"]] = _it["setup"]
    if _old:
        for _c in cands:
            if not _c.get("setups") and _old.get(_c["code"]):
                _c["setups"] = [x for x in _old[_c["code"]].split("/") if x]
    _pool = display_pool(work, snap, quotes, dt, today, q_hm, _rec, cands)
    old = json.dumps([st.get("top3"), st.get("theme_top3")], ensure_ascii=False, sort_keys=True)
    write_display_top(work, snap, _pool, dt, cands, star_day=q_today)
    new = json.dumps([work.get("top3"), work.get("theme_top3")], ensure_ascii=False, sort_keys=True)
    if old == new:
        return False
    for k in ("top3", "theme_top3", "top_stars"):
        st[k] = work[k]
    save_json(state_path, st)
    return True


def run(snap_path="market_latest.json", archive_path="archive.json", state_path=STATE_PATH):
    global _ALERT_TRADE_DAY
    snap = load_json(snap_path, {})
    archive = load_json(archive_path, {})
    dt = now_bj()
    today = day_key(dt)
    hm = hhmm(dt)
    trade_day = is_trade_day(snap, archive, dt, hm)   # 周末/法定节假日（快照非今日且归档无今日）→ 非交易日
    _ALERT_TRADE_DAY = trade_day
    # 模拟交易模块活动窗口：仅交易日（工作日，节假日按快照/归档识别）08:00–16:00（整8小时）。
    # 窗口外直接返回、不写任何状态：不更新持仓/资产/研判/展示卡片，也不产生提示。
    if not in_trade_window(dt, trade_day):
        st = load_json(state_path, None) or fresh_state()
        _n = drop_non_trade_state(st, dt, state_path)
        if _n:
            print("[%s] 窗口外：清理 08:00–16:00 之外的残留提示" % dt.strftime("%m-%d %H:%M"), flush=True)
        # 展示层跟随网站最新快照（内容与时间），提示/持仓/资产/研判仍锁在活动窗口内
        if snap.get("th"):
            try:
                if refresh_display_offwindow(st, snap, dt, state_path):
                    print("[%s] 窗口外：机会/热点方向展示已跟随最新快照 %s（不写提示/不改交易状态）"
                          % (dt.strftime("%m-%d %H:%M"), snap.get("u") or "--"), flush=True)
            except Exception as e:
                print("[%s] 窗口外展示刷新失败（保留原状）：%s" % (dt.strftime("%m-%d %H:%M"), e), flush=True)
        return st
    # 概念/行业板块实时涨跌幅（用于游资卖点：板块走强个股掉队 / 板块退潮）
    theme_chg = {}
    for row in (snap.get("cp") or []) + (snap.get("in") or []):
        try:
            theme_chg[str(row[0])] = float(row[1])
        except (TypeError, ValueError, IndexError):
            pass
    st = load_json(state_path, None) or fresh_state()
    if st.get("init") != INIT_CAPITAL:
        st = fresh_state()
    for k, v in fresh_state().items():
        st.setdefault(k, v)
    st["ver"] = STATE_VER
    st.pop("alert_cleared_day", None)   # 交易日恢复合并（清除非交易日清理标记）
    drop_out_of_window_alerts(st, dt)   # 提示记录统一只留交易日 08:00–16:00，含历史残留
    migrate_fees(st)

    after_hours = is_after_hours(hm)
    alert_ok = True                     # 已通过活动窗口检查（保留变量供下游提示条件使用）
    post_close = trade_day and POST_CLOSE_START <= hm <= POST_CLOSE_END
    close_auc = trade_day and CLOSE_AUC_START <= hm < CLOSE_AUC_END
    trade_now = trade_day and (is_trading_session(hm) or after_hours)
    st["last_run"] = dt.strftime("%Y-%m-%d %H:%M:%S")
    op_candidates = []          # 机会/游资买点统一提示池（不限条数与时间，按明显变化留痕）
    # 跨日保护：非当日生成的 TOP3/主线板块卡片一律清空，防止旧逻辑产物在非交易日/盘前残留
    _td = dt.strftime("%m-%d")
    for _k in ("top3", "theme_top3"):
        _v = st.get(_k)
        if isinstance(_v, dict) and _v.get("items") and not str(_v.get("t") or "").startswith(_td):
            st[_k] = {"t": "", "items": []}

    # 观察轮由工作流置 OPEN_OBSERVE=1（9:35 首轮全量）：强制只提示不开仓，保证「首轮备数据、次轮开仓」两轮确认
    observe_round = os.environ.get("OPEN_OBSERVE") == "1"
    # 9:15–9:38 竞价/开盘观察轻量窗口：新闻/外盘/资金流沿用上一轮缓存，避免慢接口拖垮 30 秒轮
    light = trade_day and (AUCTION_OPEN <= hm < ENTRY_START or observe_round)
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
    for t in (snap.get("th") or [])[:4]:
        for arr in (t[8] or [], t[10] or [], t[14] if len(t) >= 16 else [], t[15] if len(t) >= 16 else []):
            cand_hint.extend(str(r[6] or "") for r in arr if len(r) > 6)
    # 竞价窗口：昨日归档主线的候选也要抓行情（竞价打板候选池来自 archive，不依赖当日快照）
    au_hint = []
    if 915 <= hm <= 935:
        for t in ((archive.get(prev_key) or {}).get("th") or [])[:3]:
            for arr in (t[8] or [], t[10] or [], t[14] if len(t) >= 16 else [], t[15] if len(t) >= 16 else []):
                au_hint.extend(str(r[6] or "") for r in arr if len(r) > 6)
    close_codes = [o.get("code") for o in (st.get("close_orders") or [])
                   if o.get("status") == "pending" and o.get("date") == today]
    # 竞价弱转强（9:20–9:42）：昨日弱档池每日只建一次（缓存进 state），代码并入行情抓取
    weak_wp = {}
    if trade_day and 915 <= hm <= 950:
        _wpc = st.get("weak_pool") or {}
        weak_wp = _wpc.get(today)
        if weak_wp is None:
            try:
                weak_wp = weak_pool(archive, prev_key)
            except Exception as e:
                print("weak_pool fail: %s" % e, flush=True)
                weak_wp = {}
            _wpc[today] = weak_wp
            st["weak_pool"] = {k: v for k, v in _wpc.items() if k == today}
        weak_codes = list(weak_wp) if weak_wp else []
    else:
        weak_codes = []
    # 竞价弱转强跟踪码（只给前向统计用）：当日已入池(cand/t1/…)的全天跟封板与收盘；
    # 昨日 t1 在 9:25–9:35 补一次竞价溢价。量很小（每日个位数~十几只）。
    weak_tr_codes = []
    for _r in ((st.get("weak_track") or {}).get(today) or {}).values():
        if _r.get("state") in ("cand", "t1", "invalid", "expired"):
            weak_tr_codes.append(_r.get("code") or "")
    if 920 <= hm <= 935:
        _wd = sorted((k for k in (st.get("weak_track") or {}) if k < today), reverse=True)
        if _wd:
            weak_tr_codes += [c for c, r in (st["weak_track"].get(_wd[0]) or {}).items()
                              if r.get("state") == "t1" and r.get("next_auc") is None]
    codes = list(dict.fromkeys([c for c in hold_codes + close_codes + cand_hint + zt_prev + au_hint
                                + weak_codes + weak_tr_codes
                                if c and re.match(r"^(60|00|30)\d{4}$", c)]))
    # 全市场竞价宽度（主板+创业板约 4600 只，700 只/批 ≈ 7 次请求，并入开盘啦取的涨停/隔日热点强势候选）：
    # 三次：9:21–9:23 竞价中段首个成功轮（竞价前）、9:25–9:30 开盘价定格（竞价）、9:32–9:34 开盘满 2 分钟（开盘，行情时间≥9:31:30）；
    # 区间 + 去重 = 首轮失败/超时下一轮自动补抓；9:25–9:30 与 9:32–9:34 两次顺带抓同花顺概念/行业板块榜判断领涨方向；
    # 其余时段只抓约 140 只候选
    mk_phase = None
    if trade_day:
        if 921 <= hm <= 923:
            mk_phase = "auc"
        elif AUCTION_END <= hm < MKT_OPEN_END:
            mk_phase = "open"
        elif 932 <= hm <= 934:
            mk_phase = "m1"
    mk_done = (st.get("mkt_auc") or {}).get(today) or {}
    if trade_day and AUCTION_OPEN <= hm < AUCTION_START:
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
    _zb_set = zb_break_set(snap, today)
    if _zb_set:
        for _c in cands:
            if _c["code"] in _zb_set:
                _c["zb"] = 1
    earning = earning_effect(zt_prev, quotes, archive, today)

    # 0) 15:00 后结算 14:57–15:00 收盘集合竞价申报（按 15:00 撮合出的收盘价成交，不按虚拟价）
    if trade_day and hm >= 1500 and st.get("close_orders"):
        _settle_close_orders(st, quotes, dt, today, hm)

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
    # 0.5) 9:25 后实际开盘价确认竞价虚拟价触发的止损锁定（开盘价回到止损线上方 → 撤销误锁）
    if trade_day and 925 <= hm <= 945 and st["positions"]:
        _auction_confirm_sells(st, quotes, dt, today)
    if trade_now and st["positions"]:
        if USE_MINUTE_POS:
            # 先并发预取持仓当日分时（卖点回放/分钟异动/最高点同步共用，均量不需要），避免逐只串行
            prefetch_minutes([p["code"] for p in st["positions"]], today, st, need_vol=False)
        themes_now = [t[0] for t in (snap.get("th") or [])[:5]]
        ma_map = {}
        for p in st["positions"]:
            px = (quotes.get(p["code"]) or {}).get("price") or 0
            try:
                ma_map[p["code"]] = ma10(_sym(p["code"]), px) if px else None
            except Exception:
                ma_map[p["code"]] = None
        ctx = {"dt": dt, "today": today, "hm": hm, "themes_now": themes_now,
               "funds": funds, "ma10": ma_map, "after_hours": after_hours,
               "close_auc": close_auc, "theme_chg": theme_chg, "zt_prev": set(zt_prev)}
        for p in list(st["positions"]):
            q = quotes.get(p["code"])
            if not q or q["volume"] <= 0 or not quote_time_ok(q["time"], today, hm):
                continue
            p["hold_days"] = tdays_between(p.get("open_date"), today, archive)
            # 盘中最高价跟踪：当日买入（T+1 不可卖）也要记录，否则次日移动止盈/保本止损拿不到买入日高点
            px_now = float(q["price"] or 0)
            if px_now > float(p.get("high") or 0):
                p["high"], p["high_hm"], p["high_d"] = px_now, hm, today
            if USE_MINUTE_POS:
                _start = 930
                if p.get("open_date") == today:
                    _ot = str(p.get("open_time") or "")
                    if len(_ot) >= 12:
                        _start = int(_ot[8:12])          # 当日新开仓从开仓分钟起算，排除买入前日内高点
                _mh = minute_day_high(p["code"], today, hm, _start)
                if _mh:
                    _hp, _mhm = _mh
                    _old = float(p.get("high") or 0)
                    _oldhm = p.get("high_hm")
                    # 分钟线补帧间高点；同一最高价时把时点校正为分钟级首次触及时刻（高位停滞起算更准）
                    if _hp > _old or (_hp == _old and p.get("high_d") == today
                                      and _oldhm and _mhm < int(_oldhm)):
                        p["high"], p["high_hm"], p["high_d"] = _hp, _mhm, today
            if p["hold_days"] < 1:
                if USE_MINUTE_ALERT:
                    minute_anomaly_notify(st, dt, p["code"], p.get("name") or p["code"], q, hm, today,
                                          kind="持仓", prefix="持仓异动")
                continue  # T+1：当日买入不可卖（最高价已在上方更新）
            limit_dn = q["limit_down"] or q["prev"] * (0.8 if p["code"].startswith("30") else 0.9)
            if q["price"] <= limit_dn * 1.001 and not p.get("armed"):
                continue  # 跌停无法成交（已触发止损的由 manage_position 内部继续尝试）
            acts = manage_position(st, p, q, ctx)
            if any(a in ("硬止损", "结构止损", "低开止损", "止损离场", "主线退潮止损") for a in acts):
                st.setdefault("cool", {})[p["code"]] = today
            if USE_MINUTE_ALERT and not acts and any(
                    x.get("code") == p["code"] for x in st["positions"]):
                minute_anomaly_notify(st, dt, p["code"], p.get("name") or p["code"], q, hm, today,
                                      kind="持仓", prefix="持仓异动")

    # 2) 开仓判断：情绪/趋势/赚钱效应只做「降杠杆系数」，不再禁止开仓；可满仓可空仓
    taken = []
    hot_open = []                               # 本轮开仓的热榜游资买点仓位
    entry_window = in_entry_window(hm) or after_hours
    hint_mode = trade_now and (OPEN_HINT_FROM <= hm < ENTRY_START
                                 or (observe_round and OPEN_HINT_FROM <= hm < 950))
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
    gap = auction_gap(snap, earning)
    # 只允许当日真实交易日快照回写（非交易日快照仍属上一交易日，避免用当日涨停池当「昨日涨停」覆盖卡片）
    if trade_day and earning and earning.get("gap_rate") is not None \
            and snap.get("td") == dt.strftime("%m-%d"):
        _sync_snap_gap(snap_path, gap)                   # 实时行情回写快照，卡片开盘即刷新
    if hm < AUCTION_GAP_FROM:
        # 早盘 9:45–10:00：昨日涨停尚未走出来（均涨/晋级率失真），改用「昨日涨停今日竞价高开率」判赚钱效应
        if gap and (gap["rate"] < AUCTION_GAP_WEAK_RATE
                    or (gap.get("avg") is not None and gap["avg"] < AUCTION_GAP_WEAK_AVG)):
            scale *= 0.5
            scale_notes.append("竞价高开率%.0f%%×0.5" % gap["rate"])
    elif earning and (earning["avg"] < -1.5 or (earning["avg"] < 0.5 and earning["adv_rate"] < 20)):
        scale *= 0.5
        scale_notes.append("赚钱效应为负×0.5")
    if dd >= DD_HALF:
        scale *= 0.5
        scale_notes.append("账户回撤%.1f%%×0.5" % (dd * 100))
    if stops_today >= MAX_DAILY_STOPS:
        scale *= 0.5
        scale_notes.append("当日止损%d次×0.5" % stops_today)

    # 总仓系数：指数趋势/账户回撤/当日连续止损同时压总仓（不只压单笔），下限 TOTAL_SCALE_MIN
    total_scale = 1.0
    total_notes = []
    if trend == "below":
        total_scale *= 0.5
        total_notes.append("指数10日线下方总仓×0.5")
    elif trend == "mixed":
        total_scale *= 0.8
        total_notes.append("指数多空各半总仓×0.8")
    if dd >= DD_HALF:
        total_scale *= 0.5
        total_notes.append("回撤%.1f%%总仓×0.5" % (dd * 100))
    if stops_today >= MAX_DAILY_STOPS:
        total_scale *= 0.5
        total_notes.append("当日止损%d次总仓×0.5" % stops_today)
    total_scale = max(TOTAL_SCALE_MIN, min(1.0, total_scale))

    hard = []
    if dd >= DD_HALT:
        hard.append("账户回撤%.1f%% 达到熔断线，停止开仓" % (dd * 100))
    if not fresh:
        hard.append("当日主线快照已过期")

    # 1.5) 开盘集合竞价：9:15–9:25 评估方向与龙头并 9:24 涨停价申报；9:25–9:45 按开盘价结算/开盘观察
    au_changed = False
    if trade_day and AUCTION_OPEN <= hm <= 945:
        au_changed = auction_step(st, snap, archive, quotes, dt, today, hm)
    # 1.6) 竞价弱转强（隔日超预期）：9:20–9:25 判超预期 → 9:30–9:42 承接确认 → 9:42 截止（只提示）
    if trade_day and weak_wp and 915 <= hm <= 950:
        try:
            if weak_step(st, weak_wp, quotes, dt, today, hm):
                au_changed = True
        except Exception as e:
            print("weak_step skip: %s" % e, flush=True)
    # 1.7) 竞价弱转强 前向统计（不能回测，只能实盘记）：9:42 后跟踪封板/收盘，14:50 出汇总；
    #      次日 9:25–9:35 给昨日 t1 记竞价溢价
    if trade_day and (hm >= 942 or 920 <= hm <= 935):
        try:
            if weak_post_update(st, quotes, dt, today, hm):
                au_changed = True
            if 920 <= hm <= 935 and weak_next_auc(st, quotes, dt, today, hm):
                au_changed = True
        except Exception as e:
            print("weak_post skip: %s" % e, flush=True)

    can_enter = trade_now and (entry_window or hint_mode) and (not hard or hint_mode)
    max_board = max([int(t[4] or 0) for t in (snap.get("th") or [])[:4]] or [0])
    theme_up = {str(t[0] or "") for t in (snap.get("th") or [])[:4]
                if int(t[1] or 0) >= 60 or theme_chg.get(str(t[0] or ""), 0) > 0}
    rec_active = (post_close and not hard) or can_enter
    if rec_active:
        max_total = (equity * min(MAX_TOTAL_PCT, float(reg.get("pos_pct") or 1.0)) * total_scale)
        # 情绪档位总仓上限（强100%/中性80%/弱50%）× 总仓降杠杆系数（趋势/回撤/连续止损，下限 25%）
        room = max(0.0, min(st["cash"], max_total - held_value))
        slot = MAX_POSITIONS + HOT_SLOT_EXTRA - len(st["positions"])   # 总剩余仓位数（常规 3 + 热榜 3）
        n_main_held = sum(1 for x in st["positions"] if (x.get("src") or "main") != "hot")
        held_themes = _held_themes(st["positions"])
        held_entries = list(st["positions"])          # v11 同主线计数/错位/合计仓位共用账本
        cool = st.get("cool") or {}

        # 低位补涨龙（同题材成分内版）：只提示，不进候选、不下单
        if trade_day and hm >= 930 and not post_close:
            try:
                dip_laggard_notify(st, snap, archive, quotes, dt, today, hm, cands,
                                   set(hold_codes) | set(today_picks))
            except Exception as e:
                print("dip skip: %s" % e, flush=True)

        # 推荐候选（rec）：只看市场本身的标准（涨幅额度/均价/资金/回撤/板数/板块前排），
        # 不因模拟盘是否已持有、当日是否已买、主线是否已占而排除——推荐是给其他账户看的信号。
        snap_hot = snap.get("h100") or {}              # 同花顺热榜前100（旧快照无该字段时不启用该门槛）
        rec = []
        offrank = []      # 命中游资买点但不在板块可买池前 3：只进提示记录，不进候选/不开仓
        if USE_MINUTE_SETUP and cands:
            # 先并发预取通过前置过滤候选的当日分钟线 + 均量（均量按天缓存），再逐只回放判定
            prefetch_minutes([c["code"] for c in cands
                              if _pre_minute_ok(c, c["q"], c["main"], hint_mode, post_close,
                                                max_board, today, hm)], today, st)
        for c in cands:
            q, main = c["q"], c["main"]
            code = c["code"]
            if q["volume"] <= 0 or not quote_time_ok(q["time"], today, hm):
                continue
            ps = _intraday_track(st, code, q, today, hm)
            if not _pre_minute_ok(c, q, main, hint_mode, post_close, max_board, today, hm):
                continue
            cap = chg_cap(code, q, False)              # 常规涨幅额度（主板约5%、20cm约10%）
            chg = q["chg"]
            setups = minute_buy_setup(st, code, c, q, hm, today, sector_up=(c["theme"] in theme_up))
            if not setups:
                continue                                   # 未走出游资六式买点不追（等确认，不买半山腰）
            if c.get("zb") and "尾盘突袭" in setups:
                c["zb_late"] = True                        # 当日曾炸板：尾盘突袭仅提示不自动买
            if "尾盘突袭" in setups:
                c["tail"] = minute_tail_stats(code, today, hm)   # 尾盘量能/拉速：只记录进文案
            is_bk = any(s in BREAKOUT_SETUPS for s in setups)
            if not is_bk and chg > cap + 0.05:
                continue                                   # 常规涨幅额度 ≤ 涨停幅度×0.5（主板约5%、20cm约10%）
            rank_ok = c.get("theme_rank") if is_bk else c.get("theme_rank_std", c.get("theme_rank", 99))
            if USE_HOT_GATE and snap_hot and not snap_hot.get(code):
                # 可选旧热度门槛（默认关）：全天四层同权，热榜只加分、不作否决
                if not (c.get("layer") == "核心" and (q.get("amount") or 0) >= 10000
                        and (hint_mode or main >= 3e7) and len(setups) >= 2):
                    continue
            c["setups"] = setups
            prompt_only = any(s in PROMPT_ONLY_SETUPS for s in setups) or (c.get("zb") and "尾盘突袭" in setups)
            if prompt_only or rank_ok > TOPN_THEME:
                # 尾盘证据不足 / 曾炸板尾盘 / 板块买点质量前 3 之外：只进提示池，不自动开仓
                offrank.append((c, c["theme"], setups))
                continue
            rec.append((entry_score(c), c, c["theme"]))
        rec.sort(key=lambda x: rec_key(x[0], x[1]))

        # 2.5) 热榜票盘中买点扫描（放在 rec 之后：只跳过持仓/今日已买/已进主线推荐 rec 的票，
        #      不再把整个主线候选池（cands 含被过滤掉的跟风票）都跳过——避免热榜通道被白占）
        hot_hits = []
        if trade_now and HOT_SCAN_FROM <= hm < HOT_SCAN_END and not (1130 <= hm < 1300):
            hot_hits = scan_hot_setups(
                st, snap, dt, today, hm, theme_chg,
                skip_codes=set(hold_codes) | set(today_picks) | {c["code"] for sc, c, _th in rec})

        for h in hot_hits:
            _zn = ("（当日曾炸板，仅提示不自动买）" if h.get("zb_late") else
                   ("（尾盘证据不足，仅提示不自动买）" if h.get("prompt_late") else
                    ("（当日曾炸板，自动仓位减半）" if h.get("zb") else "")))
            op_candidates.append((h["code"], h["name"], h["theme"], h["q"], h["setups"],
                                  "热榜买点", "热榜买点：%s(%s) %s·%s榜第%d %.2f(%+.2f%%) [%s]%s" % (
                                      h["name"], h["code"], h["theme"] or "--", h["list"], h["rank"],
                                      h["price"], h["chg"], h["setup"], _zn),
                                  bool(h.get("zb"))))
        # 模拟盘可执行候选（ranked）：在推荐候选基础上再排除已持仓、当日已买、止损冷却期
        ranked = [(sc, c, th) for sc, c, th in rec
                  if c["code"] not in hold_codes and c["code"] not in today_picks
                  and not (c["code"] in cool
                           and tdays_between(cool[c["code"]], today, archive) <= STOP_COOLDOWN_DAYS)]
        # 开仓前并发预取候选日K（MA10 + ATR 止损共用）：只取排序靠前的候选，避免逐票串行 HTTP 拖慢轮询
        if can_enter and not hint_mode and not post_close:
            prefetch_klines([h["code"] for h in hot_hits] + [c["code"] for _sc, c, _th in ranked][:8],
                            max_n=12)

        # 机会提示 TOP3 + 主线方向 TOP4（纯市场可买标准，不受模拟盘持仓/已买影响）
        write_display_top(st, snap, display_pool(st, snap, quotes, dt, today, hm, rec, cands),
                          dt, cands, star_day=today)
        # 游资买点票（含板块前三之外）：全部入统一提示池，不限 TOP3 / 前 3 / 条数
        if trade_now and not post_close:
            _sp = [(c, th, setups) for sc, c, th in rec if c.get("setups")] + offrank
            for c, th, setups in _sp:
                _ft = None
                if c.get("zb"):
                    _zn = ("（当日曾炸板，仅提示不自动买）" if (c.get("zb_late") or close_auc)
                           else "（当日曾炸板，自动仓位减半）")
                    _ft = "游资买点：%s(%s) %s·%s %+.2f%%%s" % (
                        c["name"], c["code"], "/".join(setups or []), c.get("theme") or th or "--",
                        c["q"].get("chg") or 0, _zn)
                op_candidates.append((c["code"], c["name"], c.get("theme") or th or "--",
                                      c["q"], setups, "游资买点", _ft, bool(c.get("zb"))))
        if hint_mode:
            # 9:30–9:38 开盘观察期：只做机会提示，不自动下单（9:38 起由正常开仓规则决定）
            if rec:
                names = "、".join("%s(%s·%s %+.2f%%)" % (
                    c["name"], theme, "/".join(c.get("setups") or []), c["q"]["chg"])
                    for _, c, theme in rec[:3])
                for _, c, theme in rec:
                    push_alert(st, dt, "机会",
                               "开盘观察：%s（%s·%s）%s" % (
                                   c["name"], theme, "/".join(c.get("setups") or []),
                                   "（当日曾炸板）" if c.get("zb") else ""),
                               "open_hint_" + c["code"])
                st["note"] = "开盘观察：%s" % names
            else:
                st["note"] = "开盘观察：暂无符合条件标的"
            m1 = ((st.get("mkt_auc") or {}).get(today) or {}).get("m1")
            h1 = ((st.get("auc_hot") or {}).get(today) or {}).get("m1") or {}
            st["note"] += _broad_note(m1, h1, "9:32 全市场")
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
                           "盘后(15:00-15:30)候选：" + names, "after_hours_hint")
                st["note"] = "盘后(15:00-15:30)候选：" + names
            else:
                st["note"] = "盘后(15:00-15:30)无符合条件候选"
            ranked = []
        if close_auc:
            # 14:57–15:00 收盘集合竞价：无连续竞价 ±2% 价格笼子，按涨停价申报（价格优先保证成交）；
            # 这里只登记申报，不按 14:57–14:59 的虚拟匹配价成交；15:00 撮合后统一按收盘价结算（见 _settle_close_orders）
            pending_buys = [o for o in (st.get("close_orders") or [])
                            if o.get("date") == today and o.get("side") == "buy" and o.get("status") == "pending"]
            for o in pending_buys:
                held_themes.update(o.get("themes") or [o.get("theme")])
            held_entries = list(st["positions"]) + list(pending_buys)
            room = max(0.0, room - sum(float(o.get("budget") or 0) for o in pending_buys))
            qn = []
            main_pending = sum(1 for o in pending_buys if (o.get("src") or "main") != "hot")
            for sc, c, theme in ranked:
                if (len(st["positions"]) + len(pending_buys) >= MAX_POSITIONS + HOT_SLOT_EXTRA
                        or n_main_held + main_pending >= MAX_POSITIONS or room < 10000):
                    break
                if c.get("zb"):
                    push_alert(st, dt, "机会",
                               "曾炸板不参与收盘竞价买入：%s(%s) 仅提示" % (c["name"], c["code"]),
                               "zb_auc_" + c["code"])
                    continue
                c_themes = list(c.get("themes") or [theme])
                ok_gate, half_r = _theme_gate(c, held_entries)
                if not ok_gate:
                    continue                               # v11 同主线 ≤2 只 + 第 2 只位置/连板错位
                c = dict(c, half_r=half_r)
                code = c["code"]
                if any(o.get("code") == code for o in pending_buys):
                    continue
                ma_ok = stock_above_ma10(code, c["q"]["price"])
                if ma_ok is False:
                    continue                               # 个股在 10 日线下方不入场
                q = c["q"]
                sp = stop_pct_for(code, q["price"])        # ATR(14) 动态止损距离（失败回退固定值）
                b3 = _board3_scale(c["boards"])
                budget = order_budget(equity, code, min(room, st["cash"] * 0.995), scale,
                                      stop_pct=sp, risk=RISK_PER_TRADE * b3, max_pct=MAX_POS_PCT * b3)
                if budget < 10000:
                    continue
                same_val = sum(float(e.get("amount") or e.get("budget") or 0) for e in held_entries
                               if _entry_themes(c) & _entry_themes(e))
                if same_val + budget > equity * SAME_THEME_MAX_PCT:
                    continue                               # 同主线合计仓位上限 ≤40%
                lu = q.get("limit_up") or q["prev"] * (1.2 if code.startswith("30") else 1.1)
                o = {"date": today, "side": "buy", "code": code, "name": c["name"], "theme": theme,
                     "themes": c_themes, "score": round(sc, 1), "boards": c["boards"],
                     "setups": list(c.get("setups") or []),
                     "logic": entry_reason(c, reg), "budget": round(budget, 2),
                     "stop_pct": sp, "bid_price": round(lu, 2),
                     "src": "main", "regime": reg["name"], "strength": c.get("strength") or 0,
                     "half_r": half_r,
                     "at": dt.strftime("%H:%M:%S"), "status": "pending"}
                st.setdefault("close_orders", []).append(o)
                pending_buys.append(o)
                held_entries.append(o)
                main_pending += 1
                qn.append("%s（涨停价%.2f）" % (c["name"], lu))
                held_themes.update(c_themes)
                room = max(0.0, room - budget)
            pend_sell = [o for o in (st.get("close_orders") or [])
                         if o.get("date") == today and o.get("side") == "sell" and o.get("status") == "pending"]
            parts = []
            if qn:
                parts.append("买入 " + "、".join(qn))
            if pend_sell:
                parts.append("卖出 " + "、".join("%s(%s)" % (
                    o.get("name") or o.get("code"), "减半" if o.get("half") else "离场") for o in pend_sell))
            st["note"] = ("收盘集合竞价申报：%s，15:00 按撮合收盘价成交" % "；".join(parts)) if parts \
                else "收盘集合竞价：无新增申报"
            ranked = []
        # 游资买点优先：热榜六式买点票先开（可占用 3 个常规仓位，再用 3 个热榜专属仓位，总上限 6 只），
        # 主线候选只能用剩下的仓位；多式共振单笔风险 1.8%/2.2%/2.5% 反推更大仓位。
        # 同一套风控（同主线不叠加、10 日线、止损冷却、当日已买不重复、单票 50%/总仓上限/现金约束）。
        # 开盘观察期/盘后/收盘集合竞价只提示不入场；按买点命中数、涨幅排序（游资买点优先）。
        if hot_hits and can_enter and not hint_mode and not post_close and not close_auc:
            for h in sorted(hot_hits, key=lambda x: (-x["n_setup"], -x["chg"])):
                if len(st["positions"]) >= MAX_POSITIONS + HOT_SLOT_EXTRA or room < 10000:
                    break
                if h.get("zb_late") or h.get("prompt_late"):
                    continue                               # 当日曾炸板 / 尾盘证据不足：只提示不自动买
                code = h["code"]
                if code in today_picks or code in hold_codes:
                    continue
                if code in cool and tdays_between(cool[code], today, archive) <= STOP_COOLDOWN_DAYS:
                    continue
                ths = list(dict.fromkeys(h.get("themes") or ([h["theme"]] if h.get("theme") else [])))
                c = {"code": code, "name": h["name"], "theme": (ths[0] if ths else "热榜"),
                     "themes": ths, "q": h["q"], "boards": int(h.get("boards") or 0),
                     "setups": list(h["setups"]),
                     "main": 0, "strength": 0, "rank": 99, "layer": "热榜", "theme_rank": 99,
                     "layer_order": 1, "src": "hot",
                     "zb": 1 if h.get("zb") else 0}        # 热榜票来自人气榜前100，视同人气层（关注度达标）
                ok_gate, half_r = _theme_gate(c, held_entries)
                if not ok_gate:
                    continue                               # v11 同主线 ≤2 只 + 第 2 只位置/连板错位
                c["half_r"] = half_r
                rec, amount, f = _book_buy(st, c, entry_score(c), dt, today, equity, room,
                                           zb_pos_scale(scale, h.get("zb")),
                                           hot_reason(h, reg), 0 if after_hours else SLIP,
                                           risk=hot_risk(h), max_pct=HOT_MAX_POS_PCT,
                                           held_entries=held_entries, theme_cap=SAME_THEME_MAX_PCT)
                if not rec:
                    continue
                rec["themes"] = ths or [rec["theme"]]
                rec["open_regime"] = reg["name"]
                rec["open_strength"] = 0
                taken.append(rec)
                held_entries.append(rec)
                today_picks.append(code)
                hot_open.append(rec["name"])
                if ths:
                    held_themes.update(ths)
                room -= amount + f
                held_value += amount

        # 主线候选：热榜买点先开后，按剩余仓位补足；常规主线仓独立计数 ≤ MAX_POSITIONS(3)，
        # 热榜票不占用主线配额（热榜票先开 1 只时主线仍可开满 3 只，总 4 只；合计最多 6 只）
        main_open = 0
        for sc, c, theme in ranked:
            if (len(st["positions"]) >= MAX_POSITIONS + HOT_SLOT_EXTRA
                    or n_main_held + main_open >= MAX_POSITIONS or room < 10000):
                break
            if c.get("zb_late") or any(s in PROMPT_ONLY_SETUPS for s in (c.get("setups") or [])):
                continue                                   # 当日曾炸板 / 尾盘证据不足：只提示不自动买
            c_themes = list(c.get("themes") or [theme])
            ok_gate, half_r = _theme_gate(c, held_entries)
            if not ok_gate:
                continue                                   # v11 同主线 ≤2 只 + 第 2 只位置/连板错位
            c = dict(c, half_r=half_r)
            rec, amount, f = _book_buy(st, c, sc, dt, today, equity, room,
                                       zb_pos_scale(scale, c.get("zb")),
                                       entry_reason(c, reg), 0 if after_hours else SLIP,
                                       held_entries=held_entries, theme_cap=SAME_THEME_MAX_PCT)
            if not rec:
                continue
            if not rec.get("theme"):
                rec["theme"] = theme
            rec["themes"] = c_themes
            rec["open_regime"] = reg["name"]
            rec["open_strength"] = c.get("strength") or 0
            taken.append(rec)
            held_entries.append(rec)
            main_open += 1
            today_picks.append(rec["code"])
            held_themes.update(c_themes)
            room -= amount + f
            held_value += amount
        st["marks"][day_code] = ([{"code": r["code"], "name": r["name"], "logic": r["logic"]} for r in taken]
                                 + (st["marks"].get(day_code) or []))[:20]
        if any(r.get("zb") for r in taken):
            scale_notes = list(scale_notes) + ["曾炸板票仓位减半"]
        sc_txt = ("，降杠杆：" + "/".join(scale_notes + total_notes)) if (scale_notes or total_notes) else ""
        if taken:
            st["note"] = "开仓 %s（共%d只）%s" % (
                "、".join(r["name"] for r in taken), len(st["positions"]), sc_txt)
            if hot_open:
                st["note"] += "；游资买点 %d 只：%s" % (len(hot_open), "、".join(hot_open))
        elif hint_mode:
            pass                                # 9:30–9:38 开盘观察提示已写入 note，不覆盖
        elif post_close:
            pass                                # 收盘后/盘后提示已写入 note，不覆盖
        elif close_auc:
            pass                                # 收盘集合竞价申报已写入 note，不覆盖
        elif slot <= 0 or room < 10000:
            st["note"] = "仓位已满（持仓%d只），不开新仓" % len(st["positions"])
        elif n_main_held + main_open >= MAX_POSITIONS:
            st["note"] = "主线 %d 仓已满，仅热榜买点可加" % MAX_POSITIONS
        else:
            st["note"] = "%s%s" % ("空仓等待" if not st["positions"] else "暂无新开仓", sc_txt)
        # 满仓/额度不足时仍有达标好机会：按 TOP3 逐只提示，不开仓（每只 30 分钟限流），并记入推荐池供热点方向★/机会推荐行
        if (trade_now and snap.get("td") == dt.strftime("%m-%d") and ranked
                and reg.get("max_new", 0) > 0 and reg["dt"] < 42 and reg["zbl"] < 35
                and not hint_mode and not post_close and not close_auc):
            slot_rem = MAX_POSITIONS + HOT_SLOT_EXTRA - len(st["positions"])
            main_full = n_main_held + main_open >= MAX_POSITIONS
            if slot_rem <= 0 or room < 10000 or main_full:
                held_now = set(hold_codes) | set(today_picks) | {r["code"] for r in taken}
                for sc, c, th in [x for x in ranked if x[0] >= 36 and x[1]["code"] not in held_now]:
                    q = c["q"]
                    recs = st.setdefault("rec_picks", {}).setdefault(today, [])
                    pick = {"code": c["code"], "name": c["name"], "theme": th,
                            "price": q["price"], "chg": round(q["chg"], 2),
                            "main": round(c["main"] / 1e8, 2), "score": round(sc, 1)}
                    old = next((x for x in recs if x.get("code") == c["code"]), None)
                    if old is None:
                        old = {"t": dt.strftime("%m-%d %H:%M:%S")}
                        recs.append(old)
                    old.update(pick)
                    if not old.get("t"):
                        old["t"] = dt.strftime("%m-%d %H:%M:%S")
                    op_candidates.append((c["code"], c["name"], th, q, c.get("setups") or [],
                                          "仍有机会", "仍有机会：%s（%s，现价%+.2f%%，主力净入%+.2f亿，评分%.1f）%s" % (
                                              c["name"], th, q["chg"], c["main"] / 1e8, sc,
                                              "（当日曾炸板）" if c.get("zb") else ""),
                                          bool(c.get("zb"))))
    elif trade_now and hard:
        st["note"] = "；".join(hard) + "，不开新仓"
    elif trade_now and not entry_window:
        st["note"] = "非开仓时段：只跟踪持仓、只减不加"
    # 非交易时段不覆盖当日 note
    # 非交易日/非开仓时段：整站快照的热点方向评分与热榜仍随刷新变化（行情不变），
    # 机会 TOP3 / 主线方向 TOP4 始终按最新快照重算，但不开仓、不推提示、不改 note
    if not rec_active:
        refresh_status(st, dt, snap, reg, trend, trend_desc, earning, quotes)
        # 非交易日行情仍是上一交易日收盘价：按行情所属交易日/收盘时间走同一套正常选股口径，
        # 不设放宽分支；整站快照的热点评分/热榜仍实时刷新展示卡片
        _m = re.match(r"^(\d\d)-(\d\d)$", str(snap.get("td") or ""))
        q_today, q_hm = today, hm
        if _m:
            mm, dd = int(_m.group(1)), int(_m.group(2))
            qy = dt.year - 1 if (mm, dd) > (dt.month, dt.day) else dt.year
            q_today = "%04d%02d%02d" % (qy, mm, dd)
            qt = max((str(v.get("time") or "") for v in quotes.values()), default="")
            if len(qt) == 14:
                q_hm = int(qt[8:10]) * 100 + int(qt[10:12])
        _rec, _off = build_rec(st, snap, quotes, dt, q_today, q_hm, cands, theme_up,
                               max_board, hint_mode=False, post_close=True)
        _pool = display_pool(st, snap, quotes, dt, today, hm, _rec, cands)
        write_display_top(st, snap, _pool, dt, cands, star_day=q_today)
        # 提示记录同样跟随最新快照：行情不变，但热点评分/热榜/买点按最新快照重算，
        # 游资买点（含弱转强等六式）与 TOP3/TOP4 同源留痕，不限条数、不刷同质屏
        for _sc, _c, _th in _pool:
            if _c.get("setups"):
                op_candidates.append((_c["code"], _c["name"], _c.get("theme") or _th or "--",
                                      _c["q"], _c["setups"], "游资买点", None, bool(_c.get("zb"))))
        # 收盘后行情时间戳可能刷新到 16:xx，退出检查按行情实际时间核对新鲜度
        _qt = max((str(v.get("time") or "") for v in quotes.values()), default="")
        q_hm_chk = q_hm
        if len(_qt) == 14 and _qt[:8] == q_today:
            q_hm_chk = max(q_hm, int(_qt[8:10]) * 100 + int(_qt[10:12]))

    # 2.9) 机会/游资买点提示统一留痕（不限时间条数，只在首次/明显变化/失效/游资卖点时追加；限提示活动窗口）
    if alert_ok and quotes and (trade_now or not rec_active):
        flush_op_prompts(st, dt, today, hm, quotes, op_candidates,
                         q_today=q_today if not rec_active else None,
                         q_hm=q_hm_chk if not rec_active else None)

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

    # 3.5) 当前研判状态行 + 多维度变动提示（只在变化时追加；限提示活动窗口，节假日/窗口外只刷新展示不提示）
    if alert_ok and (915 <= hm < 930 or trade_now):
        update_watch(st, dt, snap, reg, trend, trend_desc, earning, quotes, today)
    zb_emo_alert(st, dt, today, hm, reg, trade_day)
    if (trade_day and 930 <= hm <= 1500 and snap.get("td") == dt.strftime("%m-%d")
            and quotes):
        # 炸板/回封提示对象：持仓 + 观察票 + 本轮候选/热榜/提示池；只提示，不触发交易
        zb_watch_notify(st, dt, today, hm, snap, quotes,
                        extra=[(x[0], x[1]) for x in op_candidates if len(x) >= 2])
    # 3.6) 龙头战法独立观察池（连板天梯 ≥2 板，只提示不自动开仓，与低吸阈值分离）
    if trade_day and 915 <= hm < 1500:
        st["dragon"] = dragon_watch(snap, quotes, today, hm)
        st["dragon"]["t"] = dt.strftime("%m-%d %H:%M")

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
    # 4.4) 推荐池回填：旧版机会提示补开仓价、机会提示/TOP3 同步进 rec_picks（热点方向★与机会推荐行数据源）
    try:
        migrate_alerts(st, quotes)
        migrate_recs(st, snap, quotes)
    except Exception:
        pass
    # 4.5) 复盘闭环统计（按买点/来源/情绪档位：胜率、盈亏比、最大回撤），写入 state 供前端展示与参数校准
    st["review_stats"] = build_review_stats(st, dt)
    st["closed"] = st["closed"][-200:]
    st["auction"] = (st.get("auction") or [])[-60:]
    st["auc_flow"] = dict(sorted((st.get("auc_flow") or {}).items())[-5:])
    st["open_snap"] = dict(sorted((st.get("open_snap") or {}).items())[-10:])
    st["mkt_auc"] = dict(sorted((st.get("mkt_auc") or {}).items())[-5:])
    st["auc_hot"] = dict(sorted((st.get("auc_hot") or {}).items())[-5:])
    st["marks"] = dict(list(st["marks"].items())[-30:])
    st["alert_sig"] = {k: v for k, v in (st.get("alert_sig") or {}).items() if k[:8] == today}
    st["alert_ts"] = {k: v for k, v in (st.get("alert_ts") or {}).items() if k[:8] == today}
    _rp = st.get("rec_picks")
    st["rec_picks"] = dict(list((_rp or {}).items())[-30:]) if isinstance(_rp, dict) else {}
    st["cool"] = {k: v for k, v in (st.get("cool") or {}).items()
                  if tdays_between(v, today, archive) <= 10}
    st["intraday"] = {k: v for k, v in (st.get("intraday") or {}).items() if v.get("d") == today}
    if (st.get("hot_scan") or {}).get("d") != today:
        st["hot_scan"] = {}
    if (st.get("zb_watch") or {}).get("d") != today:
        st["zb_watch"] = {}
    if (st.get("zb_emo_warn") or {}).get("d") != today:
        st["zb_emo_warn"] = {}
    # 4.6) 提示记录只留最近 2 天，更早的按日期归入 archive.json 对应快照
    if prune_alerts(st, archive, dt):
        save_json(archive_path, archive)

    if not trade_now and not au_changed:
        sig = [today, st["regime"], st["note"], len(st["positions"]), len(st["closed"]),
               len(st.get("auction") or []),
               [(x.get("code"), x.get("score")) for x in ((st.get("top3") or {}).get("items") or [])],
               [(g.get("theme"), g.get("strength"),
                 [(x.get("code"), x.get("score")) for x in (g.get("items") or [])])
                for g in ((st.get("theme_top3") or {}).get("items") or [])]]
        if st.get("idle_sig") == sig:
            print("[%s] 非交易时段状态无变化，跳过写盘 | %s" % (st["last_run"], st["regime"]), flush=True)
            return st
        st["idle_sig"] = sig
    else:
        st.pop("idle_sig", None)
    # 4.7) 当日交易快照随整站收盘快照归档，供前端选历史交易日时还原交易模块
    if trade_day and snap.get("td") == dt.strftime("%m-%d") and isinstance(archive, dict) \
            and isinstance(archive.get(today), dict):
        _mmdd = dt.strftime("%m-%d")
        archive[today]["trade"] = {
            "t": st["last_run"], "cash": st["cash"],
            "positions": st["positions"], "closed": st["closed"][-30:],
            "daily": st["daily"][-10:],
            "alerts": [a for a in st["alerts"] if str(a.get("t") or "").startswith(_mmdd)],
            "rec_picks": {today: (st.get("rec_picks") or {}).get(today) or []},
            "marks": {today: (st.get("marks") or {}).get(today) or []},
            "top3": st.get("top3"), "theme_top3": st.get("theme_top3"),
            "status": st.get("status"), "note": st.get("note"), "regime": st.get("regime"),
        }
        save_json(archive_path, archive)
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
