#!/usr/bin/env python3
"""合并线上最新 trade_state 与本轮交易引擎产出的 trade_state。

背景：工作流每轮会 `git reset --hard origin/main` 再把本轮快照覆盖回去，
期间若线上 trade_state 被手工回填/修复（如恢复历史盘中提示记录），
直接覆盖会把线上独有的 alerts/rec_picks 冲掉。本脚本做无损合并：
  - alerts：两边按 (t,k,s) 去重取并集（保留历史，顺序去重，取最近 80 条）；
    本轮标记 alert_cleared_day=今日（已清理当日超窗提示）时，当日 08:00–16:00 之外的旧提示不再从线上合回来
  - rec_picks：按日期合并，同日按 code/name 去重（本轮字段覆盖线上，线上独有条目保留）
  - rec_codebook：合并（本轮优先）
  - 其余字段：本轮快照为准

用法：python3 merge_state.py <线上版本.json> <本轮快照.json> <输出.json>
"""
import datetime
import json
import re
import sys


def alert_day(t, now):
    m = re.match(r"(\d\d)-(\d\d) ", t or "")
    if not m:
        return "99999999"
    mm, dd = int(m.group(1)), int(m.group(2))
    y = now.year - 1 if (mm, dd) > (now.month, now.day) else now.year
    return "%04d%02d%02d" % (y, mm, dd)


def alert_hm(t):
    m = re.search(r"\d\d-\d\d (\d\d):(\d\d)", t or "")
    return int(m.group(1)) * 100 + int(m.group(2)) if m else -1


def alert_in_window(t, now):
    """提示是否落在交易日（工作日）08:00–16:00；超窗或周末记录一律不合回。"""
    m = re.search(r"(\d\d)-(\d\d) (\d\d):(\d\d)", t or "")
    if not m:
        return False
    mm, dd, hh, mi = (int(x) for x in m.groups())
    if not (800 <= hh * 100 + mi <= 1600):
        return False
    y = now.year - 1 if (mm, dd) > (now.month, now.day) else now.year
    try:
        return datetime.datetime(y, mm, dd, tzinfo=now.tzinfo).weekday() < 5
    except ValueError:
        return False


def dedupe_alerts(a, b, drop_day=None):
    now = datetime.datetime.now(datetime.timezone(datetime.timedelta(hours=8)))
    out, seen = [], set()
    for lst in (a or [], b or []):
        for x in lst:
            if not isinstance(x, dict):
                continue
            # 提示记录统一限制在工作日 08:00–16:00（含历史与周末），防止超窗旧提示合回来
            if not alert_in_window(x.get("t") or "", now):
                continue
            k = (x.get("t"), x.get("k"), x.get("s"))
            if k in seen:
                continue
            seen.add(k)
            out.append(x)
    out = out[-160:]
    days = set(alert_day(x.get("t"), now) for x in out)
    keep = set(sorted(days)[-2:])   # 与 trade_sim.ALERT_KEEP_DAYS 一致：仅保留最近 2 天
    return [x for x in out if alert_day(x.get("t"), now) in keep]


def norm_rec_day(d, now):
    """跨年误写到未来年份/月份的推荐池键（如 2027-01-01 写入的 20271231）并回上一年。"""
    if len(d) == 8 and d.isdigit():
        y, mm = int(d[:4]), int(d[4:6])
        if y > now.year or (y == now.year and mm > now.month):
            return "%04d%s" % (now.year - 1, d[4:])
    return d


def merge_recs(a, b):
    now = datetime.datetime.now(datetime.timezone(datetime.timedelta(hours=8)))
    left, right = {}, {}
    for src, dst in ((a or {}, left), (b or {}, right)):
        for k, v in src.items():
            dst.setdefault(norm_rec_day(k, now), []).extend(v or [])
    out = {}
    days = list(dict.fromkeys(list(left.keys()) + list(right.keys())))
    for d in days:
        rows = []
        for src in (left.get(d) or [], right.get(d) or []):
            for x in src:
                if not isinstance(x, dict):
                    continue
                cur = next((y for y in rows
                            if (x.get("code") and y.get("code") == x.get("code"))
                            or (x.get("name") and y.get("name") == x.get("name"))), None)
                if cur is None:
                    rows.append(dict(x))
                else:
                    cur.update({k: v for k, v in x.items() if v not in (None, "")})
        out[d] = rows
    return dict(list(out.items())[-30:])


def main():
    remote_path, round_path, out_path = sys.argv[1], sys.argv[2], sys.argv[3]
    with open(remote_path, encoding="utf-8") as f:
        remote = json.load(f)
    with open(round_path, encoding="utf-8") as f:
        rnd = json.load(f)
    if not isinstance(remote, dict):
        remote = {}
    if not isinstance(rnd, dict):
        rnd = {}
    now = datetime.datetime.now(datetime.timezone(datetime.timedelta(hours=8)))
    today = now.strftime("%Y%m%d")
    drop_day = today if rnd.get("alert_cleared_day") == today else None
    merged = dict(rnd)
    merged["alerts"] = dedupe_alerts(remote.get("alerts"), rnd.get("alerts"), drop_day=drop_day)
    merged["rec_picks"] = merge_recs(remote.get("rec_picks"), rnd.get("rec_picks"))
    book = dict(remote.get("rec_codebook") or {})
    book.update(rnd.get("rec_codebook") or {})
    merged["rec_codebook"] = book
    # 去重签名与冷却时间取并集（本轮优先），避免并发合并丢掉 alert_sig 造成同条提示重复写入
    sig = dict(remote.get("alert_sig") or {})
    sig.update(rnd.get("alert_sig") or {})
    merged["alert_sig"] = sig
    cool_ts = dict(remote.get("alert_ts") or {})
    cool_ts.update(rnd.get("alert_ts") or {})
    merged["alert_ts"] = cool_ts
    chg_cool = dict(remote.get("chg_cool") or {})
    chg_cool.update(rnd.get("chg_cool") or {})
    merged["chg_cool"] = chg_cool
    if drop_day:                    # 非交易日清理：当日签名/冷却也一并丢弃，防止次日沿用
        for kk in ("alert_sig", "alert_ts", "chg_cool"):
            merged[kk] = {k: v for k, v in merged[kk].items() if not str(k).startswith(drop_day)}
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(merged, f, ensure_ascii=False, separators=(",", ":"))


if __name__ == "__main__":
    main()
