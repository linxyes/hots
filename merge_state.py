#!/usr/bin/env python3
"""合并线上最新 trade_state 与本轮交易引擎产出的 trade_state。

背景：工作流每轮会 `git reset --hard origin/main` 再把本轮快照覆盖回去，
期间若线上 trade_state 被手工回填/修复（如恢复历史盘中提示记录），
直接覆盖会把线上独有的 alerts/rec_picks 冲掉。本脚本做无损合并：
  - alerts：两边按 (t,k,s) 去重取并集（保留历史，顺序去重，取最近 80 条）
  - rec_picks：按日期合并，同日按 code/name 去重（本轮字段覆盖线上，线上独有条目保留）
  - rec_codebook：合并（本轮优先）
  - 其余字段：本轮快照为准

用法：python3 merge_state.py <线上版本.json> <本轮快照.json> <输出.json>
"""
import json
import sys


def dedupe_alerts(a, b):
    out, seen = [], set()
    for lst in (a or [], b or []):
        for x in lst:
            if not isinstance(x, dict):
                continue
            k = (x.get("t"), x.get("k"), x.get("s"))
            if k in seen:
                continue
            seen.add(k)
            out.append(x)
    return out[-80:]


def merge_recs(a, b):
    out = {}
    days = list(dict.fromkeys(list((a or {}).keys()) + list((b or {}).keys())))
    for d in days:
        rows = []
        for src in ((a or {}).get(d) or [], (b or {}).get(d) or []):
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
    merged = dict(rnd)
    merged["alerts"] = dedupe_alerts(remote.get("alerts"), rnd.get("alerts"))
    merged["rec_picks"] = merge_recs(remote.get("rec_picks"), rnd.get("rec_picks"))
    book = dict(remote.get("rec_codebook") or {})
    book.update(rnd.get("rec_codebook") or {})
    merged["rec_codebook"] = book
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(merged, f, ensure_ascii=False, separators=(",", ":"))


if __name__ == "__main__":
    main()
