#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""带数据源熔断的抓取入口。

GitHub 托管 runner 访问国内行情接口时偶发超时；原脚本的「多天回退 + 多轮重试」
在接口不可用时会放大成十几分钟。这里在请求层按域名做熔断：同一域名连续失败 2 次后
本次运行直接跳过该域名；同花顺主站（核心榜单）不参与熔断并放宽到 18 秒 + 重试 1 次，
尽量让它跨过慢响应。其余可用数据源照常产出快照。
"""
import sys
import threading
import time

import json
import os

import requests

import fetch_market as fm

MAX_TIMEOUT = 12.0
CRITICAL_TIMEOUT = 18.0
FAIL_THRESHOLD = 2
CRITICAL = ("10jqka.com.cn",)

# 熔断状态跨轮持久化：抓取是「一轮一进程」，进程内计数随退出归零、等于假熔断。
# 只对开盘啦（longhuvip）持久化：一轮里它会被打十几次，连挂两轮就该让它歇 5 分钟；
# 冷却结束半开试探一次，成功即复位并清掉 trips，失败则冷却翻倍（5→10→20→30 分钟封顶）。
PERSIST = ("longhuvip.com",)
STATE_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "kpl_state.json")
BASE_COOLDOWN = 300
MAX_COOLDOWN = 1800

_lock = threading.Lock()
_fail = {}


def _load_state():
    try:
        d = json.load(open(STATE_FILE, encoding="utf-8"))
        return d if isinstance(d, dict) else {}
    except Exception:
        return {}


_state = _load_state()


def _save_state():
    try:
        tmp = STATE_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(_state, f, ensure_ascii=False, separators=(",", ":"))
        os.replace(tmp, STATE_FILE)
    except Exception:
        pass


def _persist(host):
    return any(host == p or host.endswith("." + p) for p in PERSIST)


def _host_key(url):
    try:
        host = url.split("/")[2].split(":")[0].lower()
    except Exception:
        return url
    parts = host.split(".")
    if len(parts) >= 3 and ".".join(parts[-2:]) in ("com.cn", "com.hk", "co.uk"):
        return ".".join(parts[-3:])
    return ".".join(parts[-2:]) if len(parts) >= 2 else host


def _is_critical(host):
    return any(host == c or host.endswith("." + c) for c in CRITICAL)


def _is_open(host):
    if _is_critical(host):
        return False
    with _lock:
        if _persist(host):
            until = float((_state.get(host) or {}).get("until") or 0)
            if until and time.time() < until:
                return True
            if until and _fail.get(host, 0) >= FAIL_THRESHOLD:
                # 冷却结束：半开，放行一次试探（成功则 _mark_ok 复位，失败则 trips+1 冷却翻倍）
                _fail[host] = FAIL_THRESHOLD - 1
        return _fail.get(host, 0) >= FAIL_THRESHOLD


def _mark_ok(host):
    with _lock:
        _fail[host] = 0
        if host in _state:
            _state.pop(host, None)
            _save_state()


def _mark_bad(host):
    with _lock:
        n = _fail.get(host, 0) + 1
        _fail[host] = n
        if _persist(host) and n >= FAIL_THRESHOLD:
            rec = _state.get(host) or {}
            trips = int(rec.get("trips") or 0) + 1
            cd = min(MAX_COOLDOWN, BASE_COOLDOWN * (2 ** (trips - 1)))
            _state[host] = {"until": time.time() + cd, "trips": trips}
            _save_state()
            print("[circuit] %s 熔断 %ds（连续第 %d 次）" % (host, cd, trips), flush=True)


def _cap(host, timeout):
    limit = CRITICAL_TIMEOUT if _is_critical(host) else MAX_TIMEOUT
    if isinstance(timeout, tuple):
        return tuple(min(float(x), limit) for x in timeout)
    if timeout is None:
        return limit
    return min(float(timeout), limit)


def _request(method, url, headers, timeout, kw):
    host = _host_key(url)
    last = None
    for _ in range(2):
        if _is_open(host):
            raise requests.exceptions.ConnectionError("circuit open: " + host)
        try:
            r = method(url, headers=headers, timeout=_cap(host, timeout), **kw)
        except Exception as e:
            _mark_bad(host)
            last = e
            time.sleep(0.5)
            continue
        if r.status_code == 200:
            _mark_ok(host)
            return r
        _mark_bad(host)
        last = RuntimeError("HTTP %s" % r.status_code)
        time.sleep(0.5)
    if last is None:
        last = requests.exceptions.ConnectionError("circuit open: " + host)
    raise last


def fast_get(url, headers=None, retries=0, timeout=15, **kw):
    return _request(requests.get, url, headers or fm.SINA_HEAD, timeout, kw)


def fast_post(url, headers=None, retries=0, timeout=15, **kw):
    return _request(requests.post, url, headers or fm.SINA_HEAD, timeout, kw)


fm.get = fast_get
fm.post = fast_post

if __name__ == "__main__":
    fm.main(sys.argv[1] if len(sys.argv) > 1 else "market_latest.json")
