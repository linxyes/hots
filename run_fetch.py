#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""带数据源熔断的抓取入口。

GitHub 托管 runner 访问国内行情接口时偶发超时；原脚本的「多天回退 + 多轮重试」
在接口不可用时会放大成十几分钟。这里在请求层按域名做熔断：同一域名连续失败 2 次后
本次运行直接跳过该域名，单次请求超时上限 12 秒并允许重试 1 次，让整轮抓取既有机会
跨过慢响应，又不会在某个源彻底不可用时无限重试，其余可用数据源照常产出快照。
"""
import sys
import threading
import time

import requests

import fetch_market as fm

MAX_TIMEOUT = 12.0
FAIL_THRESHOLD = 2

_lock = threading.Lock()
_fail = {}


def _host_key(url):
    try:
        host = url.split("/")[2].split(":")[0].lower()
    except Exception:
        return url
    parts = host.split(".")
    if len(parts) >= 3 and ".".join(parts[-2:]) in ("com.cn", "com.hk", "co.uk"):
        return ".".join(parts[-3:])
    return ".".join(parts[-2:]) if len(parts) >= 2 else host


def _is_open(host):
    with _lock:
        return _fail.get(host, 0) >= FAIL_THRESHOLD


def _mark_ok(host):
    with _lock:
        _fail[host] = 0


def _mark_bad(host):
    with _lock:
        _fail[host] = _fail.get(host, 0) + 1


def _cap(timeout):
    if isinstance(timeout, tuple):
        return tuple(min(float(x), MAX_TIMEOUT) for x in timeout)
    if timeout is None:
        return MAX_TIMEOUT
    return min(float(timeout), MAX_TIMEOUT)


def _request(method, url, headers, timeout, kw):
    host = _host_key(url)
    last = None
    for _ in range(2):
        if _is_open(host):
            raise requests.exceptions.ConnectionError("circuit open: " + host)
        try:
            r = method(url, headers=headers, timeout=_cap(timeout), **kw)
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
