#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""轻量告警：Server酱 + 群机器人 webhook（企业微信 / 飞书 / 钉钉自动识别）。

环境变量（都可留空；留空即静默跳过，绝不影响抓取主流程）：
  SERVERCHAN_KEY   Server酱 SendKey（sctapi.ftqq.com）
  ALERT_WEBHOOK    群机器人 webhook 地址

用法：
  命令行：python3 alert.py "标题" "正文"        ← 工作流 if: failure() 步骤调用
  代码内：import alert; alert.push("标题", "正文", key="zt-mismatch", cooldown=6*3600)
          key 非空时同一 key 在 cooldown 秒内只发一次（状态落 alert_state.json）
"""
import json
import os
import sys
import time
import urllib.parse
import urllib.request

_HERE = os.path.dirname(os.path.abspath(__file__))
STATE = os.path.join(_HERE, "alert_state.json")


def _load():
    try:
        d = json.load(open(STATE, encoding="utf-8"))
        return d if isinstance(d, dict) else {}
    except Exception:
        return {}


def _save(d):
    try:
        tmp = STATE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(d, f, ensure_ascii=False, separators=(",", ":"))
        os.replace(tmp, STATE)
    except Exception:
        pass


def _send_serverchan(title, text):
    key = os.environ.get("SERVERCHAN_KEY", "").strip()
    if not key:
        return False
    try:
        body = urllib.parse.urlencode({"title": title[:100], "desp": text[:3500]}).encode()
        urllib.request.urlopen("https://sctapi.ftqq.com/%s.send" % key, data=body, timeout=8).read()
        return True
    except Exception as e:
        print("alert serverchan fail: %s" % e, flush=True)
        return False


def _send_webhook(title, text):
    url = os.environ.get("ALERT_WEBHOOK", "").strip()
    if not url:
        return False
    content = "%s\n%s" % (title, text)
    low = url.lower()
    if "feishu" in low or "larksuite" in low:
        payload = {"msg_type": "text", "content": {"text": content}}
    elif "dingtalk" in low:
        payload = {"msgtype": "text", "text": {"content": content}}
    else:  # 企业微信群机器人
        payload = {"msgtype": "text", "text": {"content": content}}
    try:
        req = urllib.request.Request(url, data=json.dumps(payload, ensure_ascii=False).encode(),
                                     headers={"Content-Type": "application/json"})
        urllib.request.urlopen(req, timeout=8).read()
        return True
    except Exception as e:
        print("alert webhook fail: %s" % e, flush=True)
        return False


def push(title, text, key=None, cooldown=4 * 3600):
    """推送告警，返回是否发出。key 非空时同 key 在 cooldown 秒内只发一次。"""
    now = time.time()
    if key:
        st = _load()
        if now - float(st.get(key) or 0) < cooldown:
            return False
        st[key] = now
        _save(st)
    a = _send_serverchan(title, text)
    b = _send_webhook(title, text)
    return a or b


if __name__ == "__main__":
    _title = sys.argv[1] if len(sys.argv) > 1 else "hots 告警"
    _msg = sys.argv[2] if len(sys.argv) > 2 else ""
    push(_title, _msg)
