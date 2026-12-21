#!/usr/bin/env python3
"""v1 迁移与通道熔断回归（2026-12-21，E5 实测 + discovery 文档核查后的代码落地）。

- 版本选择：无 tools 走 GA v1；带 tools 走 v1alpha（保留 actionSpec.actionDisabled）
- 字段合法性：assist payload 不含 assistSkippingMode（v1 报 Unknown name）
  与 fileIds（v1/v1alpha schema 均无此字段，缺陷 V7）
- 熔断（语义对齐 POC 03 breaker.ts）：429 窗口计数冷却；TOS 措辞 403 冻结；
  普通 403 直通不冻结；/health 暴露熔断状态

不访问网络、不读取真实凭据、不修改 ~/.workbuddy/models.json。
运行：python3 tests/test_v1_migration.py（需 fastapi httpx google-auth）
"""
import importlib.util
import json
import os
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO = HERE.parent
SCRIPTS = REPO / "scripts"
PROXY = SCRIPTS / "streamassist_proxy.py"

PASS, FAIL = [], []


def check(name, cond, detail=""):
    (PASS if cond else FAIL).append(name)
    print(f"[{'PASS' if cond else 'FAIL'}] {name}" + (f"  {detail}" if detail else ""))


# ---------- 主进程加载（mock 凭据） ----------
os.environ.update({
    "GCP_PROJECT_ID": "verify-project",
    "GE_APP_ID": "verify-app",
    "GE_LOCATION": "global",
    "PROXY_API_KEY": "sk-verify-local",
})

import google.auth  # noqa: E402
import httpx  # noqa: E402
from fastapi import HTTPException  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402


class FakeCreds:
    valid = True
    token = "ya29.FAKE_TOKEN"

    def refresh(self, _req):
        self.valid = True


google.auth.default = lambda **_kw: (FakeCreds(), "verify-project")
sys.path.insert(0, str(SCRIPTS))
spec = importlib.util.spec_from_file_location("ge_proxy_migration", str(PROXY))
p = importlib.util.module_from_spec(spec)
spec.loader.exec_module(p)

CAPTURES = []  # streamAssist 调用：url + payload
POST_CAPTURES = []  # addContextFile 调用
UPSTREAM = {"lines": [], "status": 200, "body": b"{}"}


def sse_chunk(text=None, thought=False, session=None):
    c = {}
    if session:
        c["sessionInfo"] = {"session": session}
    if text is not None:
        c["answer"] = {"replies": [{"groundedContent": {"content": {"text": text, "thought": thought}}}]}
    return "data: " + json.dumps(c)


class FakeResp:
    def __init__(self):
        self.status_code = UPSTREAM["status"]
        self._body = UPSTREAM["body"]

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_a):
        return False

    async def aread(self):
        return self._body

    async def aiter_lines(self):
        for line in UPSTREAM["lines"]:
            yield line


def fake_stream(self, *args, **kwargs):
    CAPTURES.append({"url": kwargs.get("url", args[1] if len(args) > 1 else ""), "payload": kwargs.get("json")})
    return FakeResp()


class FakePostResp:
    status_code = 200

    def raise_for_status(self):
        pass

    def json(self):
        return {"session": SESSION_S1, "fileId": "F1"}


async def fake_post(self, url, **kwargs):
    POST_CAPTURES.append({"url": url, "json": kwargs.get("json")})
    return FakePostResp()


httpx.AsyncClient.stream = fake_stream
httpx.AsyncClient.post = fake_post

client = TestClient(p.app)
H = {"Authorization": "Bearer sk-verify-local"}
SESSION_S1 = "projects/verify-project/locations/global/collections/default_collection/engines/verify-app/sessions/S1"
ASSIST_URL_SUFFIX = "/assistants/default_assistant:streamAssist?alt=sse"


def call(body):
    return client.post("/v1/chat/completions", json=body, headers=H)


def chat_body(msgs, stream=False):
    return {"model": "ge-streamassist", "stream": stream, "messages": msgs}


def reset_breaker(**kw):
    p.BREAKER = p.ChannelBreaker(
        threshold=kw.get("threshold", 2),
        window_seconds=kw.get("window_seconds", 600),
        cooldown_seconds=kw.get("cooldown_seconds", 600),
    )


# ---------- 单元：ChannelBreaker ----------
b = p.ChannelBreaker(threshold=2, window_seconds=600, cooldown_seconds=600)
b.check()
check("熔断初始状态放行", True)

v = b.record_rejection(429, "{}")
check("429 一次仅记录不冷却",
      v == "rate_limit_recorded" and not b.snapshot()["cooldown_active"]
      and b.snapshot()["window_rate_limit_count"] == 1, f"verdict={v}")

v = b.record_rejection(429, "{}")
check("429 达阈值开启冷却", v == "rate_limit_cooldown_opened" and b.snapshot()["cooldown_active"],
      f"verdict={v} snap={b.snapshot()}")
try:
    b.check()
    check("冷却期 check 放行", False, "未抛异常")
except HTTPException as e:
    check("冷却期请求被拒 503", e.status_code == 503, f"status={e.status_code}")

b2 = p.ChannelBreaker(threshold=2, window_seconds=600, cooldown_seconds=600)
v = b2.record_rejection(403, 'error: "TOS_VIOLATION: your request violates policy"')
check("TOS 措辞 403 触发冻结", v == "tos_violation_frozen" and b2.snapshot()["frozen"],
      f"verdict={v}")
try:
    b2.check()
    check("冻结期 check 放行", False, "未抛异常")
except HTTPException as e:
    check("冻结期请求被拒 503", e.status_code == 503, f"status={e.status_code}")

b3 = p.ChannelBreaker(threshold=2, window_seconds=600, cooldown_seconds=600)
v = b3.record_rejection(403, 'PERMISSION_DENIED: Permission denied on resource project')
snap = b3.snapshot()
check("普通 403 直通不改变熔断状态",
      v == "passthrough" and not snap["frozen"] and not snap["cooldown_active"]
      and snap["window_rate_limit_count"] == 0, f"verdict={v} snap={snap}")

b4 = p.ChannelBreaker(threshold=2, window_seconds=600, cooldown_seconds=600)
b4._rate_limit_times = [time.time() - 999]  # 窗口外的陈旧计数
b4.record_rejection(429, "{}")
check("窗口外陈旧 429 不累计", b4.snapshot()["window_rate_limit_count"] == 1
      and not b4.snapshot()["cooldown_active"], f"snap={b4.snapshot()}")

# ---------- 集成：版本选择与字段合法性 ----------
UPSTREAM.update({"lines": [sse_chunk("OK"), sse_chunk(session=SESSION_S1)], "status": 200})

p.SESSION_POOL.clear()
r = call(chat_body([{"role": "user", "content": "hi"}], stream=False))
cap = CAPTURES[-1]
check("无 tools 走 v1 端点", r.status_code == 200 and f"/v1/projects/verify-project" in cap["url"]
      and "/v1alpha/" not in cap["url"] and cap["url"].endswith(ASSIST_URL_SUFFIX), cap["url"])
payload = cap["payload"]
check("v1 payload 无 assistSkippingMode", "assistSkippingMode" not in payload, f"keys={sorted(payload)}")
check("v1 payload 无 actionSpec", "actionSpec" not in payload)
check("v1 payload 无 fileIds（V7 修复）", "fileIds" not in payload)
check("v1 payload 保留 query.text 与 session",
      payload.get("query", {}).get("text") == "hi" and payload.get("session", "").endswith("/sessions/-"))

TOOLS = [{
    "type": "function",
    "function": {
        "name": "read_file",
        "description": "read a file",
        "parameters": {"type": "object", "properties": {"path": {"type": "string"}}, "required": ["path"]},
    },
}]
p.SESSION_POOL.clear()
UPSTREAM["lines"] = [sse_chunk('[[LOCAL_ACTION]]{"name": "read_file", "arguments": {"path": "a"}}[[/LOCAL_ACTION]]'),
                     sse_chunk(session=SESSION_S1)]
r = call({**chat_body([{"role": "user", "content": "read a"}], stream=False), "tools": TOOLS})
cap = CAPTURES[-1]
check("带 tools 走 v1alpha 端点", "/v1alpha/" in cap["url"] and "/v1/" not in cap["url"].replace("/v1alpha/", ""),
      cap["url"])
payload = cap["payload"]
check("v1alpha payload 保留 actionSpec.actionDisabled",
      payload.get("actionSpec", {}).get("actionDisabled") is True, f"actionSpec={payload.get('actionSpec')}")
check("v1alpha payload 同样无 assistSkippingMode", "assistSkippingMode" not in payload)
check("v1alpha payload 同样无 fileIds", "fileIds" not in payload)

# ---------- 集成：图片路径（V7 修复后仅 addContextFile，不注入 fileIds） ----------
p.SESSION_POOL.clear()
POST_CAPTURES.clear()
UPSTREAM["lines"] = [sse_chunk("看到了"), sse_chunk(session=SESSION_S1)]
img_body = chat_body([{
    "role": "user",
    "content": [
        {"type": "text", "text": "看图说话"},
        {"type": "image_url", "image_url": {"url": "data:image/png;base64,AAAA"}},
    ],
}], stream=False)
r = call(img_body)
payload = CAPTURES[-1]["payload"]
check("图片请求仍调用 addContextFile",
      bool(POST_CAPTURES) and POST_CAPTURES[0]["url"].endswith(":addContextFile"),
      f"posts={[(c['url'].split('/')[-1]) for c in POST_CAPTURES]}")
check("图片请求 assist payload 不含 fileIds（V7）", "fileIds" not in payload, f"keys={sorted(payload)}")
check("图片上传返回的 session 绑定 assist 调用",
      payload.get("session", "").endswith("/sessions/S1"), f"session={payload.get('session')!r}")

# ---------- 集成：熔断在请求链路上生效 ----------
# 场景一：429 两次 -> 冷却，后续请求 503
reset_breaker()
UPSTREAM.update({"lines": [], "status": 429, "body": b'{"error": {"code": 429, "message": "RESOURCE_EXHAUSTED"}}'})
r1 = call(chat_body([{"role": "user", "content": "q1"}], stream=False))
r2 = call(chat_body([{"role": "user", "content": "q2"}], stream=False))
check("上游 429 映射为客户端 429", r1.status_code == 429 and r2.status_code == 429,
      f"r1={r1.status_code} r2={r2.status_code}")
UPSTREAM.update({"lines": [sse_chunk("OK"), sse_chunk(session=SESSION_S1)], "status": 200, "body": b"{}"})
r3 = call(chat_body([{"role": "user", "content": "q3"}], stream=False))
check("429 达阈值后请求被拒 503 冷却", r3.status_code == 503, f"r3={r3.status_code} body={r3.json()}")

# 场景二：TOS 措辞 403 -> 冻结
reset_breaker()
UPSTREAM.update({"lines": [], "status": 403,
                 "body": b'{"error": {"code": 403, "message": "TOS_VIOLATION: account flagged"}}'})
r1 = call(chat_body([{"role": "user", "content": "q1"}], stream=False))
check("TOS 403 返回 503 并冻结通道", r1.status_code == 503 and p.BREAKER.snapshot()["frozen"],
      f"r1={r1.status_code}")
r2 = call(chat_body([{"role": "user", "content": "q2"}], stream=False))
check("冻结后后续请求一律 503", r2.status_code == 503, f"r2={r2.status_code}")

# 场景三：普通 403 -> 502 直通，不冻结
reset_breaker()
UPSTREAM.update({"lines": [], "status": 403,
                 "body": b'{"error": {"code": 403, "message": "PERMISSION_DENIED on project"}}'})
r1 = call(chat_body([{"role": "user", "content": "q1"}], stream=False))
check("普通 403 返回 502 不冻结", r1.status_code == 502 and not p.BREAKER.snapshot()["frozen"],
      f"r1={r1.status_code} snap={p.BREAKER.snapshot()}")
UPSTREAM.update({"lines": [sse_chunk("OK"), sse_chunk(session=SESSION_S1)], "status": 200, "body": b"{}"})
r2 = call(chat_body([{"role": "user", "content": "q2"}], stream=False))
check("普通 403 后通道仍可用", r2.status_code == 200, f"r2={r2.status_code}")

# ---------- /health 暴露熔断状态 ----------
reset_breaker()
h = client.get("/health").json()
check("/health 含 api_version_default=v1", h.get("api_version_default") == "v1", f"health={h}")
check("/health 含 breaker 快照",
      isinstance(h.get("breaker"), dict) and {"frozen", "cooldown_active", "threshold"} <= set(h["breaker"]),
      f"breaker={h.get('breaker')}")

# ---------- 汇总 ----------
print(f"\n== v1_migration: {len(PASS)} PASS / {len(FAIL)} FAIL ==")
if FAIL:
    for name in FAIL:
        print(f"  FAIL: {name}")
    sys.exit(1)
