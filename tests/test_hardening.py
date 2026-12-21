#!/usr/bin/env python3
"""安全加固回归：驱动 streamassist_proxy 验证 POC 01 四个实测缺陷的修复。

- V1 无 Authorization 头不再放行（一律 401）
- V2 PROXY_API_KEY 未配置时拒绝启动（子进程验证）
- V5 非流式路径对上游非 JSON 行容错跳过
- V6 会话前缀哈希只取稳定字段，reasoning_content / tool_call id 变化不影响复用

不访问网络、不读取真实凭据、不修改 ~/.workbuddy/models.json。
运行：python3 tests/test_hardening.py（需 fastapi httpx google-auth）
"""
import importlib.util
import json
import os
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO = HERE.parent
SCRIPTS = REPO / "scripts"
PROXY = SCRIPTS / "streamassist_proxy.py"

PASS, FAIL = [], []


def check(name, cond, detail=""):
    (PASS if cond else FAIL).append(name)
    print(f"[{'PASS' if cond else 'FAIL'}] {name}" + (f"  {detail}" if detail else ""))


# ---------- V2: 子进程加载，未配置 Key 必须拒绝启动 ----------
def load_module_env(env):
    code = (
        "import importlib.util, sys;"
        "spec = importlib.util.spec_from_file_location('ge_proxy', sys.argv[1]);"
        "m = importlib.util.module_from_spec(spec);"
        "spec.loader.exec_module(m)"
    )
    return subprocess.run(
        [sys.executable, "-c", code, str(PROXY)],
        env=env, capture_output=True, text=True, timeout=60,
    )


base_env = {
    "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
    "GCP_PROJECT_ID": "verify-project",
    "GE_APP_ID": "verify-app",
    "GE_LOCATION": "global",
}
r = load_module_env(base_env)  # 无 PROXY_API_KEY
check("V2 未配置 PROXY_API_KEY 拒绝启动", r.returncode != 0 and "PROXY_API_KEY" in r.stderr,
      f"rc={r.returncode} stderr~={r.stderr[:120]!r}")
r = load_module_env({**base_env, "PROXY_API_KEY": "sk-verify-local"})
check("V2 配置 Key 后可正常加载", r.returncode == 0, f"rc={r.returncode} stderr~={r.stderr[:200]!r}")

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
spec = importlib.util.spec_from_file_location("ge_proxy_hardening", str(PROXY))
p = importlib.util.module_from_spec(spec)
spec.loader.exec_module(p)

CAPTURES = []
UPSTREAM = {"lines": [], "status": 200}


def sse_chunk(text=None, thought=False, session=None):
    c = {}
    if session:
        c["sessionInfo"] = {"session": session}
    if text is not None:
        c["answer"] = {"replies": [{"groundedContent": {"content": {"text": text, "thought": thought}}}]}
    return "data: " + json.dumps(c)


class FakeResp:
    status_code = 200

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_a):
        return False

    def raise_for_status(self):
        pass

    async def aread(self):
        return b"{}"

    async def aiter_lines(self):
        for line in UPSTREAM["lines"]:
            yield line


def fake_stream(self, *args, **kwargs):
    CAPTURES.append({"payload": kwargs.get("json"), "headers": kwargs.get("headers")})
    return FakeResp()


class FakePostResp:
    status_code = 200

    def raise_for_status(self):
        pass

    def json(self):
        return {}


async def fake_post(self, url, **kwargs):
    return FakePostResp()


httpx.AsyncClient.stream = fake_stream
httpx.AsyncClient.post = fake_post

client = TestClient(p.app)
H = {"Authorization": "Bearer sk-verify-local"}
SESSION_S1 = "projects/verify-project/locations/global/collections/default_collection/engines/verify-app/sessions/S1"


def call(body, headers=None):
    return client.post("/v1/chat/completions", json=body,
                       headers=headers if headers is not None else H)


def chat_body(msgs, stream=False):
    return {"model": "ge-streamassist", "stream": stream, "messages": msgs}


# ---------- V1: 鉴权强制 ----------
r = client.post("/v1/chat/completions", json=chat_body([{"role": "user", "content": "hi"}]))
check("V1 无 Authorization 头返回 401", r.status_code == 401, f"status={r.status_code}")
r = call(chat_body([{"role": "user", "content": "hi"}]), headers={"Authorization": "Bearer "})
check("V1 空 Bearer 令牌返回 401", r.status_code == 401, f"status={r.status_code}")
r = call(chat_body([{"role": "user", "content": "hi"}]), headers={"Authorization": "Bearer WRONG_KEY"})
check("V1 错误 Key 返回 401", r.status_code == 401, f"status={r.status_code}")
UPSTREAM["lines"] = [sse_chunk("OK"), sse_chunk(session=SESSION_S1)]
r = call(chat_body([{"role": "user", "content": "hi"}]))
check("V1 正确 Key 正常放行", r.status_code == 200 and r.json()["choices"][0]["message"]["content"] == "OK",
      f"status={r.status_code}")
r = call(chat_body([{"role": "user", "content": "hi"}]), headers={"Authorization": "Bearer ya29.CLIENT_TOKEN"})
check("V1 客户端 ya29 令牌透传上游",
      r.status_code == 200 and CAPTURES[-1]["headers"]["Authorization"] == "Bearer ya29.CLIENT_TOKEN",
      f"status={r.status_code} upstream_auth={CAPTURES[-1]['headers'].get('Authorization')!r}")

# ---------- V5: 非流式对非 JSON 行容错 ----------
UPSTREAM["lines"] = [
    "data: this is not json {{{",
    sse_chunk("OK"),
    "data:",
    sse_chunk(session=SESSION_S1),
]
r = call(chat_body([{"role": "user", "content": "hi"}], stream=False))
check("V5 非流式容忍非 JSON 行不崩溃",
      r.status_code == 200 and r.json()["choices"][0]["message"]["content"] == "OK",
      f"status={r.status_code}")

# ---------- V6: 会话前缀哈希的稳定性 ----------
p.SESSION_POOL.clear()
t1_msgs = [{"role": "user", "content": "first question"}]
t1_assistant = {"role": "assistant", "content": "first answer",
                "reasoning_content": "thinking...",
                "tool_calls": [{"id": "call_aaa", "type": "function",
                                "function": {"name": "read_file", "arguments": "{\"path\":\"a\"}"}}]}
UPSTREAM["lines"] = [sse_chunk("first answer"), sse_chunk(session=SESSION_S1)]
r = call(chat_body(t1_msgs, stream=False))
check("V6 第一轮建立会话缓存", r.status_code == 200 and len(p.SESSION_POOL) == 1,
      f"pool={list(p.SESSION_POOL.keys())[:1]}")

t2_msgs = [
    {"role": "user", "content": "first question"},
    # 客户端回传：去掉 reasoning_content、多一个 name 字段（正文未变）
    {"role": "assistant", "content": "first answer", "reasoning_content": "echoed thinking", "name": "assistant"},
    {"role": "user", "content": "second question"},
]
UPSTREAM["lines"] = [sse_chunk("second answer"), sse_chunk(session=SESSION_S1)]
r = call(chat_body(t2_msgs, stream=False))
payload = CAPTURES[-1]["payload"]
reused = payload.get("session", "").endswith("/sessions/S1")
check("V6 回传历史字段变化仍命中会话复用", r.status_code == 200 and reused,
      f"session={payload.get('session')!r}")

# 工具轮回传：tool_call id 被客户端改写，哈希不受影响
p.SESSION_POOL.clear()
ACTION_BLOCK = '[[LOCAL_ACTION]]{"name": "read_file", "arguments": {"path": "a"}}[[/LOCAL_ACTION]]'
TOOLS = [{
    "type": "function",
    "function": {
        "name": "read_file",
        "description": "read a file",
        "parameters": {"type": "object", "properties": {"path": {"type": "string"}}, "required": ["path"]},
    },
}]
tool_t1 = [{"role": "user", "content": "read a"}]
UPSTREAM["lines"] = [sse_chunk(ACTION_BLOCK), sse_chunk(session=SESSION_S1)]
r = call({**chat_body(tool_t1, stream=False), "tools": TOOLS})
tool_calls = r.json()["choices"][0]["message"]["tool_calls"]
check("V6 工具轮第一轮返回 tool_calls", r.json()["choices"][0]["finish_reason"] == "tool_calls" and len(tool_calls) == 1,
      f"finish={r.json()['choices'][0].get('finish_reason')}")

tool_t2 = [
    {"role": "user", "content": "read a"},
    {"role": "assistant", "content": None,
     "tool_calls": [{**tool_calls[0], "id": "call_rewritten_by_client"}]},
    {"role": "tool", "tool_call_id": "call_rewritten_by_client", "content": "file body"},
    {"role": "user", "content": "summarize"},
]
UPSTREAM["lines"] = [sse_chunk("done"), sse_chunk(session=SESSION_S1)]
r = call({**chat_body(tool_t2, stream=False), "tools": TOOLS})
payload = CAPTURES[-1]["payload"]
reused = payload.get("session", "").endswith("/sessions/S1")
check("V6 工具轮 tool_call id 改写仍命中复用", r.status_code == 200 and reused,
      f"session={payload.get('session')!r}")

t3_msgs = [
    {"role": "user", "content": "first question"},
    {"role": "assistant", "content": "内容被改写过"},
    {"role": "user", "content": "second question"},
]
UPSTREAM["lines"] = [sse_chunk("third answer"), sse_chunk(session=SESSION_S1)]
r = call(chat_body(t3_msgs, stream=False))
payload = CAPTURES[-1]["payload"]
not_reused = payload.get("session", "").endswith("/sessions/-")
check("V6 正文真变化不误命中旧会话", r.status_code == 200 and not_reused,
      f"session={payload.get('session')!r}")

h1 = p.hash_messages([t1_assistant])
t1_assistant_variant = {"role": "assistant", "content": "first answer",
                        "tool_calls": [{"id": "call_zzz", "type": "function",
                                        "function": {"name": "read_file", "arguments": "{\"path\":\"a\"}"}}]}
check("V6 哈希忽略 reasoning_content 与 tool_call id", p.hash_messages([t1_assistant_variant]) == h1)
check("V6 哈希对正文变化敏感",
      p.hash_messages([{"role": "user", "content": "a"}]) != p.hash_messages([{"role": "user", "content": "b"}]))

# ---------- 汇总 ----------
print(f"\n== hardening: {len(PASS)} PASS / {len(FAIL)} FAIL ==")
if FAIL:
    for name in FAIL:
        print(f"  FAIL: {name}")
    sys.exit(1)
