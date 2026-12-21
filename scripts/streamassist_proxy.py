#!/usr/bin/env python3
"""OpenAI <-> Google Cloud Discovery Engine `streamAssist` 双向协议适配网关。

将 Gemini Enterprise 的 Discovery Engine `streamAssist`（App Engine / Assistant）
包装成 OpenAI 兼容的 `/v1/chat/completions`（流式 + 非流式）与 `/v1/models`，
供 WorkBuddy 以「自定义模型」方式接入，对齐以下机制：
  1. 思考过程折叠   -> thought:true 分片映射为 delta.reasoning_content
  2. Agent 工具调用  -> 提示词双向桥接 [[TOOL_CALL]] <-> delta.tool_calls
  3. 多轮上下文     -> 最长消息前缀 Hash -> session 缓存池
  4. 图片理解       -> Base64 图片经 sessions:addContextFile 挂到会话上下文
  5. 通道熔断       -> 429 窗口计数冷却；TOS 措辞 403 冻结（语义对齐 POC 03）

关键修正（相对原始方案）：
  - 修复 tool 角色消息的序列化 bug
  - 修正 ADC 无 quota_project 时需手动加 X-Goog-User-Project 头
版本迁移（E5 实测 + v1/v1alpha discovery 文档核查，2026-12-21）：
  - 默认走 GA 版 v1；仅带 tools 的请求走 v1alpha（保留 actionSpec.actionDisabled，
    v1 无 actionSpec，该开关防止 GE 服务端内置动作抢答）
  - 移除 assistSkippingMode：v1 报 Unknown name（E5 D 臂实测），v1alpha 不带该
    字段也正常回复（E5 C 臂），「跳过」问题当日未复现
  - 移除 fileIds 注入（缺陷 V7）：该字段在 v1/v1alpha schema 中均不存在，真实
    上游必 400；图片改为仅 addContextFile 挂会话上下文，模型是否自动可见待真实
    链路验证（历史上该路径从未通过真实上游，mock 断言只验了本端 payload 形状）
安全加固（POC 01 实测缺陷修复，2026-12-21）：
  - V1: 无 Authorization 头的请求不再放行，一律 401
  - V2: 移除硬编码默认 API Key，PROXY_API_KEY 未配置时拒绝启动
  - V5: 非流式路径对上游 SSE 中的非 JSON 行做容错跳过
  - V6: 会话前缀哈希只取稳定字段（role/文本/工具名与参数），
        不再受 reasoning_content、message.name、tool_call id 等易变字段影响
"""

import hashlib
import json
import logging
import os
import re
import sys
import time
import uuid
from typing import Any, AsyncGenerator

import google.auth
import google.auth.transport.requests
import httpx
from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.responses import JSONResponse, StreamingResponse

# ================= 诊断日志（输出到 stderr，便于 run.sh 重定向留痕） =================
logging.basicConfig(
    level=os.getenv("GE_LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    stream=sys.stderr,
    force=True,
)
log = logging.getLogger("ge-proxy")

# ================= 自动加载同目录 .env（如存在，不覆盖已有环境变量） =================
def _load_dotenv() -> None:
    env_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env")
    if not os.path.isfile(env_path):
        return
    with open(env_path, "r", encoding="utf-8") as f:
        for raw in f:
            line = raw.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            k = k.strip()
            v = v.strip().strip('"').strip("'")
            if k and k not in os.environ:
                os.environ[k] = v


_load_dotenv()

# ================= 环境变量配置 =================
PROJECT_ID = os.getenv("GCP_PROJECT_ID", "").strip()
LOCATION = os.getenv("GE_LOCATION", "global").strip()  # "global" | "us" | "eu"
APP_ID = os.getenv("GE_APP_ID", "").strip()
PROXY_API_KEY = os.getenv("PROXY_API_KEY", "").strip()  # V2: 不再有默认值，未配置即拒绝启动
HOST = os.getenv("GE_HOST", "127.0.0.1").strip()
PORT = int(os.getenv("GE_PORT", "8000"))

if not PROJECT_ID or not APP_ID:
    raise SystemExit(
        "[ERROR] 缺少必填环境变量 GCP_PROJECT_ID 或 GE_APP_ID。"
        "请在同目录 .env 或环境变量中配置后重启。"
    )
if not PROXY_API_KEY:
    raise SystemExit(
        "[ERROR] 缺少必填环境变量 PROXY_API_KEY（本地网关鉴权 Key）。\n"
        "生成一个：openssl rand -hex 24\n"
        "写入同目录 .env（PROXY_API_KEY=...）或环境变量后重启。"
    )

# 模型名 -> 引擎底层生成模型（generationSpec.modelId）
# 值与引擎 modelConfigs 中 MODEL_ENABLED 的 key 一致（已实测可用）。
MODEL_MAP: dict[str, str] = {
    "ge-streamassist": "",  # 空 = 使用 default_assistant 的引擎默认模型
    "ge-neon": "gemini-4-neon",
    "ge-carbon": "gemini-4-carbon",
    "ge-argon": "gemini-4-argon",
    "ge-hydrogen": "gemini-4-hydrogen",
    "ge-2.5-pro": "gemini-2.5-pro",
    "ge-3.8-flash": "gemini-3.8-flash",
}

API_HOST = (
    "discoveryengine.googleapis.com"
    if LOCATION == "global"
    else f"{LOCATION}-discoveryengine.googleapis.com"
)
BASE_ENGINE_PATH = (
    f"projects/{PROJECT_ID}/locations/{LOCATION}"
    f"/collections/default_collection/engines/{APP_ID}"
)

app = FastAPI(title="WorkBuddy StreamAssist OpenAI Proxy")

# 历史消息前缀 Hash -> Discovery Engine Session 路径缓存池
SESSION_POOL: dict[str, str] = {}

_adc_creds, _adc_project = google.auth.default(
    scopes=["https://www.googleapis.com/auth/cloud-platform"]
)

ACTION_OPEN = "[[LOCAL_ACTION]]"
ACTION_CLOSE = "[[/LOCAL_ACTION]]"
ACTION_PATTERN = re.compile(
    r"\[\[LOCAL_ACTION\]\]\s*(?:```(?:json)?\s*)?(.*?)(?:\s*```)?\s*\[\[/LOCAL_ACTION\]\]",
    re.DOTALL,
)

# 流式尾部缓冲长度：GE 模型会在回答末尾输出 "---" 给「推荐问题」占位，
# 推荐问题本体在 inlineData 里被跳过，于是 "---" 成了孤儿分隔符。
# 保留末尾 TAIL_HOLD 个字符待流结束后清洗，避免把 "---" 透传给客户端。
TAIL_HOLD = 16


def strip_trailing_separator(text: str) -> str:
    """剥离回答末尾的 "---"（及中文破折号）孤儿分隔符与其前后空白。"""
    return re.sub(r"\s*[-\u2014\u2015\u2500]{3,}\s*$", "", text).rstrip()


class ChannelBreaker:
    """通道级熔断器（本代理单坐席身份，实例即通道）。

    语义对齐 POC 03 agy-shell 的 breaker.ts：
      - 窗口内 429 达到阈值 -> 进入冷却期，冷却结束自动恢复
      - 403 且响应体含 TOS 违规措辞 -> 通道冻结，须重启进程恢复
      - 其余上游错误不改变熔断状态
    """

    TOS_MARKERS = (
        "TOS_VIOLATION",
        "TERMS_OF_SERVICE",
        "terms of service",
        "violation of the terms",
        "prohibited",
        "abuse",
    )

    def __init__(self, threshold: int, window_seconds: int, cooldown_seconds: int):
        self.threshold = threshold
        self.window_seconds = window_seconds
        self.cooldown_seconds = cooldown_seconds
        self._rate_limit_times: list[float] = []
        self.frozen = False
        self.frozen_reason = ""
        self.cooldown_until = 0.0

    def check(self) -> None:
        """熔断生效（冻结或冷却中）时抛 503，否则放行。"""
        if self.frozen:
            raise HTTPException(
                status_code=503,
                detail=f"通道已冻结（上游 TOS 违规判定）：{self.frozen_reason}",
            )
        remaining = self.cooldown_until - time.time()
        if remaining > 0:
            raise HTTPException(
                status_code=503,
                detail=f"上游限速熔断冷却中，约 {int(remaining) + 1} 秒后恢复",
            )

    def record_rate_limit(self) -> bool:
        """记录一次 429；窗口内达到阈值则开启冷却并清空计数，返回是否开启。"""
        now = time.time()
        self._rate_limit_times = [
            t for t in self._rate_limit_times if now - t <= self.window_seconds
        ]
        self._rate_limit_times.append(now)
        if len(self._rate_limit_times) >= self.threshold:
            self.cooldown_until = now + self.cooldown_seconds
            self._rate_limit_times.clear()
            log.error(
                "上游 429 达到阈值 %d 次，熔断冷却 %d 秒",
                self.threshold,
                self.cooldown_seconds,
            )
            return True
        return False

    def record_rejection(self, status_code: int, body_text: str) -> str:
        """按上游错误状态与响应体分类处置，返回判定结果（供日志与响应映射）。"""
        if status_code == 429:
            opened = self.record_rate_limit()
            return "rate_limit_cooldown_opened" if opened else "rate_limit_recorded"
        if status_code == 403 and any(
            marker.lower() in body_text.lower() for marker in self.TOS_MARKERS
        ):
            self.frozen = True
            self.frozen_reason = body_text[:200]
            log.critical(
                "上游 403 含 TOS 违规措辞，通道冻结直至重启: %.200s", body_text
            )
            return "tos_violation_frozen"
        return "passthrough"

    def snapshot(self) -> dict[str, Any]:
        remaining = self.cooldown_until - time.time()
        return {
            "frozen": self.frozen,
            "frozen_reason": self.frozen_reason,
            "cooldown_active": remaining > 0,
            "cooldown_remaining_seconds": max(0, int(remaining)),
            "window_rate_limit_count": len(self._rate_limit_times),
            "threshold": self.threshold,
        }


BREAKER = ChannelBreaker(
    threshold=int(os.getenv("GE_429_THRESHOLD", "2")),
    window_seconds=int(os.getenv("GE_WINDOW_SECONDS", "600")),
    cooldown_seconds=int(os.getenv("GE_COOLDOWN_SECONDS", "600")),
)


def get_bearer_token(auth_header: str | None) -> str:
    """校验客户端凭据，返回用于上游调用的 Google 访问令牌。

    两条合法路径：
      - Bearer ya29.*：客户端直传自己的 Google OAuth 短期令牌（多身份归因预留）。
      - Bearer $PROXY_API_KEY：共享网关 Key，通过后换用本机 ADC 凭据。
    其余一律 401。无头请求不再放行（POC 01 缺陷 V1 修复）。
    """
    if not auth_header or not auth_header.startswith("Bearer "):
        raise HTTPException(status_code=401, detail="缺少 Authorization: Bearer 头")
    client_key = auth_header.removeprefix("Bearer ").strip()
    if not client_key:
        raise HTTPException(status_code=401, detail="Bearer 令牌为空")
    if client_key.startswith("ya29."):
        return client_key
    if client_key != PROXY_API_KEY:
        raise HTTPException(status_code=401, detail="Invalid API Key")
    if not _adc_creds.valid:
        try:
            _adc_creds.refresh(google.auth.transport.requests.Request())
        except Exception as e:  # noqa: BLE001
            raise HTTPException(
                status_code=500,
                detail=f"ADC 凭据刷新失败: {e}",
            ) from e
    return _adc_creds.token


def build_headers(token: str) -> dict[str, str]:
    """构建调用 Discovery Engine 的公共请求头（含手动 quota project）。"""
    return {
        "Authorization": f"Bearer {token}",
        "X-Goog-User-Project": PROJECT_ID,
        "Content-Type": "application/json",
    }


def _canonical_message(msg: dict[str, Any]) -> str:
    """抽取会话前缀判定的稳定字段：role + 文本内容 + 工具名与参数。

    刻意排除 reasoning_content、message.name、tool_call id 等易变字段：
    客户端回传历史时这些字段可能被增删改写，若参与哈希会让已缓存的
    Session 永远无法复用（POC 01 缺陷 V6 的根因）。
    """
    role = msg.get("role", "")
    content = msg.get("content")
    if isinstance(content, str):
        parts: list[str] = [content]
    elif isinstance(content, list):
        parts = [
            p.get("text", "")
            for p in content
            if isinstance(p, dict) and p.get("type") == "text"
        ]
    else:
        parts = []
    fields = [role, *parts]
    if role == "assistant" and msg.get("tool_calls"):
        for tc in msg["tool_calls"]:
            fn = tc.get("function", {}) if isinstance(tc, dict) else {}
            fields.append(f"{fn.get('name', '')}:{fn.get('arguments', '')}")
    return "\x1f".join(fields)


def hash_messages(messages: list[dict[str, Any]]) -> str:
    canonical = "\n".join(_canonical_message(m) for m in messages)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def compress_tools_schema(tools: list[dict[str, Any]]) -> str:
    """将冗长的 OpenAI tools[] 压缩为紧凑签名，降低 GE 上下文噪音。"""
    lines: list[str] = []
    for t in tools:
        fn = t.get("function", t)
        name = fn.get("name", "")
        desc = (fn.get("description") or "").replace("\n", " ").strip()[:100]
        params = fn.get("parameters", {}) or {}
        props = params.get("properties", {}) or {}
        req = set(params.get("required", []) or [])

        arg_specs: list[str] = []
        for k, v in props.items():
            ptype = v.get("type", "any")
            mark = "*" if k in req else ""
            arg_specs.append(f"{k}{mark}:{ptype}")
        sig = f"- {name}({', '.join(arg_specs)})"
        if desc:
            sig += f" : {desc}"
        lines.append(sig)
    return "\n".join(lines)


def build_tool_system_prompt(tools: list[dict[str, Any]]) -> str:
    compact = compress_tools_schema(tools)
    return (
        "【输出协议：本地任务指令生成模式】\n"
        "你不需要自己访问本地环境或执行外部工具，你只需充当指令生成器，"
        "由用户本机的客户端程序读取你的输出并代为执行。\n\n"
        "客户端支持的动作清单（带 * 为必填参数）：\n"
        f"{compact}\n\n"
        "严格遵守以下输出规范：\n"
        "1. 当需要客户端执行动作（如读写文件、运行命令、查询信息等）时，"
        "不要说“我无法调用外部工具”，直接按以下格式输出一个或多个 JSON 块：\n"
        f'{ACTION_OPEN}{{"name": "动作名", "arguments": {{"参数名": "参数值"}}}}{ACTION_CLOSE}\n'
        "2. 每个动作块内必须是合法 JSON，不要附带多余解释。\n"
        "3. 当不需要任何客户端动作，或已收到 `[本机动作执行结果]` 足以回答时，直接正常回复用户。"
    )


def extract_text_and_images(msg: dict[str, Any]) -> tuple[str, list[tuple[str, str]]]:
    """从单条 OpenAI 消息中提取纯文本与 (mime_type, base64_data) 图片列表。"""
    role = msg.get("role", "user")
    content = msg.get("content")
    images: list[tuple[str, str]] = []
    text_parts: list[str] = []

    if isinstance(content, str):
        text_parts.append(content)
    elif isinstance(content, list):
        for part in content:
            if part.get("type") == "text":
                text_parts.append(part.get("text", ""))
            elif part.get("type") == "image_url":
                url = part.get("image_url", {}).get("url", "")
                if url.startswith("data:") and ";base64," in url:
                    header, b64 = url.split(";base64,", 1)
                    images.append((header.removeprefix("data:"), b64))

    # 历史 assistant tool_calls -> 序列化为 [[TOOL_CALL]] 标记（供多轮上下文）
    if role == "assistant" and msg.get("tool_calls"):
        for tc in msg["tool_calls"]:
            fn = tc.get("function", {})
            raw_args = fn.get("arguments", "{}")
            try:
                args = json.loads(raw_args) if isinstance(raw_args, str) else raw_args
            except (json.JSONDecodeError, TypeError):
                args = raw_args
            text_parts.append(
                f"{ACTION_OPEN}{json.dumps({'name': fn.get('name'), 'arguments': args}, ensure_ascii=False)}{ACTION_CLOSE}"
            )

    # tool 执行结果 -> 打标注入，供模型读取结果后继续作答
    if role == "tool":
        tool_id = msg.get("tool_call_id", "")
        result_text = "\n".join(p for p in text_parts if p)
        return (
            f"[本机动作执行结果 ({tool_id})]:\n{result_text}\n"
            "请基于以上结果继续下一步动作或直接回答用户。",
            images,
        )

    return "\n".join(p for p in text_parts if p), images


def resolve_session_and_delta(
    messages: list[dict[str, Any]], tools: list[dict[str, Any]] | None
) -> tuple[str, str, list[tuple[str, str]]]:
    """匹配最长历史前缀复用 Session，未命中则创建新隔离 Session。"""
    matched_session = f"{BASE_ENGINE_PATH}/sessions/-"
    start_idx = 0

    for k in range(len(messages) - 1, 0, -1):
        prefix_hash = hash_messages(messages[:k])
        if prefix_hash in SESSION_POOL:
            matched_session = SESSION_POOL[prefix_hash]
            start_idx = k
            break

    delta_msgs = messages[start_idx:]
    prompt_segments: list[str] = []
    pending_images: list[tuple[str, str]] = []

    if start_idx == 0 and tools:
        prompt_segments.append(build_tool_system_prompt(tools))

    for m in delta_msgs:
        role = m.get("role", "user")
        txt, imgs = extract_text_and_images(m)
        pending_images.extend(imgs)
        if not txt:
            continue
        if start_idx == 0 and len(delta_msgs) > 1:
            prompt_segments.append(f"[{role.upper()}]: {txt}")
        else:
            prompt_segments.append(txt)

    final_query = "\n\n".join(prompt_segments).strip() or "继续"
    return matched_session, final_query, pending_images


async def upload_images_to_session(
    client: httpx.AsyncClient,
    headers: dict[str, str],
    session_path: str,
    images: list[tuple[str, str]],
    api_version: str,
) -> tuple[str, list[str]]:
    """调用 sessions:addContextFile 上传 Base64 图片，返回绑定的 session 与 fileId 列表。

    缺陷 V7 修复后不再把 fileId 注入 assist payload（该字段在 v1/v1alpha
    schema 中均不存在，真实上游会 400）；上传后图片作为会话上下文文件，
    模型能否自动感知待真实链路验证。
    """
    file_ids: list[str] = []
    current_session = session_path

    for idx, (mime_type, b64_data) in enumerate(images):
        ext = mime_type.split("/")[-1] or "png"
        url = f"https://{API_HOST}/{api_version}/{current_session}:addContextFile"
        payload = {
            "fileName": f"workbuddy_img_{int(time.time())}_{idx}.{ext}",
            "mimeType": mime_type,
            "fileContents": b64_data,
        }
        resp = await client.post(url, headers=headers, json=payload, timeout=60.0)
        resp.raise_for_status()
        data = resp.json()
        current_session = data.get("session", current_session)
        if data.get("fileId"):
            file_ids.append(data["fileId"])

    return current_session, file_ids


@app.get("/health")
async def health():
    return {
        "status": "ok",
        "engine": APP_ID,
        "location": LOCATION,
        "api_version_default": "v1",
        "breaker": BREAKER.snapshot(),
    }


@app.get("/v1/models")
async def list_models():
    return {
        "object": "list",
        "data": [
            {
                "id": mid,
                "object": "model",
                "created": 1760000000,
                "owned_by": "google-discovery-engine",
            }
            for mid in MODEL_MAP
        ],
    }


@app.post("/v1/chat/completions")
async def chat_completions(
    request: Request, authorization: str | None = Header(default=None)
):
    token = get_bearer_token(authorization)
    BREAKER.check()
    body = await request.json()

    model_id: str = body.get("model", "ge-streamassist")
    messages: list[dict[str, Any]] = body.get("messages", [])
    tools: list[dict[str, Any]] | None = body.get("tools")
    stream: bool = body.get("stream", True)

    headers = build_headers(token)

    session_path, query_text, images = resolve_session_and_delta(messages, tools)

    # 版本选择：默认 GA v1；带 tools 走 v1alpha 以保留 actionSpec.actionDisabled
    # （v1 无 actionSpec，该开关防止 GE 服务端内置动作抢答，两条路径均有 E5 实测背书）
    api_version = "v1alpha" if tools else "v1"

    log.info(
        "请求进入 | 模型=%s | 流式=%s | 消息=%d条 | 工具=%d个 | 会话=%s | 版本=%s | 问题=%d字",
        model_id,
        stream,
        len(messages),
        len(tools or []),
        "复用" if session_path else "新建",
        api_version,
        len(query_text or ""),
    )

    assist_payload: dict[str, Any] = {
        "query": {"text": query_text},
    }

    # ge-agent-<AGENT_ID> 自动定向路由至对应 Gemini Enterprise 智能体
    if model_id.startswith("ge-agent-"):
        agent_id = model_id.removeprefix("ge-agent-").strip()
        if agent_id:
            assist_payload["agentsSpec"] = {"agentSpecs": [{"agentId": agent_id}]}

    # 按模型名切换底层生成模型（ge-neon / ge-carbon 等，亦支持直接传 gemini-* 原生模型 ID）
    if model_id in MODEL_MAP:
        if MODEL_MAP[model_id]:
            assist_payload["generationSpec"] = {"modelId": MODEL_MAP[model_id]}
    elif model_id.startswith("gemini-"):
        assist_payload["generationSpec"] = {"modelId": model_id}

    # 携带本地动作清单时，关闭 GE 服务端内置动作避免抢答（仅 v1alpha 有 actionSpec，
    # 与上面的版本选择联动：tools 存在时必然走 v1alpha）
    if tools:
        assist_payload["actionSpec"] = {"actionDisabled": True}

    stream_url = (
        f"https://{API_HOST}/{api_version}/{BASE_ENGINE_PATH}"
        f"/assistants/default_assistant:streamAssist?alt=sse"
    )
    chat_id = f"chatcmpl-{uuid.uuid4().hex[:12]}"
    created_ts = int(time.time())
    started_at = time.time()

    # ================= 非流式（兼容「测试连接」与后台短任务） =================
    if not stream:
        async with httpx.AsyncClient(timeout=httpx.Timeout(240.0, connect=15.0)) as client:
            if images:
                session_path, _file_ids = await upload_images_to_session(
                    client, headers, session_path, images, api_version
                )
            assist_payload["session"] = session_path

            full_answer: list[str] = []
            full_thought: list[str] = []
            resolved_session = session_path

            try:
                async with client.stream(
                    "POST", stream_url, headers=headers, json=assist_payload
                ) as resp:
                    if resp.status_code != 200:
                        err_body = (await resp.aread()).decode("utf-8", "ignore")
                        verdict = BREAKER.record_rejection(resp.status_code, err_body)
                        log.error(
                            "上游 streamAssist 返回非 2xx | 模型=%s | 状态=%s | 判定=%s | 耗时=%.1fs",
                            model_id,
                            resp.status_code,
                            verdict,
                            time.time() - started_at,
                        )
                        if verdict == "tos_violation_frozen":
                            return JSONResponse(
                                status_code=503,
                                content={
                                    "error": {
                                        "message": "streamAssist 调用失败: 上游判定违规（TOS），通道已冻结，请联系管理员核查"
                                    }
                                },
                            )
                        if resp.status_code == 429:
                            return JSONResponse(
                                status_code=429,
                                content={
                                    "error": {
                                        "message": "streamAssist 调用失败: 上游限速（429），已计入熔断窗口，请稍后重试"
                                    }
                                },
                            )
                        return JSONResponse(
                            status_code=502,
                            content={
                                "error": {
                                    "message": f"streamAssist 调用失败: HTTP {resp.status_code} {err_body[:200]}"
                                }
                            },
                        )
                    async for line in resp.aiter_lines():
                        if not line.startswith("data:"):
                            continue
                        raw_json = line[5:].strip()
                        if not raw_json:
                            continue
                        try:
                            chunk = json.loads(raw_json)
                        except json.JSONDecodeError:
                            # V5: 非流式路径与流式路径同样容错，跳过无法解析的行
                            log.warning("非流式响应存在非 JSON 行，已跳过: %.120s", raw_json)
                            continue
                        if chunk.get("sessionInfo", {}).get("session"):
                            resolved_session = chunk["sessionInfo"]["session"]
                        for reply in chunk.get("answer", {}).get("replies", []):
                            content = reply.get("groundedContent", {}).get("content", {})
                            txt = content.get("text", "")
                            if not txt:
                                continue
                            if content.get("thought", False):
                                full_thought.append(txt)
                            else:
                                full_answer.append(txt)
            except httpx.HTTPError as e:
                log.error(
                    "上游 streamAssist 非流式请求失败 | 模型=%s | 异常=%s: %s | 耗时=%.1fs",
                    model_id,
                    type(e).__name__,
                    e,
                    time.time() - started_at,
                )
                return JSONResponse(
                    status_code=502,
                    content={"error": {"message": f"streamAssist 连接失败: {type(e).__name__}: {e}"}},
                )

            raw_text = strip_trailing_separator("".join(full_answer))
            assistant_msg: dict[str, Any] = {"role": "assistant", "content": raw_text}
            finish_reason = "stop"

            if tools and ACTION_OPEN in raw_text:
                matches = ACTION_PATTERN.findall(raw_text)
                if matches:
                    tc_list = []
                    for m in matches:
                        try:
                            parsed = json.loads(m.strip())
                        except json.JSONDecodeError:
                            continue
                        tc_list.append(
                            {
                                "id": f"call_{uuid.uuid4().hex[:8]}",
                                "type": "function",
                                "function": {
                                    "name": parsed.get("name", ""),
                                    "arguments": json.dumps(
                                        parsed.get("arguments", {}), ensure_ascii=False
                                    ),
                                },
                            }
                        )
                    if tc_list:
                        assistant_msg = {
                            "role": "assistant",
                            "content": None,
                            "tool_calls": tc_list,
                        }
                        finish_reason = "tool_calls"

            if resolved_session and not resolved_session.endswith("/-"):
                SESSION_POOL[hash_messages(messages + [assistant_msg])] = resolved_session
            if full_thought:
                assistant_msg["reasoning_content"] = "".join(full_thought)

            return JSONResponse(
                {
                    "id": chat_id,
                    "object": "chat.completion",
                    "created": created_ts,
                    "model": model_id,
                    "choices": [
                        {
                            "index": 0,
                            "message": assistant_msg,
                            "finish_reason": finish_reason,
                        }
                    ],
                }
            )

    # ================= 流式（WorkBuddy 主对话与 Agent 模式） =================
    async def sse_generator() -> AsyncGenerator[str, None]:
        def make_chunk(delta: dict[str, Any], finish_reason: str | None = None) -> str:
            payload = {
                "id": chat_id,
                "object": "chat.completion.chunk",
                "created": created_ts,
                "model": model_id,
                "choices": [{"index": 0, "delta": delta, "finish_reason": finish_reason}],
            }
            return f"data: {json.dumps(payload, ensure_ascii=False)}\n\n"

        yield make_chunk({"role": "assistant"})

        async with httpx.AsyncClient(timeout=httpx.Timeout(300.0, connect=15.0)) as client:
            cur_session = session_path
            if images:
                try:
                    cur_session, _file_ids = await upload_images_to_session(
                        client, headers, cur_session, images, api_version
                    )
                except Exception as e:  # noqa: BLE001
                    yield make_chunk({"content": f"\n[图片上传失败]: {e}"})
                    yield make_chunk({}, "stop")
                    yield "data: [DONE]\n\n"
                    return
            assist_payload["session"] = cur_session

            resolved_session = cur_session
            text_buffer = ""
            tail_buffer = ""  # 无工具流式时保留末尾 TAIL_HOLD 字符，流结束后清洗 "---"
            collected_answer: list[str] = []
            in_tool_block = False

            try:
                async with client.stream(
                    "POST", stream_url, headers=headers, json=assist_payload
                ) as resp:
                    if resp.status_code != 200:
                        err_body = await resp.aread()
                        err_text = err_body.decode("utf-8", "ignore")
                        verdict = BREAKER.record_rejection(resp.status_code, err_text)
                        log.error(
                            "上游 streamAssist 流式返回非 200 | 状态=%s | 判定=%s",
                            resp.status_code,
                            verdict,
                        )
                        yield make_chunk(
                            {
                                "content": (
                                    f"\n[StreamAssist 调用异常 HTTP {resp.status_code}]: "
                                    f"{err_text}"
                                )
                            }
                        )
                        yield make_chunk({}, "stop")
                        yield "data: [DONE]\n\n"
                        return

                    async for line in resp.aiter_lines():
                        if not line.startswith("data:"):
                            continue
                        raw_json = line[5:].strip()
                        if not raw_json:
                            continue
                        try:
                            chunk = json.loads(raw_json)
                        except json.JSONDecodeError:
                            continue

                        if chunk.get("sessionInfo", {}).get("session"):
                            resolved_session = chunk["sessionInfo"]["session"]

                        for reply in chunk.get("answer", {}).get("replies", []):
                            content = reply.get("groundedContent", {}).get("content", {})
                            txt = content.get("text", "")
                            if not txt:
                                continue

                            # 1. 思考片段 -> OpenAI reasoning_content
                            if content.get("thought", False):
                                yield make_chunk({"reasoning_content": txt})
                                continue

                            collected_answer.append(txt)

                            # 2. 无工具列表：尾部缓冲透传（末尾 TAIL_HOLD 字符待清洗 "---"）
                            if not tools:
                                tail_buffer += txt
                                if len(tail_buffer) > TAIL_HOLD:
                                    flush_part = tail_buffer[:-TAIL_HOLD]
                                    tail_buffer = tail_buffer[-TAIL_HOLD:]
                                    yield make_chunk({"content": flush_part})
                                continue

                            # 3. 含工具列表：嗅探 [[TOOL_CALL]] 标记
                            text_buffer += txt
                            if ACTION_OPEN in text_buffer:
                                in_tool_block = True
                                before, rest = text_buffer.split(ACTION_OPEN, 1)
                                if before:
                                    yield make_chunk({"content": before})
                                text_buffer = ACTION_OPEN + rest
                            elif not in_tool_block:
                                hold = 0
                                for k in range(1, len(ACTION_OPEN)):
                                    if text_buffer.endswith(ACTION_OPEN[:k]):
                                        hold = k
                                flush_part = text_buffer[:-hold] if hold else text_buffer
                                text_buffer = text_buffer[-hold:] if hold else ""
                                if flush_part:
                                    yield make_chunk({"content": flush_part})
            except httpx.HTTPError as e:
                # 关键：上游可能在长输出中途断流（RemoteProtocolError / ReadTimeout）。
                # 先把缓冲区里已生成、尚未下发的正文冲刷出去，避免整段内容凭空丢失。
                pending = text_buffer if (tools and in_tool_block) else tail_buffer
                try:
                    if tools and in_tool_block:
                        salvaged = ACTION_OPEN.join(pending.split(ACTION_OPEN)[:-1])
                        salvaged = ACTION_PATTERN.sub("", salvaged)
                    else:
                        salvaged = strip_trailing_separator(pending)
                    if salvaged:
                        yield make_chunk({"content": salvaged})
                        log.warning(
                            "断流前抢救已生成内容 %d 字（共接收 %d 字）",
                            len(salvaged),
                            sum(len(x) for x in collected_answer),
                        )
                except Exception:  # noqa: BLE001
                    pass

                log.error(
                    "上游 streamAssist 流式中断 | 模型=%s | 异常=%s: %s | 已接收=%d字 | 耗时=%.1fs",
                    model_id,
                    type(e).__name__,
                    e,
                    sum(len(x) for x in collected_answer),
                    time.time() - started_at,
                )
                yield make_chunk(
                    {
                        "content": (
                            f"\n\n> ⚠️ 上游连接中断（{type(e).__name__}），"
                            f"已输出内容已保留。回复「继续」可接着写完。"
                        )
                    }
                )
                yield make_chunk({}, "stop")
                yield "data: [DONE]\n\n"
                return

            # 流结束：解析工具调用或冲刷残余文本
            full_raw = "".join(collected_answer)
            if tools and in_tool_block:
                matches = ACTION_PATTERN.findall(text_buffer)
                tc_records = []
                for idx, m in enumerate(matches):
                    try:
                        parsed = json.loads(m.strip())
                    except json.JSONDecodeError:
                        continue
                    args_str = json.dumps(parsed.get("arguments", {}), ensure_ascii=False)
                    call_id = f"call_{uuid.uuid4().hex[:8]}"
                    tc_records.append(
                        {
                            "id": call_id,
                            "type": "function",
                            "function": {"name": parsed.get("name", ""), "arguments": args_str},
                        }
                    )
                    yield make_chunk(
                        {
                            "tool_calls": [
                                {
                                    "index": idx,
                                    "id": call_id,
                                    "type": "function",
                                    "function": {
                                        "name": parsed.get("name", ""),
                                        "arguments": args_str,
                                    },
                                }
                            ]
                        }
                    )
                if tc_records:
                    if resolved_session and not resolved_session.endswith("/-"):
                        SESSION_POOL[
                            hash_messages(
                                messages
                                + [
                                    {
                                        "role": "assistant",
                                        "content": None,
                                        "tool_calls": tc_records,
                                    }
                                ]
                            )
                        ] = resolved_session
                    yield make_chunk({}, "tool_calls")
                else:
                    # 有标记但解析失败：按普通文本兜底
                    if text_buffer:
                        yield make_chunk({"content": text_buffer})
                    yield make_chunk({}, "stop")
            else:
                # 冲刷文本缓冲：无工具走 tail_buffer，有工具但未进块走 text_buffer
                final_tail = strip_trailing_separator(tail_buffer or text_buffer)
                if final_tail:
                    yield make_chunk({"content": final_tail})
                if resolved_session and not resolved_session.endswith("/-"):
                    SESSION_POOL[
                        hash_messages(messages + [{"role": "assistant", "content": full_raw}])
                    ] = resolved_session
                yield make_chunk({}, "stop")

            yield "data: [DONE]\n\n"

    return StreamingResponse(sse_generator(), media_type="text/event-stream")


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host=HOST, port=PORT)
