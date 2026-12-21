---
name: gemini-enterprise-connect
description: Connect Google Cloud Gemini Enterprise (Discovery Engine streamAssist) models to WorkBuddy via a local OpenAI-compatible proxy gateway with tool-calling, reasoning folding, session pooling, and autostart.
---

# gemini-enterprise-connect

将 Google Cloud **Gemini Enterprise**（Discovery Engine `streamAssist`）接入本机 **WorkBuddy**，自动完成本地 OpenAI 协议适配网关部署、常驻守护进程注册与 `~/.workbuddy/models.json` 配置合并。

## 适用触发场景

- 用户想把 Gemini Enterprise / Discovery Engine `streamAssist` 接入 WorkBuddy
- 用户需要配置 `ge-streamassist`、`ge-neon`、`ge-carbon`、`ge-hydrogen` 等自定义模型
- 用户需要排查或重建本地 Gemini Enterprise 代理网关

## 工作流（按顺序执行）

### Step 1：检查前置环境与 GCP 凭据

运行以下命令确认 `python3`、`gcloud` 及 ADC 凭据是否就绪：

```bash
python3 --version
command -v gcloud || echo "MISSING_GCLOUD"
ls -la "${GOOGLE_APPLICATION_CREDENTIALS:-$HOME/.config/gcloud/application_default_credentials.json}" 2>/dev/null || echo "MISSING_ADC"
```

- 若缺少 `gcloud`：提示用户先安装 Google Cloud CLI（macOS 可执行 `brew install --cask google-cloud-sdk`）。
- 若输出 `MISSING_ADC`：请用户在本机终端完成交互式登录（不要尝试自动绕过浏览器登录）：
  ```bash
  gcloud auth application-default login
  ```

### Step 2：获取（或自动探测）GCP 项目与 Engine App ID

需要 3 个参数：`GCP_PROJECT_ID`、`GE_LOCATION`（`global` / `us` / `eu`，默认 `global`）、`GE_APP_ID`。

如果用户没有直接提供，先执行自动探测：

```bash
PROJECT_ID=$(gcloud config get-value project 2>/dev/null)
echo "PROJECT_ID=$PROJECT_ID"

TOKEN=$(gcloud auth application-default print-access-token 2>/dev/null)
export TOKEN PROJECT_ID
# 注意：对 Google API 一律用 python 栈（urllib/httpx），不要用 curl——
# 2026-12-21 实测部分网络出口对 curl 的 TLS/HTTP 栈指纹会返回边缘 HTML 404。
python3 - <<'PY'
import json, os, urllib.request
token, project = os.environ["TOKEN"], os.environ["PROJECT_ID"]
for loc in ("global", "us", "eu"):
    host = "discoveryengine.googleapis.com" if loc == "global" else f"{loc}-discoveryengine.googleapis.com"
    url = (f"https://{host}/v1/projects/{project}/locations/{loc}"
           f"/collections/default_collection/engines")
    req = urllib.request.Request(url, headers={
        "Authorization": f"Bearer {token}", "X-Goog-User-Project": project,
    })
    print(f"=== Location: {loc} ===")
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            d = json.load(r)
        print("\n".join(e.get("name", "") for e in d.get("engines", [])) or "(none)")
    except urllib.error.HTTPError as e:
        print(json.loads(e.read()).get("error", {}).get("message", f"HTTP {e.code}"))
PY
```

从返回的 `.../engines/<APP_ID>` 中提取 `<APP_ID>` 与对应的 `<LOC>`。若探测到多个引擎，向用户确认使用哪一个；若探测失败，请用户提供 GCP Project ID、Location 与 Engine App ID。

### Step 3：执行一键安装脚本

定位本技能目录（通常为 `~/.workbuddy/skills/gemini-enterprise-connect` 或当前克隆目录），执行：

```bash
bash scripts/install.sh \
  --project "<GCP_PROJECT_ID>" \
  --location "<GE_LOCATION>" \
  --app-id "<GE_APP_ID>" \
  --api-key "<生成的密钥>"
```

可选参数：
- `--port <端口>`（默认 `8000`，端口冲突时更换）
- `--api-key <密钥>`（**必填**，或导出环境变量 `PROXY_API_KEY`；生成：`openssl rand -hex 24`）
- `--models "ge-streamassist,ge-neon,ge-carbon,ge-hydrogen"`（按引擎实际开放的模型调整）

脚本会自动完成：
1. 在 `~/.local/share/ge-streamassist/` 创建独立 Python `venv` 并安装依赖。
2. 写入 `.env`（权限 `600`）与 `run.sh`。
3. macOS 注册 `~/Library/LaunchAgents/cn.workbuddy.ge-streamassist.plist` 并拉起；Linux 注册 `systemd --user` 服务。
4. 备份原 `~/.workbuddy/models.json` 后安全合并新模型（不覆盖已有模型）。
5. 验证 `/health` 探针。

### Step 4：端到端真实对话验证

用引擎默认模型 `ge-streamassist` 发一条非流式探针请求，确认鉴权、配额头与上游 `streamAssist` 全链路打通：

```bash
curl -s http://127.0.0.1:8000/v1/chat/completions \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer <你的 PROXY_API_KEY>" \
  -d '{"model":"ge-streamassist","stream":false,"messages":[{"role":"user","content":"Reply OK only."}]}'
```

确认返回包含正常 `choices[0].message.content` 后，告知用户**重启 WorkBuddy**，在模型下拉列表选择对应 Gemini Enterprise 模型即可。

## 常见排障

| 现象 | 原因 | 处理方式 |
|---|---|---|
| `403 PERMISSION_DENIED` | 账号缺少 Discovery Engine 权限或未设置配额项目 | 在 GCP IAM 授予 `roles/discoveryengine.user`，并执行 `gcloud auth application-default set-quota-project <PROJECT_ID>` |
| `404 NOT_FOUND` | `GE_LOCATION` 或 `GE_APP_ID` 填错 | 用 Step 2 探测脚本核对真实区域和 Engine ID，修改 `~/.local/share/ge-streamassist/.env` 后重启服务 |
| 指定 `ge-neon` 报错但 `ge-streamassist` 正常 | 该引擎未开启对应 `MODEL_ENABLED` 模型 | 优先使用 `ge-streamassist`（引擎默认模型），或在 Gemini Enterprise 控制台开启目标模型 |
| 连接超时 / `ConnectError` | 本机无法直连 `discoveryengine.googleapis.com` | 在 `~/.local/share/ge-streamassist/.env` 中补充 `HTTPS_PROXY=http://127.0.0.1:<代理端口>` 后重启服务 |

## 安全红线

- 严禁把用户的 `~/.config/gcloud/` 凭据或 `.env` 提交到任何仓库。
- 网关默认仅监听 `127.0.0.1`；若用户需要部署给团队共享，必须将 `GE_HOST=0.0.0.0`、更换强随机 `PROXY_API_KEY` 并在前置反向代理启用 HTTPS。
