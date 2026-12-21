# WorkBuddy Gemini Enterprise Skill (`gemini-enterprise-connect`)

一键将 Google Cloud **Gemini Enterprise**（Discovery Engine `streamAssist`）接入 **WorkBuddy** 的标准技能包。

通过本地 OpenAI 协议适配网关（FastAPI + Uvicorn），让 WorkBuddy 以「自定义模型」无缝调用 Gemini Enterprise，并完整支持：

- **Agent 工具调用双向桥接**：WorkBuddy 本地读写文件、执行终端命令等工具调用全链路打通
- **思考过程折叠**：将 `streamAssist` 的 `thought: true` 分片映射为 `delta.reasoning_content`
- **多轮会话池**：基于消息前缀 Hash 复用 Discovery Engine Session
- **通道限速熔断**：429 窗口计数自动冷却；TOS 违规措辞的 403 冻结通道（`/health` 暴露状态）
- **图片上下文上传**：Base64 图片自动走 `addContextFile` 挂到会话上下文（已知限制：模型对上传图片的可见性尚未经真实链路验证，历史上 `fileIds` 引用字段在 v1/v1alpha schema 中均不存在，已移除）
- **开机自启常驻**：macOS `LaunchAgent` / Linux `systemd --user` 自动保活

版本口径（2026-12-21 迁移）：默认走 GA 版 `v1`；仅带 tools 的请求走 `v1alpha`（保留 `actionSpec.actionDisabled`，防止 GE 服务端内置动作抢答）。两条路径均经真实上游验证（E5 对照实验）。

---

## 给其他人的最快用法（直接让 WorkBuddy 执行）

### 方式 1：安装为 WorkBuddy 用户级技能（推荐）

在终端执行：

```bash
git clone https://github.com/zhengmike/workbuddy-gemini-enterprise-skill.git \
  ~/.workbuddy/skills/gemini-enterprise-connect
```

然后直接在 WorkBuddy 对话框说：
> **「用 gemini-enterprise-connect 技能帮我接入我的 Gemini Enterprise」**

WorkBuddy 会自动读取 `SKILL.md`，检测你的 `gcloud` 凭据、探测 GCP 项目与 Engine ID、部署本地网关并更新 `~/.workbuddy/models.json`。

### 方式 2：不装技能，直接发链接给 WorkBuddy

直接在 WorkBuddy 对话框发送：
> **「克隆 https://github.com/zhengmike/workbuddy-gemini-enterprise-skill 并按里面的 SKILL.md 帮我把 Gemini Enterprise 接入 WorkBuddy」**

### 方式 3：纯手工一行安装

```bash
# 1. 确保已登录 GCP ADC
gcloud auth application-default login
gcloud auth application-default set-quota-project <你的GCP_PROJECT_ID>

# 2. 克隆并一键部署
git clone https://github.com/zhengmike/workbuddy-gemini-enterprise-skill.git
cd workbuddy-gemini-enterprise-skill
bash scripts/install.sh \
  --project <你的GCP_PROJECT_ID> \
  --location global \
  --app-id <你的GE_APP_ID>
```

安装完成后**重启 WorkBuddy**，在模型列表中选择 `Gemini Enterprise` 相关模型即可。

---

## 目录结构

```text
workbuddy-gemini-enterprise-skill/
├── SKILL.md                        # WorkBuddy 技能定义与自动化执行 SOP
├── README.md                       # 使用说明
├── requirements.txt                # Python 依赖
└── scripts/
    ├── streamassist_proxy.py       # OpenAI <-> Discovery Engine streamAssist 适配网关
    ├── configure_models.py         # 安全合并 ~/.workbuddy/models.json（含自动备份）
    └── install.sh                  # 一键部署、注册常驻服务与健康检查脚本
```

## 前置要求

1. 已安装 Python 3.10+ 与 `gcloud` CLI
2. Google 账号在目标 GCP 项目中拥有 Discovery Engine 调用权限（如 `roles/discoveryengine.user`）及 Gemini Enterprise 许可
3. 本机可访问 `discoveryengine.googleapis.com`（如需代理，可在 `~/.local/share/ge-streamassist/.env` 中配置 `HTTPS_PROXY`）

## 许可证

MIT
