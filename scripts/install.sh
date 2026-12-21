#!/usr/bin/env bash
set -euo pipefail

# WorkBuddy <-> Gemini Enterprise (Discovery Engine streamAssist) 一键安装脚本

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
INSTALL_DIR="${GE_INSTALL_DIR:-$HOME/.local/share/ge-streamassist}"

GCP_PROJECT_ID="${GCP_PROJECT_ID:-}"
GE_LOCATION="${GE_LOCATION:-global}"
GE_APP_ID="${GE_APP_ID:-}"
PROXY_API_KEY="${PROXY_API_KEY:-}"
GE_HOST="${GE_HOST:-127.0.0.1}"
GE_PORT="${GE_PORT:-8000}"
GE_MODELS="${GE_MODELS:-ge-streamassist,ge-neon,ge-carbon,ge-hydrogen}"
AUTOSTART=1

usage() {
  cat <<EOF
用法:
  bash scripts/install.sh --project <GCP_PROJECT_ID> --app-id <GE_APP_ID> [选项]

必填参数:
  --project <id>     GCP 项目 ID
  --app-id <id>      Gemini Enterprise Engine / App ID

可选参数:
  --location <loc>   引擎区域: global | us | eu（默认: global）
  --port <port>      本地监听端口（默认: 8000）
  --api-key <key>    本地网关鉴权 Key（必填，或导出环境变量 PROXY_API_KEY；生成：openssl rand -hex 24）
  --models <list>    写入 WorkBuddy 的模型 ID，逗号分隔（默认: ge-streamassist,ge-neon,ge-carbon,ge-hydrogen）
  --no-autostart     不注册开机自启，仅前台/手动启动
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --project) GCP_PROJECT_ID="$2"; shift 2 ;;
    --location) GE_LOCATION="$2"; shift 2 ;;
    --app-id) GE_APP_ID="$2"; shift 2 ;;
    --port) GE_PORT="$2"; shift 2 ;;
    --api-key) PROXY_API_KEY="$2"; shift 2 ;;
    --models) GE_MODELS="$2"; shift 2 ;;
    --no-autostart) AUTOSTART=0; shift ;;
    -h|--help) usage; exit 0 ;;
    *) echo "[ERROR] 未知参数: $1" >&2; usage; exit 1 ;;
  esac
done

if [[ -z "$GCP_PROJECT_ID" || -z "$GE_APP_ID" ]]; then
  echo "[ERROR] 必须提供 --project 和 --app-id" >&2
  usage
  exit 1
fi

if [[ -z "$PROXY_API_KEY" ]]; then
  echo "[ERROR] 必须提供 --api-key 或环境变量 PROXY_API_KEY（生成：openssl rand -hex 24）" >&2
  usage
  exit 1
fi

# 1. 检查 Python3
PYTHON_BIN="$(command -v python3 || true)"
if [[ -z "$PYTHON_BIN" ]]; then
  echo "[ERROR] 未找到 python3，请先安装 Python 3.10+" >&2
  exit 1
fi

# 2. 检查 GCP ADC 凭据
ADC_FILE="${GOOGLE_APPLICATION_CREDENTIALS:-$HOME/.config/gcloud/application_default_credentials.json}"
if [[ ! -f "$ADC_FILE" ]]; then
  echo "[ERROR] 未找到 GCP ADC 凭据文件: $ADC_FILE" >&2
  echo "请先执行以下两条命令完成登录:" >&2
  echo "  gcloud auth application-default login" >&2
  echo "  gcloud auth application-default set-quota-project $GCP_PROJECT_ID" >&2
  exit 2
fi

# 3. 安装网关与虚拟环境
echo "[1/5] 部署网关到 $INSTALL_DIR ..."
mkdir -p "$INSTALL_DIR"
cp "$SCRIPT_DIR/streamassist_proxy.py" "$INSTALL_DIR/streamassist_proxy.py"

if [[ ! -d "$INSTALL_DIR/venv" ]]; then
  "$PYTHON_BIN" -m venv "$INSTALL_DIR/venv"
fi
"$INSTALL_DIR/venv/bin/pip" install --quiet --upgrade pip
"$INSTALL_DIR/venv/bin/pip" install --quiet -r "$REPO_DIR/requirements.txt"

# 4. 写入 .env 和 run.sh
echo "[2/5] 写入环境配置 .env 与启动脚本 run.sh ..."
cat > "$INSTALL_DIR/.env" <<EOF
GCP_PROJECT_ID=$GCP_PROJECT_ID
GE_LOCATION=$GE_LOCATION
GE_APP_ID=$GE_APP_ID
PROXY_API_KEY=$PROXY_API_KEY
GE_HOST=$GE_HOST
GE_PORT=$GE_PORT
GE_429_THRESHOLD=2
GE_WINDOW_SECONDS=600
GE_COOLDOWN_SECONDS=600
EOF
chmod 600 "$INSTALL_DIR/.env"

cat > "$INSTALL_DIR/run.sh" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
exec "$DIR/venv/bin/python" "$DIR/streamassist_proxy.py" "$@"
EOF
chmod +x "$INSTALL_DIR/run.sh"

# 5. 注册常驻服务并启动
echo "[3/5] 启动本地网关服务 ..."
OS_NAME="$(uname -s)"
if [[ "$AUTOSTART" -eq 1 && "$OS_NAME" == "Darwin" ]]; then
  PLIST_PATH="$HOME/Library/LaunchAgents/cn.workbuddy.ge-streamassist.plist"
  mkdir -p "$HOME/Library/LaunchAgents"
  cat > "$PLIST_PATH" <<EOF
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
    <key>Label</key>
    <string>cn.workbuddy.ge-streamassist</string>
    <key>ProgramArguments</key>
    <array>
        <string>$INSTALL_DIR/venv/bin/python</string>
        <string>$INSTALL_DIR/streamassist_proxy.py</string>
    </array>
    <key>WorkingDirectory</key>
    <string>$INSTALL_DIR</string>
    <key>RunAtLoad</key>
    <true/>
    <key>KeepAlive</key>
    <true/>
    <key>StandardOutPath</key>
    <string>$INSTALL_DIR/stdout.log</string>
    <key>StandardErrorPath</key>
    <string>$INSTALL_DIR/stderr.log</string>
</dict>
</plist>
EOF
  launchctl unload "$PLIST_PATH" 2>/dev/null || true
  launchctl load "$PLIST_PATH"
  echo "[OK] 已通过 macOS LaunchAgent 注册并启动: $PLIST_PATH"
elif [[ "$AUTOSTART" -eq 1 && "$OS_NAME" == "Linux" ]] && command -v systemctl >/dev/null 2>&1; then
  UNIT_DIR="$HOME/.config/systemd/user"
  UNIT_PATH="$UNIT_DIR/ge-streamassist.service"
  mkdir -p "$UNIT_DIR"
  cat > "$UNIT_PATH" <<EOF
[Unit]
Description=WorkBuddy Gemini Enterprise StreamAssist Proxy
After=network-online.target

[Service]
WorkingDirectory=$INSTALL_DIR
ExecStart=$INSTALL_DIR/venv/bin/python $INSTALL_DIR/streamassist_proxy.py
Restart=always
RestartSec=3

[Install]
WantedBy=default.target
EOF
  systemctl --user daemon-reload
  systemctl --user enable --now ge-streamassist.service
  echo "[OK] 已通过 systemd --user 注册并启动: $UNIT_PATH"
else
  nohup "$INSTALL_DIR/run.sh" >"$INSTALL_DIR/stdout.log" 2>"$INSTALL_DIR/stderr.log" &
  echo "[OK] 已在后台启动网关（PID: $!）"
fi

# 6. 合并配置到 WorkBuddy models.json
echo "[4/5] 更新 ~/.workbuddy/models.json ..."
"$INSTALL_DIR/venv/bin/python" "$SCRIPT_DIR/configure_models.py" \
  --url "http://${GE_HOST}:${GE_PORT}/v1" \
  --api-key "$PROXY_API_KEY" \
  --models "$GE_MODELS"

# 7. 健康检查
echo "[5/5] 健康检查 http://${GE_HOST}:${GE_PORT}/health ..."
READY=0
for _ in $(seq 1 15); do
  if curl -sf "http://${GE_HOST}:${GE_PORT}/health" >/dev/null 2>&1; then
    READY=1
    break
  fi
  sleep 1
done

if [[ "$READY" -eq 1 ]]; then
  echo "[OK] 网关运行正常: $(curl -s "http://${GE_HOST}:${GE_PORT}/health")"
  echo "[NEXT] 请重启 WorkBuddy，然后在模型切换列表中选择 Gemini Enterprise 模型即可使用。"
else
  echo "[WARN] 网关暂未就绪，请检查日志: $INSTALL_DIR/stderr.log" >&2
  exit 1
fi
