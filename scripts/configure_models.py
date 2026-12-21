#!/usr/bin/env python3
"""安全合并 Gemini Enterprise 自定义模型到 ~/.workbuddy/models.json。"""

import argparse
import json
import os
import shutil
import time
from pathlib import Path

MODEL_DISPLAY_NAMES = {
    "ge-streamassist": "Gemini Enterprise (Default)",
    "ge-neon": "Gemini Neon",
    "ge-carbon": "Gemini Carbon",
    "ge-argon": "Gemini Argon",
    "ge-hydrogen": "Gemini Hydrogen",
    "ge-2.5-pro": "Gemini 2.5 Pro (GE)",
    "ge-3.8-flash": "Gemini 3.8 Flash (GE)",
}


def main() -> None:
    parser = argparse.ArgumentParser(description="Configure WorkBuddy models.json for Gemini Enterprise")
    parser.add_argument("--models-file", default=os.path.expanduser("~/.workbuddy/models.json"))
    parser.add_argument("--url", default="http://127.0.0.1:8000/v1")
    parser.add_argument(
        "--api-key",
        default=os.getenv("PROXY_API_KEY", ""),
        help="本地网关鉴权 Key（必填，可用环境变量 PROXY_API_KEY）",
    )
    parser.add_argument(
        "--models",
        default="ge-streamassist,ge-neon,ge-carbon,ge-hydrogen",
        help="逗号分隔的模型 ID 列表",
    )
    args = parser.parse_args()

    if not args.api_key:
        parser.error("--api-key 或环境变量 PROXY_API_KEY 必填（生成：openssl rand -hex 24）")

    models_path = Path(args.models_file)
    models_path.parent.mkdir(parents=True, exist_ok=True)

    existing: list[dict] = []
    if models_path.exists():
        backup_path = models_path.with_name(f"models.json.bak.{int(time.time())}")
        shutil.copy2(models_path, backup_path)
        print(f"[INFO] 已备份原配置至: {backup_path}")
        raw = models_path.read_text(encoding="utf-8").strip()
        if raw:
            data = json.loads(raw)
            if isinstance(data, list):
                existing = data

    target_ids = [m.strip() for m in args.models.split(",") if m.strip()]
    index_by_id = {item.get("id"): idx for idx, item in enumerate(existing) if isinstance(item, dict)}

    for mid in target_ids:
        entry = {
            "id": mid,
            "name": MODEL_DISPLAY_NAMES.get(mid, f"Gemini Enterprise ({mid})"),
            "vendor": "Custom",
            "url": args.url,
            "apiKey": args.api_key,
            "supportsToolCall": True,
            "supportsImages": False,
            "supportsReasoning": True,
            "useCustomProtocol": False,
        }
        if mid in index_by_id:
            existing[index_by_id[mid]] = entry
        else:
            existing.append(entry)

    models_path.write_text(json.dumps(existing, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    os.chmod(models_path, 0o600)
    print(f"[OK] 已写入 {len(target_ids)} 个 Gemini Enterprise 模型至 {models_path}: {', '.join(target_ids)}")


if __name__ == "__main__":
    main()
