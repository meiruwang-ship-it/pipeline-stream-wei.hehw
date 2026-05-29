# Chrome Codex 插件离线安装与兼容修复

## 目标

在 Codex 中安装 Chrome Codex 插件时，正常流程会跳转到 Chrome Web Store 安装浏览器扩展。中国地区可能无法在线安装，因此需要离线下载 CRX、解压成 Chrome 可加载的目录，并修复 native messaging host 的扩展 ID 白名单。

这份文档面向团队复用。除非特别说明，命令里的 `$HOME`、`$CODEX_HOME` 和临时目录都应使用当前用户自己的机器环境，不要复制其他人的绝对用户名路径。

最终成功状态：

- Chrome 扩展页已安装 Codex 插件
- Codex 插件弹窗显示 `Connect`
- Codex 可以通过 Chrome Codex 插件控制当前已登录 Chrome 会话

## 已知扩展 ID

在线安装扩展 ID：

```text
hehggadaopoacecdllhhajmbjkdcmajg
```

离线安装扩展 ID：

```text
omfbpcjoigaplncpdkiffjajpoaffmol
```

本机 native host 必须同时允许这两个 origin：

```json
[
  "chrome-extension://hehggadaopoacecdllhhajmbjkdcmajg/",
  "chrome-extension://omfbpcjoigaplncpdkiffjajpoaffmol/"
]
```

## 1. 在 Codex 中安装 Chrome 插件能力

先在 Codex 内安装或启用 Chrome Codex 插件能力。安装完成后，Codex 会提示去 Chrome 安装配套扩展。

如果在线安装失败，不要继续走 Chrome Web Store，改走下面的离线 CRX 安装流程。

给 Codex 的团队通用请求可以直接这样写：

```text
请按 docs/runbooks/chrome-codex-extension-offline-install.md 安装 Chrome Codex 插件。
要求：
- 下载 CRX 并解压成 Chrome 可加载的 unpacked 目录
- 修复本机 Chrome native host 的 allowed_origins，同时允许在线扩展 ID 和离线扩展 ID
- 修改 $HOME/Library/Application Support/Google/Chrome/NativeMessagingHosts/com.openai.codexextension.json 前先说明要改什么
- Chrome UI 中需要人工点击的步骤请明确告诉我
```

## 2. 下载 CRX

离线 CRX 下载地址：

```text
https://clients2.googleusercontent.com/crx/blobs/AXJDbcAdhfhOgO4sb7S9awOITTKDBuusmr877m15mNbJLWJzpgskeZchXY-c8t8dTs_aTUt7f7GU-pghQhYGt1a168qwKgZ2Mrkab0TkV0Y9lD0xBPmka2blRuK2oSS36TkAxlKa5RGNWfs3TUBo9IdbZq0yPAYjKDE2/HEHGGADAOPOACECDLLHHAJMBJKDCMAJG_1_1_4_0.crx
```

建议保存到当前用户的临时目录，例如：

```bash
WORKDIR="${TMPDIR:-/tmp}/codex-chrome-extension"
mkdir -p "$WORKDIR"
cd "$WORKDIR"
curl -L -o codex.crx 'https://clients2.googleusercontent.com/crx/blobs/AXJDbcAdhfhOgO4sb7S9awOITTKDBuusmr877m15mNbJLWJzpgskeZchXY-c8t8dTs_aTUt7f7GU-pghQhYGt1a168qwKgZ2Mrkab0TkV0Y9lD0xBPmka2blRuK2oSS36TkAxlKa5RGNWfs3TUBo9IdbZq0yPAYjKDE2/HEHGGADAOPOACECDLLHHAJMBJKDCMAJG_1_1_4_0.crx'
```

## 3. 解压 CRX

Chrome 不能直接通过「加载已解压的扩展程序」安装 `.crx` 文件，需要先解压成目录。

优先使用 `unzip`：

```bash
WORKDIR="${TMPDIR:-/tmp}/codex-chrome-extension"
mkdir -p "$WORKDIR/unpacked"
unzip -q "$WORKDIR/codex.crx" -d "$WORKDIR/unpacked"
```

如果 `unzip` 报错，说明 CRX 头部不是标准 zip 起点，可以先去掉 CRX3 头部。用下面脚本自动定位 zip magic number `PK` 并解包：

```bash
python3 - <<'PY'
import os
from pathlib import Path

workdir = Path(os.environ.get("TMPDIR", "/tmp")) / "codex-chrome-extension"
crx = workdir / "codex.crx"
out = workdir / "codex.zip"
data = crx.read_bytes()
idx = data.find(b"PK\x03\x04")
if idx < 0:
    raise SystemExit("cannot find zip payload in crx")
out.write_bytes(data[idx:])
print(out)
PY

WORKDIR="${TMPDIR:-/tmp}/codex-chrome-extension"
rm -rf "$WORKDIR/unpacked"
mkdir -p "$WORKDIR/unpacked"
unzip -q "$WORKDIR/codex.zip" -d "$WORKDIR/unpacked"
```

解压完成后确认目录里存在 `manifest.json`：

```bash
WORKDIR="${TMPDIR:-/tmp}/codex-chrome-extension"
ls "$WORKDIR/unpacked/manifest.json"
```

## 4. 在 Chrome 开发者模式加载

打开 Chrome 扩展页面：

```text
chrome://extensions/
```

操作步骤：

1. 打开右上角 `Developer mode`
2. 点击 `Load unpacked`
3. 选择上一步输出的 `unpacked` 目录，例如 `/tmp/codex-chrome-extension/unpacked`
4. 安装完成后记录扩展 ID，离线安装场景通常是 `omfbpcjoigaplncpdkiffjajpoaffmol`

这一步通常需要用户本人在 Chrome UI 中点击。Codex 可以准备好目录和配置，也可以打开或提示打开 `chrome://extensions/`，但不要假设能完全替用户完成 Chrome 的扩展加载确认。

## 5. 修复 native host allowed_origins

离线安装的扩展 ID 和在线安装 ID 不一致。如果 native host 只允许在线 ID，Chrome 扩展会找不到本机 host，Codex 也无法识别连接。

macOS Chrome native host 文件路径：

```text
$HOME/Library/Application Support/Google/Chrome/NativeMessagingHosts/com.openai.codexextension.json
```

当前本机已观察到的 native host 格式类似：

```json
{
  "name": "com.openai.codexextension",
  "description": "Codex chrome native messaging host",
  "type": "stdio",
  "path": "<HOME>/.codex/plugins/cache/openai-bundled/chrome/latest/extension-host/macos/arm64/extension-host",
  "allowed_origins": [
    "chrome-extension://hehggadaopoacecdllhhajmbjkdcmajg/"
  ]
}
```

注意：JSON 里的 `path` 必须是当前用户机器上的真实绝对路径，不能写字面量 `$HOME`。这里的 `<HOME>` 只是占位符。

需要改成同时包含两个 ID：

```json
{
  "name": "com.openai.codexextension",
  "description": "Codex chrome native messaging host",
  "type": "stdio",
  "path": "<HOME>/.codex/plugins/cache/openai-bundled/chrome/latest/extension-host/macos/arm64/extension-host",
  "allowed_origins": [
    "chrome-extension://hehggadaopoacecdllhhajmbjkdcmajg/",
    "chrome-extension://omfbpcjoigaplncpdkiffjajpoaffmol/"
  ]
}
```

可用下面命令检查：

```bash
cat "$HOME/Library/Application Support/Google/Chrome/NativeMessagingHosts/com.openai.codexextension.json"
```

也可以让 Codex 用下面的脚本做安全合并。脚本会保留原有字段，只补齐缺失的 origin：

```bash
python3 - <<'PY'
import json
from pathlib import Path

path = Path.home() / "Library/Application Support/Google/Chrome/NativeMessagingHosts/com.openai.codexextension.json"
required = [
    "chrome-extension://hehggadaopoacecdllhhajmbjkdcmajg/",
    "chrome-extension://omfbpcjoigaplncpdkiffjajpoaffmol/",
]

data = json.loads(path.read_text())
origins = data.setdefault("allowed_origins", [])
for origin in required:
    if origin not in origins:
        origins.append(origin)
path.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n")
print(path)
PY
```

修改后重启 Chrome，或至少关闭并重新打开 Codex 扩展弹窗。

## 6. 验收

打开 Chrome 右上角 Codex 扩展，确认状态显示：

```text
Connect
```

在 Codex 中可用 Chrome 插件能力测试：

```js
const home = nodeRepl.homeDir;
const { setupAtlasRuntime } = await import(`${home}/.codex/plugins/cache/openai-bundled/chrome/0.1.7/scripts/browser-client.mjs`);
await setupAtlasRuntime({ globals: globalThis });
globalThis.browser = await agent.browsers.get('extension');
const tabs = await browser.user.openTabs();
```

如果能正常返回当前 Chrome 标签页列表，说明离线扩展、native host 和 Codex 侧连接都已打通。

## 常见问题

如果 Chrome 扩展显示未连接，优先检查 `allowed_origins` 是否包含离线扩展 ID。

如果 Codex 仍找不到 Chrome extension browser，确认 Chrome 扩展页中 Codex 插件已启用，并重启 Chrome。

如果 `Load unpacked` 报 manifest 错误，重新检查 CRX 是否完整下载，并确认解压目录的第一层直接包含 `manifest.json`。

如果更新 Codex 后连接失效，再检查 native host 文件是否被覆盖；更新后可能需要重新补充离线扩展 ID。

如果团队成员的 Codex Chrome 插件版本不是 `0.1.7`，验收脚本中的版本目录需要替换成当前机器存在的版本目录，或改用 `latest` 对应的实际脚本路径。
