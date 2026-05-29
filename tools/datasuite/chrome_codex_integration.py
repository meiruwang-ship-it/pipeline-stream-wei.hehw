"""
Chrome Codex 扩展集成模块

通过 Codex Node REPL 加载 Chrome Codex 扩展的 browser-client.mjs，
控制用户已登录的 Chrome 会话，操作 Data Hub / Data Studio / Scheduler。

Bootstrap 流程:
  1. 在 Codex Node REPL 中 import browser-client.mjs
  2. setupAtlasRuntime 初始化运行时
  3. agent.browsers.get('extension') 获取浏览器控制权
  4. browser.user.openTabs() / claimTab() 操作标签页

安全约束:
  - 只执行只读 SQL（Data Suite 场景）
  - 不处理密码/MFA/CAPTCHA
  - freeze/unfreeze/trigger 是线上操作，必须有明确授权
"""

import json
import time
import re
from typing import Optional, Dict, Any, List, Tuple
from dataclasses import dataclass, field
from enum import Enum


class TabType(Enum):
    DATAHUB = "datahub"
    STUDIO = "studio"
    SCHEDULER = "scheduler"
    UNKNOWN = "unknown"


@dataclass
class BrowserTab:
    """浏览器标签页信息"""
    tab_id: str
    url: str
    title: str
    tab_type: TabType = TabType.UNKNOWN


@dataclass
class DOMElement:
    """DOM 元素快照"""
    ref: str
    tag: str
    text: str
    attrs: Dict[str, str] = field(default_factory=dict)


class ChromeCodexSession:
    """
    Chrome Codex 扩展会话管理器。

    在 Codex desktop/app session 中使用，通过 Node REPL 控制 Chrome。
    不要在 Hermes CLI 中直接调用——Hermes 应通过 handoff 或用户直接操作。
    """

    # Chrome Codex 扩展的 bootstrap 脚本路径
    # 版本号可能变化，优先尝试 latest，回退到已知版本
    BOOTSTRAP_SCRIPTS = [
        "${HOME}/.codex/plugins/cache/openai-bundled/chrome/latest/extension-host/../scripts/browser-client.mjs",
        "${HOME}/.codex/plugins/cache/openai-bundled/chrome/0.1.7/scripts/browser-client.mjs",
    ]

    def __init__(self, node_repl_tool=None):
        """
        Args:
            node_repl_tool: Codex 的 mcp__node_repl__js 工具引用。
                           如果为 None，以 dry-run 模式运行（只打印操作，不执行）。
        """
        self.node_repl = node_repl_tool
        self.browser = None
        self.connected = False
        self._tabs_cache: List[BrowserTab] = []

    def bootstrap(self) -> bool:
        """
        初始化 Chrome Codex 扩展连接。

        Returns:
            True if connected successfully.
        """
        if self.node_repl is None:
            print("[ChromeCodex] Dry-run mode: no Node REPL tool available")
            return False

        for script_path in self.BOOTSTRAP_SCRIPTS:
            try:
                js = f"""
const {{ setupAtlasRuntime }} = await import('{script_path}');
await setupAtlasRuntime({{ globals: globalThis }});
globalThis.browser = await agent.browsers.get('extension');
'OK';
"""
                result = self.node_repl(js)
                if result and "OK" in str(result):
                    self.connected = True
                    print(f"[ChromeCodex] Connected via {script_path}")
                    return True
            except Exception as e:
                print(f"[ChromeCodex] Bootstrap failed with {script_path}: {e}")
                continue

        print("[ChromeCodex] All bootstrap attempts failed")
        return False

    def list_tabs(self) -> List[BrowserTab]:
        """获取当前 Chrome 打开的所有标签页"""
        if not self.connected:
            return self._tabs_cache

        try:
            js = """
const tabs = await browser.user.openTabs();
JSON.stringify(tabs.map(t => ({
    tabId: t.id || t.tabId || '',
    url: t.url || '',
    title: t.title || ''
})));
"""
            result = self.node_repl(js)
            raw_tabs = json.loads(result) if result else []
            self._tabs_cache = []
            for t in raw_tabs:
                tab = BrowserTab(
                    tab_id=t.get("tabId", ""),
                    url=t.get("url", ""),
                    title=t.get("title", ""),
                    tab_type=self._classify_url(t.get("url", ""))
                )
                self._tabs_cache.append(tab)
            return self._tabs_cache
        except Exception as e:
            print(f"[ChromeCodex] list_tabs failed: {e}")
            return []

    def claim_tab(self, tab: BrowserTab) -> bool:
        """声明对某个标签页的控制权"""
        if not self.connected:
            print(f"[ChromeCodex] Would claim tab: {tab.title} ({tab.url})")
            return True

        try:
            js = f"""
const tab = await browser.user.claimTab('{tab.tab_id}');
globalThis._activeTab = tab;
'CLAIMED';
"""
            result = self.node_repl(js)
            return result and "CLAIMED" in str(result)
        except Exception as e:
            print(f"[ChromeCodex] claim_tab failed: {e}")
            return False

    def navigate(self, url: str) -> bool:
        """在当前标签页中导航到指定 URL"""
        if not self.connected:
            print(f"[ChromeCodex] Would navigate to: {url}")
            return True

        try:
            js = f"""
if (globalThis._activeTab) {{
    await globalThis._activeTab.navigate('{url}');
    'NAVIGATED';
}} else {{
    'NO_TAB';
}}
"""
            result = self.node_repl(js)
            return result and "NAVIGATED" in str(result)
        except Exception as e:
            print(f"[ChromeCodex] navigate failed: {e}")
            return False

    def snapshot(self) -> str:
        """获取当前页面的 accessibility tree 快照"""
        if not self.connected:
            return "[ChromeCodex] Dry-run: no snapshot available"

        try:
            js = """
if (globalThis._activeTab) {
    const snap = await globalThis._activeTab.snapshot();
    JSON.stringify(snap);
} else {
    'NO_TAB';
}
"""
            result = self.node_repl(js)
            return str(result) if result else ""
        except Exception as e:
            print(f"[ChromeCodex] snapshot failed: {e}")
            return ""

    def click(self, ref: str) -> bool:
        """点击页面元素（通过 accessibility tree ref ID）"""
        if not self.connected:
            print(f"[ChromeCodex] Would click: {ref}")
            return True

        try:
            js = f"""
if (globalThis._activeTab) {{
    await globalThis._activeTab.click('{ref}');
    'CLICKED';
}} else {{
    'NO_TAB';
}}
"""
            result = self.node_repl(js)
            return result and "CLICKED" in str(result)
        except Exception as e:
            print(f"[ChromeCodex] click failed: {e}")
            return False

    def type_text(self, ref: str, text: str) -> bool:
        """在输入框中输入文本"""
        if not self.connected:
            print(f"[ChromeCodex] Would type '{text}' into {ref}")
            return True

        try:
            # 转义 JS 字符串中的特殊字符
            escaped_text = text.replace("\\", "\\\\").replace("'", "\\'").replace("\n", "\\n")
            js = f"""
if (globalThis._activeTab) {{
    await globalThis._activeTab.type('{ref}', '{escaped_text}');
    'TYPED';
}} else {{
    'NO_TAB';
}}
"""
            result = self.node_repl(js)
            return result and "TYPED" in str(result)
        except Exception as e:
            print(f"[ChromeCodex] type failed: {e}")
            return False

    def press_key(self, key: str) -> bool:
        """按键盘按键"""
        if not self.connected:
            print(f"[ChromeCodex] Would press key: {key}")
            return True

        try:
            js = f"""
if (globalThis._activeTab) {{
    await globalThis._activeTab.press('{key}');
    'PRESSED';
}} else {{
    'NO_TAB';
}}
"""
            result = self.node_repl(js)
            return result and "PRESSED" in str(result)
        except Exception as e:
            print(f"[ChromeCodex] press_key failed: {e}")
            return False

    def evaluate_js(self, expression: str) -> Optional[str]:
        """在页面上下文中执行 JavaScript 并返回结果"""
        if not self.connected:
            print(f"[ChromeCodex] Would evaluate JS: {expression[:100]}...")
            return None

        try:
            # 转义 JS 中的反引号和 ${}
            safe_expr = expression.replace("\\", "\\\\").replace("`", "\\`")
            js = f"""
if (globalThis._activeTab) {{
    const result = await globalThis._activeTab.evaluate(`{safe_expr}`);
    JSON.stringify(result);
}} else {{
    'NO_TAB';
}}
"""
            result = self.node_repl(js)
            return str(result) if result else None
        except Exception as e:
            print(f"[ChromeCodex] evaluate_js failed: {e}")
            return None

    def wait(self, seconds: float = 1.0):
        """等待指定秒数"""
        time.sleep(seconds)

    def find_tab_by_url(self, url_pattern: str) -> Optional[BrowserTab]:
        """按 URL 模式查找标签页"""
        tabs = self.list_tabs()
        for tab in tabs:
            if url_pattern in tab.url:
                return tab
        return None

    def find_tab_by_type(self, tab_type: TabType) -> Optional[BrowserTab]:
        """按类型查找标签页"""
        tabs = self.list_tabs()
        for tab in tabs:
            if tab.tab_type == tab_type:
                return tab
        return None

    @staticmethod
    def _classify_url(url: str) -> TabType:
        """根据 URL 分类标签页类型"""
        if "datahub" in url:
            return TabType.DATAHUB
        elif "scheduler" in url:
            return TabType.SCHEDULER
        elif "studio" in url:
            return TabType.STUDIO
        return TabType.UNKNOWN


def parse_snapshot_for_elements(snapshot_text: str, keywords: List[str]) -> List[Dict[str, str]]:
    """
    从 accessibility tree 快照文本中解析匹配关键词的元素。

    返回格式: [{"ref": "@e5", "text": "Freeze", "full_line": "..."}]
    """
    results = []
    if not snapshot_text:
        return results

    lines = snapshot_text.split("\n")
    for line in lines:
        line_lower = line.lower()
        for kw in keywords:
            if kw.lower() in line_lower:
                # 尝试提取 ref ID（格式如 [@e5]）
                ref_match = re.search(r'\[@e(\d+)\]', line)
                ref = f"@e{ref_match.group(1)}" if ref_match else ""
                results.append({
                    "ref": ref,
                    "keyword": kw,
                    "full_line": line.strip()
                })
                break
    return results
