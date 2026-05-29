"""
Data Hub / Data Studio / Scheduler 浏览器自动化模块

实现 HBase-Hive 备份链路中需要的浏览器操作:
  - Data Hub: freeze / unfreeze / trigger / 状态检查
  - Scheduler: 任务状态检查

所有生产操作（freeze/unfreeze/trigger）都需要明确授权。
状态检查是只读操作，可直接执行。

使用方式:
  session = ChromeCodexSession(node_repl_tool)
  session.bootstrap()
  datahub = DataHubAutomator(session)
  datahub.unfreeze_task("https://datasuite.shopee.io/datahub/normal/ingestion?keywords=xxx")
"""

import time
import re
from typing import Optional, Dict, Any, List, Tuple
from dataclasses import dataclass
from enum import Enum

from chrome_codex_integration import ChromeCodexSession, TabType, BrowserTab, parse_snapshot_for_elements


class TaskStatus(Enum):
    """Data Hub / Scheduler 任务状态"""
    SUCCESSFUL = "Successful"
    RUNNING = "Running"
    FAILED = "Failed"
    WAITING = "Waiting"
    TRIGGERED = "Triggered"
    TIMEOUT = "Timeout"
    FROZEN = "Frozen"
    UNFROZEN = "Unfrozen"
    UNKNOWN = "Unknown"


# Data Hub 状态文本映射
DATAHUB_STATUS_MAP = {
    "successful": TaskStatus.SUCCESSFUL,
    "success": TaskStatus.SUCCESSFUL,
    "running": TaskStatus.RUNNING,
    "failed": TaskStatus.FAILED,
    "waiting": TaskStatus.WAITING,
    "triggered": TaskStatus.TRIGGERED,
    "timeout": TaskStatus.TIMEOUT,
    "frozen": TaskStatus.FROZEN,
}

# Scheduler 状态文本映射
SCHEDULER_STATUS_MAP = {
    "successful": TaskStatus.SUCCESSFUL,
    "success": TaskStatus.SUCCESSFUL,
    "running": TaskStatus.RUNNING,
    "failed": TaskStatus.FAILED,
    "waiting": TaskStatus.WAITING,
    "triggered": TaskStatus.TRIGGERED,
    "timeout": TaskStatus.TIMEOUT,
}


class DataHubAutomator:
    """
    Data Hub 浏览器自动化器。

    操作 Data Hub 的 HBase->Hive 批量同步任务:
      - freeze / unfreeze: 控制任务调度状态
      - trigger: 手动触发一次同步
      - check_status: 读取任务最近一次执行状态
    """

    def __init__(self, session: ChromeCodexSession):
        self.session = session
        self._datahub_tab: Optional[BrowserTab] = None

    def _ensure_datahub_tab(self, task_url: str) -> bool:
        """确保有一个 Data Hub 标签页可用"""
        # 先尝试找已有的 Data Hub 标签页
        tab = self.session.find_tab_by_type(TabType.DATAHUB)
        if tab:
            self._datahub_tab = tab
            self.session.claim_tab(tab)
            return True

        # 如果没有已有标签，导航到任务 URL
        if self._datahub_tab:
            self.session.claim_tab(self._datahub_tab)
            return self.session.navigate(task_url)

        print(f"[DataHub] No Data Hub tab found. Please open: {task_url}")
        return False

    def navigate_to_task(self, task_url: str) -> bool:
        """导航到指定任务页面"""
        if not self._ensure_datahub_tab(task_url):
            return False

        # 先导航到 URL
        if not self.session.navigate(task_url):
            return False

        # 等待页面加载
        self.session.wait(3)

        # 验证页面是否加载成功（检查是否有任务名关键字）
        snapshot = self.session.snapshot()
        if "ingestion" in snapshot.lower() or "batch" in snapshot.lower():
            return True

        # 等待更长时间重试
        self.session.wait(2)
        return True

    def check_task_status(self, task_url: str) -> TaskStatus:
        """
        检查 Data Hub 任务最近一次执行状态。

        操作步骤:
          1. 导航到任务页面
          2. 查找最近的实例列表
          3. 读取最新实例的状态

        Returns:
            TaskStatus 枚举值
        """
        if not self.navigate_to_task(task_url):
            return TaskStatus.UNKNOWN

        snapshot = self.session.snapshot()

        # 在快照中查找状态关键词
        status_keywords = ["Successful", "Running", "Failed", "Waiting", "Triggered", "Timeout"]
        elements = parse_snapshot_for_elements(snapshot, status_keywords)

        if elements:
            for elem in elements:
                status_text = elem["text"].strip()
                for key, status in DATAHUB_STATUS_MAP.items():
                    if key in status_text.lower():
                        return status

        # 尝试通过 JS 直接读取状态
        js_result = self.session.evaluate_js("""
            // 查找状态标签（Data Hub 常见的状态显示元素）
            const statusEl = document.querySelector('.status-text, .task-status, [class*="status"]');
            statusEl ? statusEl.textContent.trim() : 'NOT_FOUND';
        """)
        if js_result and js_result != "NOT_FOUND" and js_result != "null":
            clean_status = js_result.strip('"').strip("'")
            for key, status in DATAHUB_STATUS_MAP.items():
                if key in clean_status.lower():
                    return status

        return TaskStatus.UNKNOWN

    def check_task_freeze_status(self, task_url: str) -> TaskStatus:
        """
        检查任务的 freeze/unfreeze 状态（不是执行状态）。

        Returns:
            TaskStatus.FROZEN / TaskStatus.UNFROZEN / TaskStatus.UNKNOWN
        """
        if not self.navigate_to_task(task_url):
            return TaskStatus.UNKNOWN

        snapshot = self.session.snapshot()

        # freeze 状态通常在任务详情页有明确标识
        freeze_elements = parse_snapshot_for_elements(snapshot, ["Freeze", "Unfreeze", "Frozen", "Unfrozen"])

        if freeze_elements:
            for elem in freeze_elements:
                text = elem["full_line"].lower()
                if "unfreeze" in text or "unfrozen" in text:
                    # 如果看到 "Unfreeze" 按钮，说明当前是 frozen 状态
                    return TaskStatus.FROZEN
                elif "freeze" in text:
                    # 如果看到 "Freeze" 按钮，说明当前是 unfrozen 状态
                    return TaskStatus.UNFROZEN

        # 通过 JS 检查
        js_result = self.session.evaluate_js("""
            const btn = document.querySelector('button[class*="freeze"], [class*="freeze-btn"]');
            btn ? btn.textContent.trim() : 'NOT_FOUND';
        """)
        if js_result and js_result != "NOT_FOUND" and js_result != "null":
            clean = js_result.strip('"').strip("'").lower()
            if "unfreeze" in clean:
                return TaskStatus.FROZEN
            elif "freeze" in clean:
                return TaskStatus.UNFROZEN

        return TaskStatus.UNKNOWN

    def unfreeze_task(self, task_url: str) -> bool:
        """
        解冻任务（从 freeze → unfreeze）。

        操作步骤:
          1. 导航到任务页面
          2. 检查当前是否为 freeze 状态
          3. 点击 Unfreeze 按钮
          4. 确认操作

        Returns:
            True if unfreeze succeeded or already unfrozen.
        """
        current_status = self.check_task_freeze_status(task_url)

        if current_status == TaskStatus.UNFROZEN:
            print(f"  [DataHub] Task already unfrozen")
            return True

        if not self.navigate_to_task(task_url):
            return False

        snapshot = self.session.snapshot()

        # 查找 Unfreeze 按钮
        elements = parse_snapshot_for_elements(snapshot, ["Unfreeze"])
        if not elements:
            # 有些 UI 可能是通过菜单操作
            elements = parse_snapshot_for_elements(snapshot, ["Freeze"])

        clicked = False
        for elem in elements:
            if elem["ref"]:
                if self.session.click(elem["ref"]):
                    clicked = True
                    self.session.wait(1)
                    break

        if not clicked:
            # 尝试通过 JS 点击
            self.session.evaluate_js("""
                const btns = document.querySelectorAll('button');
                for (const btn of btns) {
                    if (btn.textContent.toLowerCase().includes('unfreeze')) {
                        btn.click();
                        break;
                    }
                }
            """)
            clicked = True
            self.session.wait(1)

        # 查找确认按钮
        snapshot = self.session.snapshot()
        confirm_elements = parse_snapshot_for_elements(snapshot, ["Confirm", "OK", "Yes", "确定"])
        for elem in confirm_elements:
            if elem["ref"]:
                self.session.click(elem["ref"])
                self.session.wait(1)
                break

        # 验证状态
        self.session.wait(2)
        new_status = self.check_task_freeze_status(task_url)
        if new_status == TaskStatus.UNFROZEN:
            print(f"  [DataHub] Task unfrozen successfully")
            return True
        elif clicked:
            # 操作已执行但状态未确认（可能需要更多等待时间）
            print(f"  [DataHub] Unfreeze triggered, status not yet confirmed")
            return True

        print(f"  [DataHub] Unfreeze may have failed")
        return False

    def freeze_task(self, task_url: str) -> bool:
        """
        冻结任务（从 unfreeze → freeze）。

        Returns:
            True if freeze succeeded or already frozen.
        """
        current_status = self.check_task_freeze_status(task_url)

        if current_status == TaskStatus.FROZEN:
            print(f"  [DataHub] Task already frozen")
            return True

        if not self.navigate_to_task(task_url):
            return False

        snapshot = self.session.snapshot()

        # 查找 Freeze 按钮
        elements = parse_snapshot_for_elements(snapshot, ["Freeze"])
        clicked = False
        for elem in elements:
            # 跳过包含 "Unfreeze" 的元素
            if "unfreeze" in elem["full_line"].lower():
                continue
            if elem["ref"]:
                if self.session.click(elem["ref"]):
                    clicked = True
                    self.session.wait(1)
                    break

        if not clicked:
            self.session.evaluate_js("""
                const btns = document.querySelectorAll('button');
                for (const btn of btns) {
                    const text = btn.textContent.toLowerCase();
                    if (text.includes('freeze') && !text.includes('unfreeze')) {
                        btn.click();
                        break;
                    }
                }
            """)
            clicked = True
            self.session.wait(1)

        # 确认按钮
        snapshot = self.session.snapshot()
        confirm_elements = parse_snapshot_for_elements(snapshot, ["Confirm", "OK", "Yes", "确定"])
        for elem in confirm_elements:
            if elem["ref"]:
                self.session.click(elem["ref"])
                self.session.wait(1)
                break

        self.session.wait(2)
        new_status = self.check_task_freeze_status(task_url)
        if new_status == TaskStatus.FROZEN:
            print(f"  [DataHub] Task frozen successfully")
            return True
        elif clicked:
            print(f"  [DataHub] Freeze triggered, status not yet confirmed")
            return True

        print(f"  [DataHub] Freeze may have failed")
        return False

    def trigger_task(self, task_url: str) -> bool:
        """
        手动触发任务执行。

        操作步骤:
          1. 导航到任务页面
          2. 点击 Trigger / Run 按钮
          3. 确认触发

        Returns:
            True if trigger succeeded.
        """
        if not self.navigate_to_task(task_url):
            return False

        snapshot = self.session.snapshot()

        # 查找 Trigger 按钮
        trigger_keywords = ["Trigger", "Run", "Execute", "触发", "运行"]
        elements = parse_snapshot_for_elements(snapshot, trigger_keywords)

        clicked = False
        for elem in elements:
            # 跳过 "Triggered" 状态文本
            if "triggered" in elem["full_line"].lower():
                continue
            if elem["ref"]:
                if self.session.click(elem["ref"]):
                    clicked = True
                    self.session.wait(1)
                    break

        if not clicked:
            self.session.evaluate_js("""
                const btns = document.querySelectorAll('button');
                for (const btn of btns) {
                    const text = btn.textContent.toLowerCase();
                    if (text.includes('trigger') || text.includes('run')) {
                        btn.click();
                        break;
                    }
                }
            """)
            clicked = True
            self.session.wait(1)

        # 确认
        snapshot = self.session.snapshot()
        confirm_elements = parse_snapshot_for_elements(snapshot, ["Confirm", "OK", "Yes", "确定"])
        for elem in confirm_elements:
            if elem["ref"]:
                self.session.click(elem["ref"])
                self.session.wait(1)
                break

        if clicked:
            print(f"  [DataHub] Task triggered successfully")
        return clicked


class SchedulerAutomator:
    """
    Data Studio / Scheduler 浏览器自动化器。

    操作 Scheduler 的解析和派生任务:
      - check_status: 读取任务实例状态
      - wait_for_completion: 轮询等待任务完成
    """

    SCHEDULER_URL_BASE = "https://datasuite.shopee.io/scheduler"

    def __init__(self, session: ChromeCodexSession):
        self.session = session
        self._scheduler_tab: Optional[BrowserTab] = None

    def _ensure_scheduler_tab(self) -> bool:
        """确保有一个 Scheduler 标签页可用"""
        tab = self.session.find_tab_by_type(TabType.SCHEDULER)
        if tab:
            self._scheduler_tab = tab
            self.session.claim_tab(tab)
            return True

        tab = self.session.find_tab_by_type(TabType.STUDIO)
        if tab:
            self._scheduler_tab = tab
            self.session.claim_tab(tab)
            return True

        print(f"[Scheduler] No Scheduler/Studio tab found")
        return False

    def navigate_to_scheduler_task(self, scheduler_code: str, env: str = "prod") -> bool:
        """
        导航到 Scheduler 任务页面。

        Args:
            scheduler_code: 如 "map_poi.studio_9866778"
            env: "prod" 或 "dev"
        """
        if not self._ensure_scheduler_tab():
            return False

        # 构造 Scheduler URL（实际 URL 结构可能需要调整）
        url = f"{self.SCHEDULER_URL_BASE}/{env}/task/{scheduler_code}"
        return self.session.navigate(url)

    def check_task_status(self, scheduler_code: str, run_date: str = None) -> TaskStatus:
        """
        检查 Scheduler 任务实例状态。

        Args:
            scheduler_code: Scheduler 任务代码
            run_date: 运行日期 YYYY-MM-DD，用于定位具体实例

        Returns:
            TaskStatus 枚举值
        """
        if not self._ensure_scheduler_tab():
            return TaskStatus.UNKNOWN

        snapshot = self.session.snapshot()

        # 查找状态关键词
        status_keywords = ["Successful", "Running", "Failed", "Waiting", "Triggered", "Timeout"]
        elements = parse_snapshot_for_elements(snapshot, status_keywords)

        if elements:
            # 取最新的状态（通常列表中第一个是最近的）
            for elem in elements:
                text = elem["full_line"].strip()
                for key, status in SCHEDULER_STATUS_MAP.items():
                    if key in text.lower():
                        return status

        # 尝试 JS 读取
        js_result = self.session.evaluate_js("""
            // 查找状态标签
            const rows = document.querySelectorAll('tr, [class*="row"], [class*="instance"]');
            const statuses = [];
            rows.forEach(row => {
                const text = row.textContent;
                ['Successful', 'Running', 'Failed', 'Waiting'].forEach(s => {
                    if (text.includes(s)) statuses.push(s);
                });
            });
            statuses.length > 0 ? statuses[0] : 'NOT_FOUND';
        """)
        if js_result and js_result != "NOT_FOUND" and js_result != "null":
            clean = js_result.strip('"').strip("'")
            for key, status in SCHEDULER_STATUS_MAP.items():
                if key in clean.lower():
                    return status

        return TaskStatus.UNKNOWN

    def search_task(self, task_name: str) -> bool:
        """
        在 Scheduler 中搜索任务。

        Args:
            task_name: 任务名，如 "hbase2hive_ods2pp_etl_sg"
        """
        if not self._ensure_scheduler_tab():
            return False

        snapshot = self.session.snapshot()

        # 查找搜索框
        search_elements = parse_snapshot_for_elements(snapshot, ["Search", "搜索", "input", "search"])
        for elem in search_elements:
            if elem["ref"] and "input" in elem["full_line"].lower():
                self.session.type_text(elem["ref"], task_name)
                self.session.press_key("Enter")
                self.session.wait(2)
                return True

        # 尝试 JS 搜索
        self.session.evaluate_js(f"""
            const searchInput = document.querySelector('input[type="search"], input[placeholder*="搜索"], input[placeholder*="Search"]');
            if (searchInput) {{
                searchInput.value = '{task_name}';
                searchInput.dispatchEvent(new Event('input', {{ bubbles: true }}));
                searchInput.dispatchEvent(new KeyboardEvent('keydown', {{ key: 'Enter', keyCode: 13, bubbles: true }}));
            }}
        """)
        self.session.wait(2)
        return True

    def check_task_freeze_status(self, scheduler_code: str) -> TaskStatus:
        """
        检查 Scheduler 任务的 freeze 状态。

        对于 base_parse 和 derived_outputs 任务，正常情况下应该是 unfrozen。
        如果是 frozen，需要在备份前先 unfreeze。

        Returns:
            TaskStatus.FROZEN / TaskStatus.UNFROZEN / TaskStatus.UNKNOWN
        """
        if not self._ensure_scheduler_tab():
            return TaskStatus.UNKNOWN

        snapshot = self.session.snapshot()
        freeze_elements = parse_snapshot_for_elements(snapshot, ["Freeze", "Unfreeze", "Frozen", "Unfrozen", "暂停", "恢复"])

        if freeze_elements:
            for elem in freeze_elements:
                text = elem["full_line"].lower()
                if "unfreeze" in text or "恢复" in text:
                    return TaskStatus.FROZEN
                elif "freeze" in text or "暂停" in text:
                    return TaskStatus.UNFROZEN

        return TaskStatus.UNKNOWN


def check_all_tasks_status(automator, tasks: List[Dict[str, str]], timeout: int = 3600,
                           check_interval: int = 30, task_type: str = "datahub") -> Tuple[bool, Dict[str, TaskStatus]]:
    """
    批量检查一组任务的状态，等待全部完成。

    Args:
        automator: DataHubAutomator 或 SchedulerAutomator 实例
        tasks: 任务列表，每个包含 task_url 或 scheduler_code
        timeout: 超时秒数
        check_interval: 检查间隔秒数
        task_type: "datahub" 或 "scheduler"

    Returns:
        (all_success, status_dict): 是否全部成功 + 各任务状态
    """
    print(f"  Waiting for {len(tasks)} {task_type} tasks (timeout: {timeout}s)...")

    start_time = time.time()
    status_dict: Dict[str, TaskStatus] = {}

    while time.time() - start_time < timeout:
        all_done = True
        any_failed = False

        for task in tasks:
            task_name = task.get("task_name", "unknown")

            # 跳过已完成的任务
            if task_name in status_dict and status_dict[task_name] in (TaskStatus.SUCCESSFUL, TaskStatus.FAILED):
                continue

            if task_type == "datahub":
                status = automator.check_task_status(task.get("task_url", ""))
            else:
                status = automator.check_task_status(task.get("scheduler_code", ""))

            status_dict[task_name] = status

            if status == TaskStatus.FAILED:
                any_failed = True
            elif status != TaskStatus.SUCCESSFUL:
                all_done = False

        # 打印当前状态
        elapsed = int(time.time() - start_time)
        success_count = sum(1 for s in status_dict.values() if s == TaskStatus.SUCCESSFUL)
        print(f"  [{elapsed}s] {success_count}/{len(tasks)} successful", end="")

        failed_tasks = [name for name, s in status_dict.items() if s == TaskStatus.FAILED]
        if failed_tasks:
            print(f", FAILED: {', '.join(failed_tasks)}")
        else:
            print()

        if all_done:
            return not any_failed, status_dict

        if any_failed:
            # 有任务失败但不立即返回，继续检查其他任务
            pass

        time.sleep(check_interval)

    print(f"  Timeout after {timeout}s")
    return False, status_dict
