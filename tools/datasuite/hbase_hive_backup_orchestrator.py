#!/usr/bin/env python3
"""
HBase-Hive Backup Orchestrator - 完整实现

自动化执行国家备份流程:
1. unfreeze hbase_sync 任务 → trigger 执行
2. 等待 base_parse 任务自动触发完成
3. 等待 derived_outputs 任务自动触发完成
4. freeze hbase_sync 任务

基于 Chrome Codex 扩展实现浏览器自动化。
所有生产操作需要明确授权。

用法:
  # 查看执行计划
  python3 hbase_hive_backup_orchestrator.py --chain-id sg_llm_hbase_sync --plan-only

  # Dry run（只检查前提条件）
  python3 hbase_hive_backup_orchestrator.py --chain-id sg_llm_hbase_sync --dry-run

  # 执行备份（需要在 Codex session 中运行）
  python3 hbase_hive_backup_orchestrator.py --chain-id sg_llm_hbase_sync

  # 指定日期
  python3 hbase_hive_backup_orchestrator.py --chain-id sg_llm_hbase_sync --run-date 2026-05-22
"""

import yaml
import time
import json
import sys
import argparse
from datetime import datetime, timedelta
from pathlib import Path
from typing import Dict, List, Optional, Tuple
from dataclasses import dataclass
from enum import Enum


# ============================================================
# 状态枚举
# ============================================================

class TaskStatus(Enum):
    FREEZE = "freeze"
    UNFREEZE = "unfreeze"
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
    UNKNOWN = "unknown"


class BackupPhase(Enum):
    INIT = "init"
    HBASE_SYNC_UNFREEZE = "hbase_sync_unfreeze"
    HBASE_SYNC_TRIGGER = "hbase_sync_trigger"
    HBASE_SYNC_RUNNING = "hbase_sync_running"
    BASE_PARSE_WAIT = "base_parse_wait"
    DERIVED_OUTPUTS_WAIT = "derived_outputs_wait"
    HBASE_SYNC_FREEZE = "hbase_sync_freeze"
    COMPLETED = "completed"
    ERROR = "error"


# ============================================================
# 数据类
# ============================================================

@dataclass
class TaskInfo:
    """任务信息"""
    task_id: str
    task_name: str
    task_url: str
    task_role: str
    scheduler_path: Optional[str] = None
    scheduler_code: Optional[str] = None
    status: TaskStatus = TaskStatus.UNKNOWN
    last_checked: Optional[datetime] = None


# ============================================================
# 主编排器
# ============================================================

class BackupOrchestrator:
    """备份编排器"""

    def __init__(self, chain_id: str, run_date: str = None, browser_session=None):
        """
        Args:
            chain_id: 链路ID，如 sg_llm_hbase_sync
            run_date: 运行日期 YYYY-MM-DD，默认为昨天
            browser_session: ChromeCodexSession 实例。为 None 时只生成计划。
        """
        self.chain_id = chain_id
        self.run_date = self._parse_run_date(run_date)
        self.grass_date = self.run_date - timedelta(days=1)

        # 加载链路配置
        self.manifest_path = Path(__file__).parent.parent.parent / "metadata" / "datasuite" / "hbase_hive_backup_chains.yaml"
        self.chain = self._load_chain()

        # 初始化任务信息
        self.hbase_sync_tasks: List[TaskInfo] = []
        self.base_parse_tasks: List[TaskInfo] = []
        self.derived_outputs_tasks: List[TaskInfo] = []

        # 状态管理
        self.current_phase = BackupPhase.INIT
        self.error_message = None

        # 浏览器自动化器（延迟初始化）
        self.browser_session = browser_session
        self.datahub_automator = None
        self.scheduler_automator = None

        self._initialize_tasks()

    def _parse_run_date(self, run_date: str) -> datetime:
        if run_date:
            return datetime.strptime(run_date, "%Y-%m-%d")
        return datetime.now() - timedelta(days=1)

    def _load_chain(self) -> Dict:
        try:
            with open(self.manifest_path, 'r', encoding='utf-8') as f:
                manifest = yaml.safe_load(f)

            for chain in manifest.get('chains', []):
                if chain.get('chain_id') == self.chain_id:
                    return chain

            raise ValueError(f"Chain ID '{self.chain_id}' not found in manifest")
        except Exception as e:
            raise RuntimeError(f"Failed to load manifest: {e}")

    def _initialize_tasks(self):
        for group in self.chain.get('task_groups', []):
            group_id = group.get('group_id')
            tasks = group.get('tasks', [])

            for task in tasks:
                task_info = TaskInfo(
                    task_id=task.get('task_id', ''),
                    task_name=task.get('task_name', ''),
                    task_url=task.get('task_url', ''),
                    task_role=task.get('task_role', ''),
                    scheduler_path=task.get('scheduler_path'),
                    scheduler_code=task.get('scheduler_code')
                )

                if group_id == 'hbase_sync':
                    self.hbase_sync_tasks.append(task_info)
                elif group_id == 'base_parse':
                    self.base_parse_tasks.append(task_info)
                elif group_id == 'derived_outputs':
                    self.derived_outputs_tasks.append(task_info)

    def _init_automators(self):
        """延迟初始化浏览器自动化器"""
        if self.browser_session and not self.datahub_automator:
            from browser_automation import DataHubAutomator, SchedulerAutomator
            self.datahub_automator = DataHubAutomator(self.browser_session)
            self.scheduler_automator = SchedulerAutomator(self.browser_session)

    def generate_execution_plan(self) -> str:
        """生成执行计划"""
        lines = []
        lines.append("=" * 60)
        lines.append("HBase-Hive Backup Execution Plan")
        lines.append("=" * 60)
        lines.append(f"Chain ID: {self.chain_id}")
        lines.append(f"Region: {self.chain.get('region')}")
        lines.append(f"Run Date: {self.run_date.strftime('%Y-%m-%d')}")
        lines.append(f"Grass Date: {self.grass_date.strftime('%Y-%m-%d')}")
        lines.append("")

        lines.append("Execution Steps:")
        lines.append("-" * 40)
        lines.append("1. Unfreeze 7 hbase_sync tasks (freeze -> unfreeze)")
        lines.append("2. Trigger 7 hbase_sync tasks")
        lines.append("3. Wait for all 7 hbase_sync tasks to complete (Successful)")
        lines.append("4. Wait for 7 base_parse tasks to auto-trigger and complete")
        lines.append("5. Wait for 2 derived_outputs tasks to auto-trigger and complete")
        lines.append("6. Freeze 7 hbase_sync tasks (unfreeze -> freeze)")
        lines.append("")

        lines.append("Task Details:")
        lines.append("-" * 40)

        lines.append(f"\n[HBase Sync Tasks - {len(self.hbase_sync_tasks)} tasks]")
        for i, task in enumerate(self.hbase_sync_tasks, 1):
            lines.append(f"  {i}. {task.task_name}")
            if task.task_id:
                lines.append(f"     Task ID: {task.task_id}")
            lines.append(f"     URL: {task.task_url}")

        lines.append(f"\n[Base Parse Tasks - {len(self.base_parse_tasks)} tasks]")
        for i, task in enumerate(self.base_parse_tasks, 1):
            lines.append(f"  {i}. {task.task_name}")
            if task.scheduler_code:
                lines.append(f"     Scheduler: {task.scheduler_code}")
            if task.scheduler_path:
                lines.append(f"     Path: {task.scheduler_path}")

        lines.append(f"\n[Derived Outputs Tasks - {len(self.derived_outputs_tasks)} tasks]")
        for i, task in enumerate(self.derived_outputs_tasks, 1):
            lines.append(f"  {i}. {task.task_name}")
            if task.scheduler_code:
                lines.append(f"     Scheduler: {task.scheduler_code}")

        return "\n".join(lines)

    def check_prerequisites(self) -> Tuple[bool, List[str]]:
        """检查执行前提条件"""
        issues = []

        if len(self.hbase_sync_tasks) != 7:
            issues.append(f"Expected 7 hbase_sync tasks, found {len(self.hbase_sync_tasks)}")

        for task in self.hbase_sync_tasks:
            if not task.task_url:
                issues.append(f"Missing URL for hbase_sync task: {task.task_name}")

        if len(self.base_parse_tasks) != 7:
            issues.append(f"Expected 7 base_parse tasks, found {len(self.base_parse_tasks)}")

        if len(self.derived_outputs_tasks) != 2:
            issues.append(f"Expected 2 derived_outputs tasks, found {len(self.derived_outputs_tasks)}")

        if not self.browser_session:
            issues.append("No browser session provided - will run in dry-run mode")

        return len(issues) == 0, issues

    def execute_backup(self, dry_run: bool = False) -> bool:
        """
        执行备份流程。

        Args:
            dry_run: 如果 True，只生成计划不执行

        Returns:
            执行是否成功
        """
        print(self.generate_execution_plan())

        success, issues = self.check_prerequisites()
        if not success:
            print("\n[ERROR] Prerequisites check failed:")
            for issue in issues:
                print(f"  - {issue}")
            return False

        if dry_run:
            print("\n[DRY RUN] No actual execution - plan generated successfully")
            return True

        self._init_automators()

        if not self.datahub_automator or not self.scheduler_automator:
            print("\n[ERROR] Browser automators not initialized. Need Chrome Codex session.")
            return False

        print("\n" + "=" * 60)
        print("Starting backup execution...")
        print("=" * 60)

        try:
            # 阶段 1: unfreeze hbase_sync
            print("\n[Phase 1/5] HBase Sync - Unfreeze")
            self.current_phase = BackupPhase.HBASE_SYNC_UNFREEZE
            if not self._unfreeze_hbase_sync():
                return False

            # 阶段 2: trigger hbase_sync
            print("\n[Phase 2/5] HBase Sync - Trigger")
            self.current_phase = BackupPhase.HBASE_SYNC_TRIGGER
            if not self._trigger_hbase_sync():
                return False

            # 阶段 3: 等待 hbase_sync 完成
            print("\n[Phase 3/5] Waiting for HBase Sync completion")
            self.current_phase = BackupPhase.HBASE_SYNC_RUNNING
            if not self._wait_for_hbase_sync():
                return False

            # 阶段 4: 等待 base_parse 完成（自动触发）
            print("\n[Phase 4/5] Waiting for Base Parse completion (auto-triggered)")
            self.current_phase = BackupPhase.BASE_PARSE_WAIT
            if not self._wait_for_base_parse():
                return False

            # 阶段 5: 等待 derived_outputs 完成（自动触发）
            print("\n[Phase 5/6] Waiting for Derived Outputs completion (auto-triggered)")
            self.current_phase = BackupPhase.DERIVED_OUTPUTS_WAIT
            if not self._wait_for_derived_outputs():
                return False

            # 阶段 6: freeze hbase_sync
            print("\n[Phase 6/6] Freezing HBase Sync tasks")
            self.current_phase = BackupPhase.HBASE_SYNC_FREEZE
            if not self._freeze_hbase_sync():
                return False

            self.current_phase = BackupPhase.COMPLETED
            self._print_final_report(True)
            return True

        except Exception as e:
            self.current_phase = BackupPhase.ERROR
            self.error_message = str(e)
            print(f"\n[ERROR] Backup failed: {e}")
            self._print_final_report(False)
            return False

    def _unfreeze_hbase_sync(self) -> bool:
        """解冻所有 hbase_sync 任务"""
        print(f"  Unfreezing {len(self.hbase_sync_tasks)} hbase_sync tasks...")
        all_ok = True

        for i, task in enumerate(self.hbase_sync_tasks, 1):
            print(f"  [{i}/{len(self.hbase_sync_tasks)}] Unfreezing {task.task_name}")
            if self.datahub_automator:
                ok = self.datahub_automator.unfreeze_task(task.task_url)
                if not ok:
                    print(f"    WARNING: Unfreeze may have failed for {task.task_name}")
                    all_ok = False
            else:
                print(f"    [DRY RUN] Would unfreeze")

        if all_ok:
            print("  All hbase_sync tasks unfrozen")
        return all_ok

    def _trigger_hbase_sync(self) -> bool:
        """触发所有 hbase_sync 任务"""
        print(f"  Triggering {len(self.hbase_sync_tasks)} hbase_sync tasks...")
        all_ok = True

        for i, task in enumerate(self.hbase_sync_tasks, 1):
            print(f"  [{i}/{len(self.hbase_sync_tasks)}] Triggering {task.task_name}")
            if self.datahub_automator:
                ok = self.datahub_automator.trigger_task(task.task_url)
                if not ok:
                    print(f"    WARNING: Trigger may have failed for {task.task_name}")
                    all_ok = False
            else:
                print(f"    [DRY RUN] Would trigger")

        if all_ok:
            print("  All hbase_sync tasks triggered")
        return all_ok

    def _wait_for_hbase_sync(self, timeout: int = 7200, check_interval: int = 60) -> bool:
        """等待所有 hbase_sync 任务完成"""
        if not self.datahub_automator:
            print("  [DRY RUN] Would wait for hbase_sync completion")
            return True

        from browser_automation import check_all_tasks_status

        tasks = [{"task_name": t.task_name, "task_url": t.task_url} for t in self.hbase_sync_tasks]
        all_success, status_dict = check_all_tasks_status(
            self.datahub_automator, tasks,
            timeout=timeout, check_interval=check_interval,
            task_type="datahub"
        )

        if not all_success:
            failed = [name for name, s in status_dict.items() if s.value == "Failed"]
            if failed:
                print(f"  FAILED tasks: {', '.join(failed)}")
                return False

        print("  All hbase_sync tasks completed successfully")
        return True

    def _wait_for_base_parse(self, timeout: int = 7200, check_interval: int = 60) -> bool:
        """等待 base_parse 任务完成（自动触发）"""
        if not self.scheduler_automator:
            print("  [DRY RUN] Would wait for base_parse completion")
            return True

        print("  base_parse tasks auto-trigger after hbase_sync completes")
        print(f"  Waiting for {len(self.base_parse_tasks)} base_parse tasks (timeout: {timeout}s)...")

        start_time = time.time()

        while time.time() - start_time < timeout:
            all_done = True
            any_failed = False

            for task in self.base_parse_tasks:
                if task.status == TaskStatus.SUCCESS:
                    continue

                status = self.scheduler_automator.check_task_status(task.scheduler_code or task.task_name)

                if status.value == "Successful":
                    task.status = TaskStatus.SUCCESS
                elif status.value == "Failed":
                    task.status = TaskStatus.FAILED
                    any_failed = True
                else:
                    all_done = False

            elapsed = int(time.time() - start_time)
            success_count = sum(1 for t in self.base_parse_tasks if t.status == TaskStatus.SUCCESS)
            print(f"  [{elapsed}s] base_parse: {success_count}/{len(self.base_parse_tasks)} successful")

            if all_done:
                print("  All base_parse tasks completed successfully")
                return True

            if any_failed:
                failed = [t.task_name for t in self.base_parse_tasks if t.status == TaskStatus.FAILED]
                print(f"  FAILED base_parse tasks: {', '.join(failed)}")
                return False

            time.sleep(check_interval)

        print(f"  Timeout waiting for base_parse after {timeout}s")
        return False

    def _wait_for_derived_outputs(self, timeout: int = 7200, check_interval: int = 60) -> bool:
        """等待 derived_outputs 任务完成（自动触发）"""
        if not self.scheduler_automator:
            print("  [DRY RUN] Would wait for derived_outputs completion")
            return True

        print("  derived_outputs tasks auto-trigger after base_parse completes")
        print(f"  Waiting for {len(self.derived_outputs_tasks)} derived_outputs tasks (timeout: {timeout}s)...")

        start_time = time.time()

        while time.time() - start_time < timeout:
            all_done = True
            any_failed = False

            for task in self.derived_outputs_tasks:
                if task.status == TaskStatus.SUCCESS:
                    continue

                status = self.scheduler_automator.check_task_status(task.scheduler_code or task.task_name)

                if status.value == "Successful":
                    task.status = TaskStatus.SUCCESS
                elif status.value == "Failed":
                    task.status = TaskStatus.FAILED
                    any_failed = True
                else:
                    all_done = False

            elapsed = int(time.time() - start_time)
            success_count = sum(1 for t in self.derived_outputs_tasks if t.status == TaskStatus.SUCCESS)
            print(f"  [{elapsed}s] derived_outputs: {success_count}/{len(self.derived_outputs_tasks)} successful")

            if all_done:
                print("  All derived_outputs tasks completed successfully")
                return True

            if any_failed:
                failed = [t.task_name for t in self.derived_outputs_tasks if t.status == TaskStatus.FAILED]
                print(f"  FAILED derived_outputs tasks: {', '.join(failed)}")
                return False

            time.sleep(check_interval)

        print(f"  Timeout waiting for derived_outputs after {timeout}s")
        return False

    def _freeze_hbase_sync(self) -> bool:
        """冻结所有 hbase_sync 任务"""
        print(f"  Freezing {len(self.hbase_sync_tasks)} hbase_sync tasks...")
        all_ok = True

        for i, task in enumerate(self.hbase_sync_tasks, 1):
            print(f"  [{i}/{len(self.hbase_sync_tasks)}] Freezing {task.task_name}")
            if self.datahub_automator:
                ok = self.datahub_automator.freeze_task(task.task_url)
                if not ok:
                    print(f"    WARNING: Freeze may have failed for {task.task_name}")
                    all_ok = False
            else:
                print(f"    [DRY RUN] Would freeze")

        if all_ok:
            print("  All hbase_sync tasks frozen")
        return all_ok

    def _print_final_report(self, success: bool):
        """打印最终报告"""
        print("\n" + "=" * 60)
        region = self.chain.get('region', 'unknown')
        date_str = self.run_date.strftime('%Y-%m-%d')
        grass_str = self.grass_date.strftime('%Y-%m-%d')

        if success:
            print(f"BACKUP COMPLETED SUCCESSFULLY")
        else:
            print(f"BACKUP FAILED")

        print(f"Chain: {self.chain_id}")
        print(f"Region: {region}")
        print(f"Run Date: {date_str} / grass_date={grass_str}")
        print(f"Phase: {self.current_phase.value}")

        if self.error_message:
            print(f"Error: {self.error_message}")

        print()

        # hbase_sync 状态
        hbase_ok = sum(1 for t in self.hbase_sync_tasks if t.status == TaskStatus.SUCCESS)
        print(f"hbase_sync: {hbase_ok}/{len(self.hbase_sync_tasks)} successful")

        # base_parse 状态
        parse_ok = sum(1 for t in self.base_parse_tasks if t.status == TaskStatus.SUCCESS)
        print(f"base_parse: {parse_ok}/{len(self.base_parse_tasks)} successful")

        # derived_outputs 状态
        derived_ok = sum(1 for t in self.derived_outputs_tasks if t.status == TaskStatus.SUCCESS)
        print(f"derived_outputs: {derived_ok}/{len(self.derived_outputs_tasks)} successful")

        # Final tables
        chain_outputs = self.chain.get('chain_outputs', {})
        required_tables = chain_outputs.get('required_tables', [])
        if required_tables:
            print()
            print("Final tables:")
            for table in required_tables:
                print(f"  - {table}: {'ready' if success else 'not ready'}")

        print("=" * 60)

    def get_status_report(self) -> str:
        """获取状态报告"""
        lines = []
        lines.append("=" * 60)
        lines.append("Backup Status Report")
        lines.append("=" * 60)
        lines.append(f"Chain: {self.chain_id}")
        lines.append(f"Region: {self.chain.get('region')}")
        lines.append(f"Phase: {self.current_phase.value}")
        lines.append(f"Run Date: {self.run_date.strftime('%Y-%m-%d')}")

        if self.error_message:
            lines.append(f"Error: {self.error_message}")

        lines.append("\nTask Status:")
        lines.append("-" * 40)

        lines.append("\n[HBase Sync Tasks]")
        for task in self.hbase_sync_tasks:
            lines.append(f"  {task.task_name}: {task.status.value}")

        lines.append("\n[Base Parse Tasks]")
        for task in self.base_parse_tasks:
            lines.append(f"  {task.task_name}: {task.status.value}")

        lines.append("\n[Derived Outputs Tasks]")
        for task in self.derived_outputs_tasks:
            lines.append(f"  {task.task_name}: {task.status.value}")

        return "\n".join(lines)


# ============================================================
# 主函数
# ============================================================

def main():
    parser = argparse.ArgumentParser(
        description="HBase-Hive Backup Orchestrator",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Show execution plan
  python3 hbase_hive_backup_orchestrator.py --chain-id sg_llm_hbase_sync --plan-only

  # Dry run (check prerequisites only)
  python3 hbase_hive_backup_orchestrator.py --chain-id sg_llm_hbase_sync --dry-run

  # Execute backup (in Codex session with Chrome extension)
  python3 hbase_hive_backup_orchestrator.py --chain-id sg_llm_hbase_sync

  # Execute with specific date
  python3 hbase_hive_backup_orchestrator.py --chain-id sg_llm_hbase_sync --run-date 2026-05-22
        """
    )

    parser.add_argument("--chain-id", required=True, help="Chain ID (e.g., sg_llm_hbase_sync, sg_full_backup)")
    parser.add_argument("--run-date", help="Run date (YYYY-MM-DD), default is yesterday")
    parser.add_argument("--dry-run", action="store_true", help="Check prerequisites only, no execution")
    parser.add_argument("--plan-only", action="store_true", help="Show execution plan only")
    parser.add_argument("--timeout", type=int, default=7200, help="Timeout per phase in seconds (default: 7200)")
    parser.add_argument("--check-interval", type=int, default=60, help="Status check interval in seconds (default: 60)")

    args = parser.parse_args()

    try:
        orchestrator = BackupOrchestrator(args.chain_id, args.run_date)

        if args.plan_only:
            print(orchestrator.generate_execution_plan())
            return 0

        success = orchestrator.execute_backup(dry_run=args.dry_run)

        if not args.dry_run and not args.plan_only:
            print("\n" + orchestrator.get_status_report())

        return 0 if success else 1

    except Exception as e:
        print(f"[ERROR] {e}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
