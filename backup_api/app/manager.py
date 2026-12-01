"""备份作业管理器（核心业务逻辑，仅依赖标准库）。

PostgreSQL 相关操作被抽象成 Backend 协议注入，因此本模块可以用内存假后端
在没有数据库/第三方库的环境下离线自测。

关键规则：
1. 建单即开启一个 REPEATABLE READ 事务拿到快照 id，事务连接在整单生命周期内
   持有快照；两张表用各自的连接 SET TRANSACTION SNAPSHOT 复用同一快照并行导出。
2. 单表断线后进入 FAILED，30 秒补读窗口内可单独重试该表；已 DONE 的表不重读，
   其 CSV 原样沿用。
3. 快照失效（holder 连接被终止等）或窗口到期仍未导齐 -> 整单 FAILED 并释放快照。
4. 两份 CSV 落盘后立即释放快照，然后进入 PACKAGING 打包 ZIP。ZIP 完整落盘
   （原子改名成功）后作业才 SUCCEEDED 并开放下载；打包期间下载返回 409。
5. 打包失败：删除坏包、保留两份 CSV，作业 FAILED 并在 fail_reason / package.error
   中给出原因。之后可在不依赖数据库的情况下重打包已落盘的 CSV。
"""
from __future__ import annotations

import asyncio
import logging
import os
import time
import zipfile
from typing import Callable, Optional, Protocol

from .models import (
    EXPORT_TABLES,
    BackupJob,
    JobStatus,
    PackageStatus,
    TableState,
    TableStatus,
)

logger = logging.getLogger("backup.manager")


class TableExportError(Exception):
    """导出过程中连接断开等可重试错误。"""


class SnapshotInvalidError(Exception):
    """原快照已失效，重试无意义，整单失败。"""


class PackageUnavailableError(RuntimeError):
    """两份 CSV 不齐备 / ZIP 尚不可用，无法重打包或下载。"""


class ExportResult:
    def __init__(self, rows: int, size_bytes: int):
        self.rows = rows
        self.size_bytes = size_bytes


class Backend(Protocol):
    """由 PostgreSQL 适配层实现；测试时用假实现替换。"""

    async def acquire_snapshot(self) -> tuple[str, int]:
        """开启持有快照的事务，返回 (snapshot_id, holder 后端进程 pid)。"""

    async def release_snapshot(self, snapshot_id: str) -> None:
        """提交/回滚 holder 事务，释放快照。"""

    async def snapshot_alive(self, job: BackupJob) -> bool:
        """holder 事务与快照是否仍然有效。"""

    async def export_table(
        self,
        job: BackupJob,
        table: TableState,
        dest_csv_path: str,
        is_interrupted: Callable[[], bool],
    ) -> ExportResult:
        """用独立连接复用 job 的快照导出单表到 CSV。

        is_interrupted 返回 True 时，应在写完部分数据后抛出 TableExportError，
        用于模拟读表断线。断线产生的 .partial 文件由管理器清理。
        """


class BackupManager:
    def __init__(
        self,
        backend: Backend,
        backup_dir: str,
        retry_window_seconds: float = 30.0,
        sweep_interval: float = 1.0,
        zip_writer: Optional[Callable[[str, list[tuple[str, str]]], None]] = None,
    ) -> None:
        self.backend = backend
        self.backup_dir = backup_dir
        self.retry_window = retry_window_seconds
        self.sweep_interval = sweep_interval
        # 可注入的写包函数（测试写盘失败注入；生产用默认实现）
        self._zip_writer = zip_writer or self._write_zip
        # 作业元数据文件名（每单目录下）；用于重启后离线重打包
        self._meta_filename = "job.json"
        self._jobs: dict[str, BackupJob] = {}
        # 每张表一把"尝试锁"：同一表的导出/补读互斥，不同表互不阻塞 -> 两表并行
        self._table_locks: dict[str, dict[str, asyncio.Lock]] = {}
        # 作业级状态锁：保护状态机迁移
        self._state_locks: dict[str, asyncio.Lock] = {}
        # 每张表挂起的断线模拟标记：job_id -> {table_name, ...}
        self._pending_faults: dict[str, set[str]] = {}
        # 打包失败注入（演示/测试）：job_id -> 剩余次数
        self._package_faults: dict[str, int] = {}
        # 每单的打包互斥锁：同一时刻只有一个协程在写 ZIP
        self._package_locks: dict[str, asyncio.Lock] = {}
        # 后台打包任务：job_id -> Task（用于 stop 时收尾）
        self._package_tasks: dict[str, asyncio.Task] = {}
        self._sweeper_task: Optional[asyncio.Task] = None
        os.makedirs(self.backup_dir, exist_ok=True)
        self._load_existing_jobs()

    # ---------------- 生命周期 ----------------

    def _load_existing_jobs(self) -> None:
        """启动时扫描备份目录，加载历史作业元数据。

        这样 API/数据库重启后，只要两份 CSV 还在盘上，就能调用 repackage
        离线重打包取回备份。元数据读取失败不影响服务启动。
        """
        import json

        try:
            entries = os.listdir(self.backup_dir)
        except OSError:
            return
        for job_id in entries:
            job_dir = os.path.join(self.backup_dir, job_id)
            meta_path = os.path.join(job_dir, self._meta_filename)
            if not os.path.isdir(job_dir):
                continue
            job: Optional[BackupJob] = None
            if os.path.exists(meta_path):
                try:
                    with open(meta_path, "r", encoding="utf-8") as fp:
                        meta = json.load(fp)
                    job = BackupJob.from_meta(meta, job_dir)
                except Exception:
                    logger.exception("加载历史作业 %s 失败，尝试按 CSV 恢复", job_id)
            if job is None:
                job = self._recover_job_from_csvs(job_id, job_dir)
            if job is None:
                continue
            self._jobs[job.job_id] = job
            self._state_locks[job.job_id] = asyncio.Lock()
            self._table_locks[job.job_id] = {name: asyncio.Lock() for name in job.tables}
            logger.info("已加载历史作业 %s（状态 %s）", job.job_id, job.status.value)

    def _recover_job_from_csvs(self, job_id: str, job_dir: str) -> Optional[BackupJob]:
        """元数据丢失但两份 CSV 还在时，按目录名恢复为"可重打包"的失败作业。"""
        csvs = {name: os.path.join(job_dir, f"{name}.csv") for name in EXPORT_TABLES}
        if not all(os.path.exists(p) for p in csvs.values()):
            return None
        job = BackupJob.new()
        job.job_id = job_id
        job.snapshot_dead = True
        for name, path in csvs.items():
            try:
                size = os.path.getsize(path)
            except OSError:
                size = 0
            job.tables[name].mark_done(path, 0, size)
        job.package_status = PackageStatus.FAILED
        job.package_error = "缺少作业元数据（job.json），已按 CSV 恢复"
        job.status = JobStatus.FAILED
        job.fail_reason = "打包失败：缺少作业元数据，可 repackage 重建 ZIP"
        logger.info("按 CSV 恢复作业 %s", job_id)
        self._persist_job(job)
        return job

    def _meta_path(self, job: BackupJob) -> str:
        return os.path.join(self.backup_dir, job.job_id, self._meta_filename)

    def _persist_job(self, job: BackupJob) -> None:
        """原子写作业元数据；失败只记日志，不影响主流程。"""
        import json

        path = self._meta_path(job)
        tmp = path + ".tmp"
        try:
            os.makedirs(os.path.dirname(path), exist_ok=True)
            with open(tmp, "w", encoding="utf-8") as fp:
                json.dump(job.to_meta(), fp, ensure_ascii=False)
            os.replace(tmp, path)
        except Exception:
            self._remove_quietly(tmp)
            logger.warning("写作业元数据失败：%s", path, exc_info=True)

    async def start(self) -> None:
        if self._sweeper_task is None:
            self._sweeper_task = asyncio.create_task(self._sweep_expired())

    async def stop(self) -> None:
        if self._sweeper_task is not None:
            self._sweeper_task.cancel()
            self._sweeper_task = None
        # 等待进行中的打包收尾，避免留下不完整的 ZIP
        tasks = [t for t in self._package_tasks.values() if not t.done()]
        if tasks:
            _, pending = await asyncio.wait(tasks, timeout=5.0)
            for task in pending:
                task.cancel()
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)
        self._package_tasks.clear()
        # 关闭时释放所有仍持有的快照
        for job in list(self._jobs.values()):
            if job.status in (JobStatus.RUNNING, JobStatus.PACKAGING) and job.snapshot_id:
                await self._safe_release(job)

    # ---------------- 查询 ----------------

    def get_job(self, job_id: str) -> BackupJob:
        if job_id not in self._jobs:
            raise KeyError(job_id)
        return self._jobs[job_id]

    def list_jobs(self) -> list[BackupJob]:
        return list(self._jobs.values())

    def seconds_left_in_window(self, job: BackupJob, table: TableState) -> Optional[float]:
        if table.failed_at is None:
            return None
        return max(0.0, self.retry_window - (time.monotonic() - table.failed_at))

    # ---------------- 建单 / 导出 ----------------

    async def create_job(self, fail_tables: Optional[list[str]] = None) -> BackupJob:
        job = BackupJob.new()
        if fail_tables:
            unknown = set(fail_tables) - set(job.tables)
            if unknown:
                raise ValueError(f"unknown table(s): {sorted(unknown)}")
            self._pending_faults[job.job_id] = set(fail_tables)

        self._jobs[job.job_id] = job
        self._state_locks[job.job_id] = asyncio.Lock()
        self._table_locks[job.job_id] = {name: asyncio.Lock() for name in job.tables}

        job_dir = os.path.join(self.backup_dir, job.job_id)
        os.makedirs(job_dir, exist_ok=True)
        self._persist_job(job)

        # 1) 先拿到全单统一快照
        try:
            snapshot_id, holder_pid = await self.backend.acquire_snapshot()
        except Exception as exc:
            job.fail(f"acquire snapshot failed: {exc}")
            self._persist_job(job)
            raise
        job.snapshot_id = snapshot_id
        job.snapshot_holder_pid = holder_pid
        self._persist_job(job)
        logger.info("job %s acquired snapshot %s (pid=%s)", job.job_id, snapshot_id, holder_pid)

        # 2) 两张表各自起任务，从同一快照并行导出
        for logical_name in job.tables:
            asyncio.create_task(self._run_export(job.job_id, logical_name))
        return job

    def _csv_paths(self, job: BackupJob, table: TableState) -> tuple[str, str]:
        job_dir = os.path.join(self.backup_dir, job.job_id)
        final_path = os.path.join(job_dir, f"{table.name}.csv")
        partial_path = final_path + ".partial"
        return final_path, partial_path

    async def _run_export(self, job_id: str, table_name: str) -> None:
        job = self._jobs[job_id]
        table = job.tables[table_name]
        final_path, partial_path = self._csv_paths(job, table)

        # 每表独立尝试锁：同表导出/补读互斥，两张表之间完全并行
        async with self._table_locks[job_id][table_name]:
            async with self._state_locks[job_id]:
                if job.status is not JobStatus.RUNNING:
                    return
                if table.is_done():
                    # 已导好的表永不重读
                    return
                if not await self._snapshot_usable(job):
                    await self._fail_job(job, "snapshot invalid before export")
                    return
                table.mark_exporting()

            # 每次检查都实时读取挂起标记，使"导出进行中挂断线"也能生效
            def is_interrupted() -> bool:
                return table_name in self._pending_faults.get(job_id, set())

            try:
                result = await self.backend.export_table(
                    job, table, partial_path, is_interrupted
                )
            except SnapshotInvalidError as exc:
                self._consume_fault(job_id, table_name)
                async with self._state_locks[job_id]:
                    job.snapshot_dead = True
                    table.mark_failed(str(exc), time.monotonic())
                    await self._fail_job(job, f"snapshot invalid: {exc}")
                return
            except TableExportError as exc:
                self._consume_fault(job_id, table_name)
                # 清掉断线产生的残文件；下次补读从头 COPY，但仍走原快照
                self._remove_quietly(partial_path)
                async with self._state_locks[job_id]:
                    table.mark_failed(str(exc), time.monotonic())
                    await self._check_window(job)
                    self._persist_job(job)
                logger.warning(
                    "job %s table %s interrupted: %s；进入 %.0f 秒补读窗口",
                    job_id, table_name, exc, self.retry_window,
                )
                return
            except Exception as exc:  # 未预期错误同样按断线处理，留给补读一次机会
                self._consume_fault(job_id, table_name)
                self._remove_quietly(partial_path)
                async with self._state_locks[job_id]:
                    table.mark_failed(f"unexpected: {exc!r}", time.monotonic())
                    await self._check_window(job)
                    self._persist_job(job)
                logger.exception("job %s table %s unexpected error", job_id, table_name)
                return

            # 成功：partial 原子改名，已 DONE 的其他表完全不受影响
            async with self._state_locks[job_id]:
                if job.status is not JobStatus.RUNNING:
                    self._remove_quietly(partial_path)
                    return
                os.replace(partial_path, final_path)
                table.mark_done(final_path, result.rows, result.size_bytes)
                logger.info(
                    "job %s table %s DONE rows=%s", job_id, table_name, result.rows
                )
                if job.all_tables_done():
                    await self._complete_job(job)
                else:
                    self._persist_job(job)

    def _consume_fault(self, job_id: str, table_name: str) -> None:
        faults = self._pending_faults.get(job_id)
        if faults:
            faults.discard(table_name)

    # ---------------- 断线补读 ----------------

    async def retry_table(self, job_id: str, table_name: str, fail_again: bool = False) -> BackupJob:
        job = self.get_job(job_id)
        if table_name not in job.tables:
            raise ValueError(f"unknown table: {table_name}")
        table = job.tables[table_name]

        async with self._state_locks[job_id]:
            # 幂等：已导好的表永不重读，作业结束后也允许安全调用
            if table.is_done():
                return job
            if table.status is not TableStatus.FAILED:
                raise RuntimeError(f"table {table_name} 当前状态 {table.status.value}，无需重试")

            # 补读窗口优先判断：窗口到期是该表不可补读的确定性原因
            left = self.seconds_left_in_window(job, table)
            if left is None or left <= 0:
                await self._fail_job(job, f"表 {table_name} 补读窗口（{self.retry_window:.0f}s）已到期")
                raise TimeoutError("补读窗口已到期，整单失败")

            if job.snapshot_dead or not await self._snapshot_usable(job):
                job.snapshot_dead = True
                await self._fail_job(job, "原快照已失效，补读被拒绝")
                raise SnapshotInvalidError("原快照已失效，整单失败")

            if job.status is not JobStatus.RUNNING:
                raise SnapshotInvalidError(f"job {job_id} 已结束（{job.status.value}），无法补读")

            if fail_again:
                self._pending_faults.setdefault(job_id, set()).add(table_name)

        logger.info("job %s retry table %s，窗口剩余 %.1fs", job_id, table_name, left)
        asyncio.create_task(self._run_export(job_id, table_name))
        return job

    def arm_disconnect(self, job_id: str, table_name: str) -> None:
        """模拟读表断线：给指定表的下一次导出尝试挂上中断标记。

        表正在 EXPORTING 也能挂：后端在批次间隙检查标记并主动断开。
        """
        job = self.get_job(job_id)
        if table_name not in job.tables:
            raise ValueError(f"unknown table: {table_name}")
        if job.status is not JobStatus.RUNNING:
            raise RuntimeError(f"job {job_id} 已结束")
        self._pending_faults.setdefault(job_id, set()).add(table_name)

    def arm_package_failure(self, job_id: str, times: int = 1) -> None:
        """演示/测试用：让该作业接下来 times 次打包失败（不触碰 CSV）。"""
        job = self.get_job(job_id)
        if job.package_status is PackageStatus.DONE and job.zip_ready():
            raise RuntimeError(f"job {job_id} 已打包成功，无需注入")
        self._package_faults[job_id] = max(1, times)

    async def kill_snapshot(self, job_id: str) -> BackupJob:
        """模拟快照失效：终止 holder 后端进程（由后端实现终止动作）。"""
        job = self.get_job(job_id)
        if job.status is not JobStatus.RUNNING:
            return job
        # 优先走后端的"硬终止"（PG: pg_terminate_backend），假后端可退化为 release
        terminate = getattr(self.backend, "terminate_holder", None)
        if terminate is not None:
            await terminate(job)
        else:
            await self.backend.release_snapshot(job.snapshot_id or "")
        job.snapshot_dead = True
        # 正在跑的导出依赖该快照，下一次后端交互会报错；这里同时把未完成表标记掉
        async with self._state_locks[job_id]:
            for table in job.tables.values():
                if not table.is_done() and table.status is not TableStatus.FAILED:
                    table.mark_failed("snapshot holder terminated", time.monotonic())
            await self._fail_job(job, "快照 holder 连接被终止，快照失效")
            self._persist_job(job)
        return job

    # ---------------- 窗口巡检 / 收尾 ----------------

    async def _sweep_expired(self) -> None:
        while True:
            try:
                await asyncio.sleep(self.sweep_interval)
                for job in list(self._jobs.values()):
                    if job.status is JobStatus.RUNNING:
                        await self._check_window(job)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("sweep error")

    async def _check_window(self, job: BackupJob) -> None:
        if job.status is not JobStatus.RUNNING:
            return
        for table in job.failed_tables():
            left = self.seconds_left_in_window(job, table)
            if left is not None and left <= 0:
                await self._fail_job(
                    job,
                    f"表 {table.name} 断线后 {self.retry_window:.0f}s 补读窗口到期仍未导齐",
                )
                return

    async def _snapshot_usable(self, job: BackupJob) -> bool:
        if job.snapshot_dead or not job.snapshot_id:
            return False
        try:
            return await self.backend.snapshot_alive(job)
        except Exception:
            logger.exception("snapshot_alive check failed")
            return False

    async def _complete_job(self, job: BackupJob) -> None:
        """两份 CSV 已齐备：立刻释放快照，然后异步打包。

        注意：作业此刻**还不算成功**。只有 ZIP 完整落盘后才会置 SUCCEEDED
        并开放下载；打包期间状态为 PACKAGING，下载返回 409。
        """
        if not job.all_tables_done():
            return
        if job.status not in (JobStatus.RUNNING, JobStatus.PACKAGING):
            return
        # 数据已全部落盘，快照不再需要 —— 先释放，再打包
        await self._safe_release(job)
        job.status = JobStatus.PACKAGING
        if job.package_status is not PackageStatus.PACKAGING:
            job.package_status = PackageStatus.PENDING
        logger.info("job %s 两份 CSV 已落盘，快照已释放，开始打包 ZIP", job.job_id)
        self._start_package(job)
        # 让打包任务有机会执行到"进入 PACKAGING"，状态对调用方立即可见
        await asyncio.sleep(0)
        self._persist_job(job)

    def _start_package(self, job: BackupJob) -> Optional[asyncio.Task]:
        """启动后台打包任务；已有打包任务在跑则返回 None（不重复打包）。"""
        existing = self._package_tasks.get(job.job_id)
        if existing is not None and not existing.done():
            return None
        task = asyncio.create_task(self._package_job(job.job_id))
        self._package_tasks[job.job_id] = task

        def _cleanup(_t: asyncio.Task) -> None:
            if self._package_tasks.get(job.job_id) is _t:
                self._package_tasks.pop(job.job_id, None)

        task.add_done_callback(_cleanup)
        return task

    async def _package_job(self, job_id: str) -> None:
        """实际写 ZIP：包内两个 CSV，先写 .partial 再原子改名。"""
        job = self._jobs[job_id]
        lock = self._package_locks.setdefault(job_id, asyncio.Lock())
        async with lock:
            async with self._state_locks[job_id]:
                if job.package_status is PackageStatus.DONE and job.zip_ready():
                    # 已成功打包且文件在，保证作业终态为 SUCCEEDED（幂等）
                    job.status = JobStatus.SUCCEEDED
                    return
                if job.package_status is PackageStatus.DONE:
                    # 标记 DONE 但 ZIP 实际不在：降级重打
                    job.package_status = PackageStatus.PENDING
                    job.zip_path = None
                if job.status is JobStatus.FAILED and job.package_status is not PackageStatus.FAILED:
                    # 导出已整单失败（窗口到期/快照失效），没有可打包的 CSV
                    return
                csv_files = self._packable_csvs(job)
                if csv_files is None:
                    job.package_status = PackageStatus.FAILED
                    job.package_error = "两份 CSV 不齐备或已丢失，无法打包"
                    if job.status is not JobStatus.FAILED:
                        # 例如 CSV 被误删：明确标为打包失败
                        job.status = JobStatus.FAILED
                        job.fail_reason = f"打包失败：{job.package_error}"
                    else:
                        job.fail_reason = (
                            f"{job.fail_reason}；打包失败：{job.package_error}"
                        )
                    self._persist_job(job)
                    return
                job.status = JobStatus.PACKAGING
                job.package_status = PackageStatus.PACKAGING
                job.package_attempts += 1
                job.package_started_at = time.monotonic()
                job.package_error = None
                job.fail_reason = None
                self._persist_job(job)

            zip_path = self._zip_path(job)
            partial_path = zip_path + ".partial"
            try:
                if self._package_faults.get(job_id, 0) > 0:
                    self._package_faults[job_id] -= 1
                    # 写出半截坏包再失败，贴近"磁盘写到一半没空间"
                    with open(partial_path, "wb") as fp:
                        fp.write(b"PK\x03\x04 truncated")
                    raise OSError("simulated disk write failure (package fault injected)")
                # 同步写盘放到线程，避免大文件阻塞事件循环；
                # 数据库在线时其他作业的导表不受本单打包影响。
                await asyncio.to_thread(
                    self._zip_writer, partial_path, csv_files
                )
                # 写完整后才原子改名，避免下载到半截包
                os.replace(partial_path, zip_path)
            except BaseException as exc:
                # 包含 CancelledError：无论何种原因失败，都清掉坏包、保留 CSV
                self._remove_quietly(partial_path)
                self._remove_quietly(zip_path)
                async with self._state_locks[job_id]:
                    job.zip_path = None
                    job.package_status = PackageStatus.FAILED
                    job.package_error = f"{type(exc).__name__}: {exc}"
                    job.status = JobStatus.FAILED
                    job.fail_reason = f"ZIP 打包失败：{job.package_error}"
                    self._persist_job(job)
                if isinstance(exc, asyncio.CancelledError):
                    logger.warning("job %s 打包被取消（停机），坏包已清理", job_id)
                    raise
                logger.exception("job %s 打包 ZIP 失败", job_id)
                return

            async with self._state_locks[job_id]:
                job.zip_path = zip_path
                job.package_status = PackageStatus.DONE
                job.package_error = None
                job.status = JobStatus.SUCCEEDED
                job.fail_reason = None
                self._persist_job(job)
            logger.info("job %s ZIP 打包完成：%s", job_id, zip_path)

    @staticmethod
    def _write_zip(zip_path: str, csv_files: list[tuple[str, str]]) -> None:
        with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED) as zf:
            for src, arcname in csv_files:
                zf.write(src, arcname=arcname)

    def _packable_csvs(self, job: BackupJob) -> Optional[list[tuple[str, str]]]:
        """两份 CSV 都在磁盘上才返回打包清单，否则 None。"""
        if not job.all_tables_done():
            return None
        files: list[tuple[str, str]] = []
        for table in job.tables.values():
            if not table.csv_path or not os.path.exists(table.csv_path):
                return None
            files.append((table.csv_path, os.path.basename(table.csv_path)))
        return files

    def _zip_path(self, job: BackupJob) -> str:
        return os.path.join(self.backup_dir, job.job_id, f"backup_{job.job_id}.zip")

    async def _fail_job(self, job: BackupJob, reason: str) -> None:
        if job.status is JobStatus.FAILED:
            return
        job.fail(reason)
        await self._safe_release(job)
        self._persist_job(job)
        logger.error("job %s FAILED: %s", job.job_id, reason)

    async def _safe_release(self, job: BackupJob) -> None:
        if not job.snapshot_id:
            return
        try:
            await self.backend.release_snapshot(job.snapshot_id)
        except Exception:
            logger.exception("release snapshot failed for job %s", job.job_id)

    @staticmethod
    def _remove_quietly(path: str) -> None:
        try:
            os.remove(path)
        except FileNotFoundError:
            pass

    # ---------------- ZIP 门禁 ----------------

    def zip_path_if_ready(self, job_id: str) -> str:
        """仅当打包状态为 DONE 且 ZIP 存在时才返回路径，否则抛 PackageUnavailableError。"""
        job = self.get_job(job_id)
        if not job.all_tables_done():
            raise PackageUnavailableError("两份 CSV 未齐备，ZIP 暂不开放下载")
        if job.package_status is PackageStatus.PACKAGING or job.status is JobStatus.PACKAGING:
            raise PackageUnavailableError("ZIP 正在打包，稍后再试")
        if job.package_status is PackageStatus.FAILED:
            raise PackageUnavailableError(
                f"ZIP 打包失败：{job.package_error or job.fail_reason or '未知原因'}"
                "；可调用 POST /jobs/{job_id}/repackage 重打包"
            )
        if not job.zip_ready():
            raise PackageUnavailableError("ZIP 尚未打包完成")
        if not os.path.exists(job.zip_path):
            raise PackageUnavailableError("ZIP 文件丢失，可调用 repackage 重打包")
        return job.zip_path

    def repackage(self, job_id: str) -> BackupJob:
        """用已落盘的两份 CSV 重新打包 ZIP（不访问数据库）。

        受理后立即返回，实际写包在后台进行；若该作业已在打包，不重复启动，
        直接返回当前状态。CSV 不齐备/已丢失时抛 PackageUnavailableError。
        """
        job = self.get_job(job_id)
        if job.package_status is PackageStatus.DONE and job.zip_ready():
            # 已经打好且文件在：幂等，直接返回当前状态
            return job
        if job.package_status is PackageStatus.PACKAGING:
            # 正在打包：重复请求只返回当前状态
            return job
        running = self._package_tasks.get(job_id)
        if running is not None and not running.done():
            # 后台打包任务已在运行（即使状态尚未翻到 PACKAGING）
            return job
        if self._packable_csvs(job) is None:
            raise PackageUnavailableError(
                "两份 CSV 不齐备或已丢失，无法重打包（需先完成/补读导出）"
            )
        # 受理即返回：清掉上次失败原因，进入 PACKAGING，后台写包。
        # 注意这里故意不 await；打包任务本身在 _package_job 里持状态锁，
        # 由 package_status=PACKAGING 短路并发重复请求。
        job.zip_path = None
        job.package_status = PackageStatus.PENDING
        job.package_error = None
        job.status = JobStatus.PACKAGING
        job.fail_reason = None
        self._persist_job(job)
        logger.info("job %s 受理重打包请求（不依赖数据库）", job_id)
        self._start_package(job)
        return job
