"""备份任务与表级状态模型（纯标准库，可离线测试）。

状态机：
  作业 job：RUNNING -> PACKAGING -> SUCCEEDED
                     \-> FAILED（窗口到期/快照失效）
          PACKAGING -> FAILED（打包失败，CSV 保留，可重打包）
          FAILED(打包) -> PACKAGING（重打包，不依赖数据库）
  表 table：PENDING -> EXPORTING -> DONE
                     \-> FAILED（断线）-> EXPORTING（补读）-> DONE
                                       \-> FAILED（窗口到期/快照失效，整单失败）

打包状态：PENDING -> PACKAGING -> DONE / FAILED
  只有打包 DONE 且 ZIP 原子落盘后，作业才进入 SUCCEEDED 并开放下载。
"""
from __future__ import annotations

import os
import time
import uuid
from dataclasses import dataclass, field
from enum import Enum
from typing import Optional


class JobStatus(str, Enum):
    RUNNING = "RUNNING"          # 还有表未导出，或处于补读窗口
    PACKAGING = "PACKAGING"      # 两份 CSV 已齐备，正在打包 ZIP，尚未开放下载
    SUCCEEDED = "SUCCEEDED"      # ZIP 已完整落盘（或无需压缩），可下载
    FAILED = "FAILED"            # 窗口到期 / 快照失效 / 打包失败


class PackageStatus(str, Enum):
    PENDING = "PENDING"          # 尚未开始（CSV 未齐备）
    PACKAGING = "PACKAGING"      # 正在写 ZIP
    DONE = "DONE"                # ZIP 完整落盘，可下载
    FAILED = "FAILED"            # 打包失败：坏包已清理，CSV 保留，可重打包


class TableStatus(str, Enum):
    PENDING = "PENDING"
    EXPORTING = "EXPORTING"
    DONE = "DONE"
    FAILED = "FAILED"


# 备份固定导出的两张表（逻辑名 -> 物理表名）
EXPORT_TABLES = {
    "orders": "publish_orders",
    "details": "publish_order_details",
}


@dataclass
class TableState:
    name: str                       # 逻辑名 orders / details
    table_name: str                 # 物理表名
    status: TableStatus = TableStatus.PENDING
    csv_path: Optional[str] = None  # 落盘成功后的最终 CSV 路径
    rows_exported: int = 0
    bytes_exported: int = 0
    attempts: int = 0               # 含首次导出在内的尝试次数
    last_error: Optional[str] = None
    # 最近一次断线时间；None 表示当前没有未恢复的断线
    failed_at: Optional[float] = None

    def mark_exporting(self) -> None:
        self.attempts += 1
        self.status = TableStatus.EXPORTING
        self.last_error = None

    def mark_done(self, csv_path: str, rows: int, size: int) -> None:
        self.status = TableStatus.DONE
        self.csv_path = csv_path
        self.rows_exported = rows
        self.bytes_exported = size
        self.failed_at = None
        self.last_error = None

    def mark_failed(self, error: str, now: float) -> None:
        self.status = TableStatus.FAILED
        self.last_error = error
        self.failed_at = now

    def is_done(self) -> bool:
        return self.status is TableStatus.DONE


@dataclass
class BackupJob:
    job_id: str = field(default_factory=lambda: uuid.uuid4().hex[:12])
    status: JobStatus = JobStatus.RUNNING
    snapshot_id: Optional[str] = None
    snapshot_holder_pid: Optional[int] = None
    created_at: float = field(default_factory=time.monotonic)
    tables: dict[str, TableState] = field(default_factory=dict)
    zip_path: Optional[str] = None
    fail_reason: Optional[str] = None
    # 快照是否已确认失效（holder 连接断开 / PG 报错）
    snapshot_dead: bool = False
    # 打包状态机：CSV 齐备后进入 PACKAGING，ZIP 完整落盘才 DONE
    package_status: PackageStatus = PackageStatus.PENDING
    package_error: Optional[str] = None
    package_attempts: int = 0
    package_started_at: Optional[float] = None

    @staticmethod
    def new() -> "BackupJob":
        job = BackupJob()
        job.tables = {
            logical: TableState(name=logical, table_name=physical)
            for logical, physical in EXPORT_TABLES.items()
        }
        return job

    def all_tables_done(self) -> bool:
        return all(t.is_done() for t in self.tables.values())

    def failed_tables(self) -> list[TableState]:
        return [t for t in self.tables.values() if t.status is TableStatus.FAILED]

    def fail(self, reason: str) -> None:
        self.status = JobStatus.FAILED
        self.fail_reason = reason

    def zip_ready(self) -> bool:
        """打包完成且 ZIP 文件仍在磁盘上，才允许下载。"""
        return (
            self.package_status is PackageStatus.DONE
            and self.zip_path is not None
            and os.path.exists(self.zip_path)
        )

    def to_dict(self) -> dict:
        return {
            "job_id": self.job_id,
            "status": self.status.value,
            "snapshot_id": self.snapshot_id,
            "snapshot_holder_pid": self.snapshot_holder_pid,
            "snapshot_dead": self.snapshot_dead,
            "fail_reason": self.fail_reason,
            "zip_available": self.zip_ready(),
            "zip_path": self.zip_path,
            "package": {
                "status": self.package_status.value,
                "attempts": self.package_attempts,
                "error": self.package_error,
                "started_at": self.package_started_at,
            },
            "tables": {
                name: {
                    "table": t.table_name,
                    "status": t.status.value,
                    "csv_path": t.csv_path,
                    "rows_exported": t.rows_exported,
                    "bytes_exported": t.bytes_exported,
                    "attempts": t.attempts,
                    "last_error": t.last_error,
                    "failed_at_wall": t.failed_at,
                }
                for name, t in self.tables.items()
            },
        }

    # ---------------- 元数据持久化（供重启后离线重打包） ----------------

    def to_meta(self) -> dict:
        """仅保存与磁盘文件无关的作业元数据（CSV 路径按作业目录相对名）。"""
        return {
            "job_id": self.job_id,
            "status": self.status.value,
            "fail_reason": self.fail_reason,
            "snapshot_dead": self.snapshot_dead,
            "zip_path": os.path.basename(self.zip_path) if self.zip_path else None,
            "package_status": self.package_status.value,
            "package_error": self.package_error,
            "package_attempts": self.package_attempts,
            "tables": {
                name: {
                    "status": t.status.value,
                    "csv_path": os.path.basename(t.csv_path) if t.csv_path else None,
                    "rows_exported": t.rows_exported,
                    "bytes_exported": t.bytes_exported,
                    "attempts": t.attempts,
                    "last_error": t.last_error,
                }
                for name, t in self.tables.items()
            },
        }

    @staticmethod
    def from_meta(meta: dict, job_dir: str) -> "BackupJob":
        job = BackupJob.new()
        job.job_id = meta["job_id"]
        job.snapshot_dead = True  # 重启后原快照必然已释放
        job.fail_reason = meta.get("fail_reason")
        for name, tmeta in meta.get("tables", {}).items():
            table = job.tables.get(name)
            if table is None:
                continue
            try:
                table.status = TableStatus(tmeta["status"])
            except (KeyError, ValueError):
                table.status = TableStatus.FAILED
            csv_name = tmeta.get("csv_path")
            if csv_name:
                path = os.path.join(job_dir, csv_name)
                # CSV 已丢失则视为不可打包
                table.csv_path = path if os.path.exists(path) else None
                if table.csv_path is None and table.status is TableStatus.DONE:
                    table.status = TableStatus.FAILED
                    table.last_error = "CSV 文件丢失"
            table.rows_exported = tmeta.get("rows_exported", 0)
            table.bytes_exported = tmeta.get("bytes_exported", 0)
            table.attempts = tmeta.get("attempts", 0)
            table.last_error = tmeta.get("last_error", table.last_error)
        try:
            job.package_status = PackageStatus(meta.get("package_status", "PENDING"))
        except ValueError:
            job.package_status = PackageStatus.PENDING
        job.package_error = meta.get("package_error")
        job.package_attempts = meta.get("package_attempts", 0)
        zip_name = meta.get("zip_path")
        job.zip_path = (
            os.path.join(job_dir, zip_name)
            if zip_name and os.path.exists(os.path.join(job_dir, zip_name))
            else None
        )
        try:
            job.status = JobStatus(meta["status"])
        except (KeyError, ValueError):
            job.status = JobStatus.FAILED
        # 重启后不可能还有进程内任务：进行中的作业一律落为可重打包的 FAILED
        if job.status in (JobStatus.RUNNING, JobStatus.PACKAGING):
            job.status = JobStatus.FAILED
            reason = "API 重启导致导出/打包中断"
            job.fail_reason = (
                f"{job.fail_reason}；{reason}" if job.fail_reason else reason
            )
            if job.package_status is PackageStatus.PACKAGING:
                job.package_status = PackageStatus.FAILED
                job.package_error = "API 重启导致打包中断"
        if job.package_status is PackageStatus.DONE and job.zip_path is None:
            # 包丢了：降级为可重打包
            job.package_status = PackageStatus.FAILED
            job.package_error = "ZIP 文件丢失"
            job.status = JobStatus.FAILED
        return job
