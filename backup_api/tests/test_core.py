"""核心逻辑离线自测（纯标准库，无需 Docker/PostgreSQL/第三方包）。

运行：python -m unittest tests.test_core -v
覆盖：
  1. 同快照并行导出成功 + ZIP 门禁
  2. 单表断线 -> 30s 窗口内补读成功，已 DONE 表不重读，CSV 沿用原快照
  3. 补读窗口到期 -> 整单 FAILED + 快照释放
  4. 快照失效 -> 补读被拒、整单 FAILED
  5. 备份期间业务写入 -> 快照数据一致（不包含新写入）
  6. 两表并行验证（时间窗重叠、快照 id 相同）
  7. 未齐备时 ZIP 下载被拒
  8. 重复重试幂等 / 未知表报错
"""
from __future__ import annotations

import asyncio
import os
import shutil
import sys
import tempfile
import time
import unittest
import zipfile

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.manager import BackupManager, SnapshotInvalidError, TableExportError  # noqa: E402
from app.models import JobStatus, TableStatus  # noqa: E402
from tests.fake_backend import FakeBackend  # noqa: E402

WINDOW = 30.0  # 与需求一致；到期测试用短窗口另建 manager


class BackupCase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.mkdtemp(prefix="backup-test-")

    def tearDown(self) -> None:
        shutil.rmtree(self.tmp, ignore_errors=True)

    def make_manager(self, backend: FakeBackend | None = None,
                     window: float = WINDOW, sweep: float = 0.05) -> BackupManager:
        return BackupManager(
            backend=backend or FakeBackend(),
            backup_dir=self.tmp,
            retry_window_seconds=window,
            sweep_interval=sweep,
        )


def async_test(coro):
    def wrapper(self):
        return asyncio.run(coro(self))
    return wrapper


class TestBackupFlow(BackupCase):

    @async_test
    async def test_01_happy_path_parallel_same_snapshot_and_zip(self):
        backend = FakeBackend(chunk_delay=0.02, chunks=8)
        mgr = self.make_manager(backend)
        await mgr.start()

        job = await mgr.create_job()
        # 等两表都完成
        await _wait_done(job, timeout=10)

        self.assertIs(job.status, JobStatus.SUCCEEDED)
        for t in job.tables.values():
            self.assertIs(t.status, TableStatus.DONE)
            self.assertTrue(os.path.exists(t.csv_path))

        # 两表必须复用同一快照
        snaps = {snap for snap, _, _ in backend.export_attempts}
        self.assertEqual(snaps, {job.snapshot_id})
        # 每表只导出一次
        for name in job.tables:
            self.assertEqual(backend.export_counts[(job.snapshot_id, name)], 1)

        # 并行性：两表首跑的导出时间区间必须重叠（不依赖墙钟绝对耗时）
        first_windows = {}
        for name, start, end in backend.export_windows:
            first_windows.setdefault(name, (start, end))
        o_start, o_end = first_windows["orders"]
        d_start, d_end = first_windows["details"]
        overlap = max(0.0, min(o_end, d_end) - max(o_start, d_start))
        self.assertGreater(
            overlap, 0.05,
            f"两表导出时间区间未重叠，疑似串行：orders=({o_start},{o_end}) details=({d_start},{d_end})",
        )

        # 快照已释放
        self.assertNotIn(job.snapshot_id, backend._holders)

        # ZIP 门禁：齐备后可下载，内容为两份 CSV
        path = mgr.zip_path_if_ready(job.job_id)
        with zipfile.ZipFile(path) as zf:
            self.assertEqual(sorted(zf.namelist()), ["details.csv", "orders.csv"])
            for name in zf.namelist():
                self.assertIn(b"id,data", zf.read(name)[:8])
        await mgr.stop()

    @async_test
    async def test_02_disconnect_then_retry_keeps_done_table_and_snapshot(self):
        backend = FakeBackend(chunk_delay=0.01, chunks=10)
        mgr = self.make_manager(backend)
        await mgr.start()

        # details 首跑断线，orders 正常
        job = await mgr.create_job(fail_tables=["details"])
        await _wait_table(job, "orders", TableStatus.DONE, timeout=10)
        await _wait_table(job, "details", TableStatus.FAILED, timeout=10)

        orders = job.tables["orders"]
        details = job.tables["details"]
        self.assertIs(orders.status, TableStatus.DONE)
        self.assertIs(details.status, TableStatus.FAILED)
        self.assertEqual(details.attempts, 1)
        self.assertIsNotNone(details.failed_at)
        # 残文件已清理
        self.assertFalse(os.path.exists(os.path.join(
            self.tmp, job.job_id, "details.csv.partial")))
        # 快照仍持有
        self.assertIn(job.snapshot_id, backend._holders)

        left = mgr.seconds_left_in_window(job, details)
        self.assertGreater(left, 29.0)

        # 窗口内补读 details
        await mgr.retry_table(job.job_id, "details")
        await _wait_done(job, timeout=10)
        self.assertIs(job.status, JobStatus.SUCCEEDED)

        # orders 没有被重读：导出次数仍为 1，CSV 路径不变
        self.assertEqual(backend.export_counts[(job.snapshot_id, "orders")], 1)
        self.assertEqual(backend.export_counts[(job.snapshot_id, "details")], 2)
        self.assertEqual(details.attempts, 2)
        # 补读沿用同一快照
        snaps = {snap for snap, _, _ in backend.export_attempts}
        self.assertEqual(snaps, {job.snapshot_id})

        # ZIP 开放
        self.assertTrue(os.path.exists(mgr.zip_path_if_ready(job.job_id)))
        await mgr.stop()

    @async_test
    async def test_03_retry_window_expiry_fails_job_and_releases_snapshot(self):
        backend = FakeBackend(chunk_delay=0.005)
        mgr = self.make_manager(backend, window=0.6, sweep=0.1)
        await mgr.start()

        job = await mgr.create_job(fail_tables=["details"])
        await _wait_table(job, "details", TableStatus.FAILED, timeout=10)
        self.assertIn(job.snapshot_id, backend._holders)

        # 不补读，等窗口到期被巡检置失败
        await asyncio.sleep(1.0)
        self.assertIs(job.status, JobStatus.FAILED)
        self.assertIn("补读窗口", job.fail_reason)
        # 快照已释放
        self.assertNotIn(job.snapshot_id, backend._holders)

        # 窗口到期后补读被拒
        with self.assertRaises(TimeoutError):
            await mgr.retry_table(job.job_id, "details")

        # ZIP 不开放
        with self.assertRaises(RuntimeError):
            mgr.zip_path_if_ready(job.job_id)
        await mgr.stop()

    @async_test
    async def test_04_snapshot_dead_retry_rejected_job_failed(self):
        backend = FakeBackend(chunk_delay=0.01)
        mgr = self.make_manager(backend)
        await mgr.start()

        job = await mgr.create_job(fail_tables=["details"])
        await _wait_table(job, "details", TableStatus.FAILED, timeout=10)

        # 模拟快照 holder 被终止
        await mgr.kill_snapshot(job.job_id)
        self.assertTrue(job.snapshot_dead)
        self.assertIs(job.status, JobStatus.FAILED)
        self.assertNotIn(job.snapshot_id, backend._holders)

        with self.assertRaises(SnapshotInvalidError):
            await mgr.retry_table(job.job_id, "details")
        await mgr.stop()

    @async_test
    async def test_05_concurrent_business_writes_not_visible_in_snapshot(self):
        backend = FakeBackend(chunk_delay=0.02, chunks=10)
        mgr = self.make_manager(backend)
        await mgr.start()

        job = await mgr.create_job()
        # 导出进行中持续模拟业务写入
        for _ in range(5):
            await asyncio.sleep(0.02)
            backend.business_write(orders=10, details=1000)

        await _wait_done(job, timeout=10)
        self.assertIs(job.status, JobStatus.SUCCEEDED)

        # CSV 行数仍是建单瞬间的版本（orders 2000 / details 200000）
        orders_rows = _count_data_rows(job.tables["orders"].csv_path)
        details_rows = _count_data_rows(job.tables["details"].csv_path)
        self.assertEqual(orders_rows, 2000)
        self.assertEqual(details_rows, 200_000)

        # 库里真实行数已经增长，证明写入照常发生
        self.assertEqual(backend.table_rows["orders"], 2000 + 50)
        self.assertEqual(backend.table_rows["details"], 200_000 + 5000)
        await mgr.stop()

    @async_test
    async def test_06_zip_blocked_until_both_csv_ready(self):
        backend = FakeBackend(chunk_delay=0.01)
        mgr = self.make_manager(backend)
        await mgr.start()

        job = await mgr.create_job(fail_tables=["details"])
        await _wait_table(job, "details", TableStatus.FAILED, timeout=10)

        # 只有 orders 一份 CSV -> 下载被拒
        with self.assertRaises(RuntimeError):
            mgr.zip_path_if_ready(job.job_id)
        self.assertIsNone(job.zip_path)

        await mgr.retry_table(job.job_id, "details")
        await _wait_done(job, timeout=10)
        # 齐备后自动打包
        self.assertIsNotNone(job.zip_path)
        self.assertTrue(os.path.exists(job.zip_path))
        await mgr.stop()

    @async_test
    async def test_07_retry_idempotent_and_validation(self):
        backend = FakeBackend(chunk_delay=0.005)
        mgr = self.make_manager(backend)
        await mgr.start()

        with self.assertRaises(ValueError):
            await mgr.create_job(fail_tables=["nope"])

        job = await mgr.create_job()
        await _wait_done(job, timeout=10)

        # 已 DONE 的表重试不重读，直接幂等返回
        await mgr.retry_table(job.job_id, "orders")
        self.assertEqual(backend.export_counts[(job.snapshot_id, "orders")], 1)

        # 未知作业 / 未知表
        with self.assertRaises(KeyError):
            mgr.get_job("nonexistent")
        await mgr.stop()

    @async_test
    async def test_08_repeated_disconnects_then_recover_within_window(self):
        backend = FakeBackend(chunk_delay=0.005, chunks=10)
        mgr = self.make_manager(backend)
        await mgr.start()

        job = await mgr.create_job(fail_tables=["details"])
        await _wait_table(job, "details", TableStatus.FAILED, timeout=10)

        # 第一次补读再断一次（轮询等待第二次尝试真正落地）
        await mgr.retry_table(job.job_id, "details", fail_again=True)
        await _wait_attempts(job, "details", attempts=2, timeout=10)
        self.assertIs(job.tables["details"].status, TableStatus.FAILED)
        self.assertEqual(job.tables["details"].attempts, 2)

        # 仍在同一 30s 窗口内（failed_at 以最近一次断线刷新判断由调用方控制；
        # 这里窗口从首次断线起算，快速重试不会过期）
        left = mgr.seconds_left_in_window(job, job.tables["details"])
        self.assertGreater(left, 25.0)

        # 第三次尝试成功
        await mgr.retry_table(job.job_id, "details")
        await _wait_done(job, timeout=10)
        self.assertIs(job.status, JobStatus.SUCCEEDED)
        self.assertEqual(backend.export_counts[(job.snapshot_id, "details")], 3)
        await mgr.stop()

    @async_test
    async def test_09_arm_disconnect_during_export(self):
        backend = FakeBackend(chunk_delay=0.02, chunks=12)
        mgr = self.make_manager(backend)
        await mgr.start()

        # 建单后、导出尚未结束时挂中断标记
        job = await mgr.create_job()
        await asyncio.sleep(0.03)
        mgr.arm_disconnect(job.job_id, "orders")
        await _wait_table(job, "orders", TableStatus.FAILED, timeout=10)
        self.assertEqual(job.tables["orders"].attempts, 1)

        await mgr.retry_table(job.job_id, "orders")
        await _wait_done(job, timeout=10)
        self.assertIs(job.status, JobStatus.SUCCEEDED)
        await mgr.stop()


class TestPackaging(BackupCase):
    """打包状态机、下载门禁、失败清理与重打包。"""

    def make_manager(self, backend=None, window: float = WINDOW, sweep: float = 0.05,
                     zip_writer=None) -> BackupManager:
        return BackupManager(
            backend=backend or FakeBackend(),
            backup_dir=self.tmp,
            retry_window_seconds=window,
            sweep_interval=sweep,
            zip_writer=zip_writer,
        )

    @async_test
    async def test_10_job_not_succeeded_while_zip_is_written(self):
        """ZIP 写盘期间作业必须是 PACKAGING，下载返回 409；写完后才 SUCCEEDED。"""
        backend = FakeBackend(chunk_delay=0.005, chunks=4)
        release = asyncio.Event()
        writing = asyncio.Event()

        def slow_writer(path, files):
            writing.set()
            # 在写包线程中同步等待，模拟"ZIP 写到一半"
            while not release.is_set():
                time.sleep(0.01)
            BackupManager._write_zip(path, files)

        mgr = self.make_manager(backend, zip_writer=slow_writer)
        await mgr.start()
        job = await mgr.create_job()

        await asyncio.wait_for(writing.wait(), timeout=10)
        self.assertIs(job.status, JobStatus.PACKAGING)
        self.assertFalse(job.zip_ready())
        with self.assertRaises(RuntimeError):
            mgr.zip_path_if_ready(job.job_id)
        # 下载门禁：有 CSV 但包没写完 -> 不可下载
        self.assertIsNone(job.zip_path)

        release.set()
        await _wait_done(job, timeout=10)
        self.assertIs(job.status, JobStatus.SUCCEEDED)
        self.assertIs(job.package_status.value, "DONE")
        path = mgr.zip_path_if_ready(job.job_id)
        with zipfile.ZipFile(path) as zf:
            self.assertEqual(sorted(zf.namelist()), ["details.csv", "orders.csv"])
        await mgr.stop()

    @async_test
    async def test_11_snapshot_released_before_packaging(self):
        """两份 CSV 落盘后立刻释放快照，打包阶段不再持有 holder。"""
        backend = FakeBackend(chunk_delay=0.005, chunks=4)
        write_started = asyncio.Event()
        release = asyncio.Event()

        def slow_writer(path, files):
            write_started.set()
            while not release.is_set():
                time.sleep(0.01)
            BackupManager._write_zip(path, files)

        mgr = self.make_manager(backend, zip_writer=slow_writer)
        await mgr.start()
        job = await mgr.create_job()
        await asyncio.wait_for(write_started.wait(), timeout=10)

        # 打包进行中：快照已经释放
        self.assertIs(job.status, JobStatus.PACKAGING)
        self.assertNotIn(job.snapshot_id, backend._holders)

        release.set()
        await _wait_done(job, timeout=10)
        self.assertIs(job.status, JobStatus.SUCCEEDED)
        await mgr.stop()

    @async_test
    async def test_12_package_failure_cleans_bad_zip_keeps_csv_and_reports_reason(self):
        """打包失败：删除坏包、保留 CSV、作业 FAILED 且查询能看到失败原因。"""
        backend = FakeBackend(chunk_delay=0.005, chunks=4)

        def broken_writer(path, files):
            # 写出半截坏包后抛错，模拟磁盘写满
            with open(path, "wb") as fp:
                fp.write(b"PK\x03\x04 truncated")
            raise OSError("No space left on device")

        mgr = self.make_manager(backend, zip_writer=broken_writer)
        await mgr.start()
        job = await mgr.create_job()

        await _wait_failed(job, timeout=10)
        self.assertIs(job.status, JobStatus.FAILED)
        self.assertIn("No space left on device", job.fail_reason)
        self.assertIn("No space left on device", job.package_error)
        self.assertEqual(job.package_status.value, "FAILED")

        job_dir = os.path.join(self.tmp, job.job_id)
        # 坏包（.zip 与 .zip.partial）都被清理
        self.assertFalse(os.path.exists(os.path.join(job_dir, f"backup_{job.job_id}.zip")))
        self.assertFalse(os.path.exists(os.path.join(job_dir, f"backup_{job.job_id}.zip.partial")))
        # 两份 CSV 保留
        for name in ("orders", "details"):
            self.assertTrue(os.path.exists(os.path.join(job_dir, f"{name}.csv")))
        # 下载 409
        with self.assertRaises(RuntimeError):
            mgr.zip_path_if_ready(job.job_id)
        await mgr.stop()

    @async_test
    async def test_13_repackage_with_csv_after_failure_no_db_needed(self):
        """打包失败后，仅使用落盘 CSV 重打包成功；期间不访问后端快照。"""
        backend = FakeBackend(chunk_delay=0.005, chunks=4)
        fail_first = {"n": 1}

        def flaky_writer(path, files):
            if fail_first["n"] > 0:
                fail_first["n"] -= 1
                with open(path, "wb") as fp:
                    fp.write(b"PK broken")
                raise OSError("disk full")
            BackupManager._write_zip(path, files)

        mgr = self.make_manager(backend, zip_writer=flaky_writer)
        await mgr.start()
        job = await mgr.create_job()
        await _wait_failed(job, timeout=10)
        self.assertIs(job.status, JobStatus.FAILED)

        # 记录所有后端调用；重打包不应再碰数据库
        calls = []
        orig_alive = backend.snapshot_alive
        orig_release = backend.release_snapshot
        orig_acquire = backend.acquire_snapshot

        async def spy_alive(j):
            calls.append("snapshot_alive")
            return await orig_alive(j)

        async def spy_release(s):
            calls.append("release_snapshot")
            return await orig_release(s)

        async def spy_acquire():
            calls.append("acquire_snapshot")
            return await orig_acquire()

        backend.snapshot_alive = spy_alive
        backend.release_snapshot = spy_release
        backend.acquire_snapshot = spy_acquire

        job2 = mgr.repackage(job.job_id)
        self.assertIs(job2, job)
        self.assertIs(job.status, JobStatus.PACKAGING)
        await _wait_done(job, timeout=10)
        self.assertIs(job.status, JobStatus.SUCCEEDED)
        self.assertEqual(job.package_status.value, "DONE")
        self.assertEqual(calls, [], "重打包不应访问数据库/快照")
        with zipfile.ZipFile(mgr.zip_path_if_ready(job.job_id)) as zf:
            self.assertEqual(sorted(zf.namelist()), ["details.csv", "orders.csv"])
        await mgr.stop()

    @async_test
    async def test_14_repackage_when_already_packaging_returns_status_without_new_write(self):
        """正在打包时重复调用 repackage：只返回当前状态，不重复启动打包。"""
        backend = FakeBackend(chunk_delay=0.005, chunks=4)
        write_started = asyncio.Event()
        release = asyncio.Event()
        write_count = {"n": 0}

        def slow_writer(path, files):
            write_count["n"] += 1
            write_started.set()
            while not release.is_set():
                time.sleep(0.01)
            BackupManager._write_zip(path, files)

        mgr = self.make_manager(backend, zip_writer=slow_writer)
        await mgr.start()
        job = await mgr.create_job()
        await asyncio.wait_for(write_started.wait(), timeout=10)

        # 打包进行中并发 20 次重打包请求，全部立即返回当前状态
        try:
            results = [mgr.repackage(job.job_id) for _ in range(20)]
            for r in results:
                self.assertIs(r, job)
            self.assertIs(job.status, JobStatus.PACKAGING)
            # 没有多余的写包任务启动
            self.assertEqual(write_count["n"], 1)
        finally:
            release.set()

        await _wait_done(job, timeout=10)
        self.assertIs(job.status, JobStatus.SUCCEEDED)
        self.assertEqual(write_count["n"], 1)
        self.assertEqual(job.package_attempts, 1)
        await mgr.stop()

    @async_test
    async def test_15_repackage_rejected_when_csv_missing(self):
        """CSV 不齐备时重打包返回错误，不会产生坏包。"""
        backend = FakeBackend(chunk_delay=0.005)
        mgr = self.make_manager(backend)
        await mgr.start()
        job = await mgr.create_job(fail_tables=["details"])
        await _wait_table(job, "details", TableStatus.FAILED, timeout=10)

        with self.assertRaises(RuntimeError):
            mgr.repackage(job.job_id)
        # 仍在补读窗口内，作业未被重打包改变
        self.assertIs(job.status, JobStatus.RUNNING)
        with self.assertRaises(RuntimeError):
            mgr.zip_path_if_ready(job.job_id)
        await mgr.stop()

    @async_test
    async def test_16_zip_written_after_csv_rename_contains_final_data(self):
        """ZIP 写完整后作业才 SUCCEEDED，且包内数据等于两份最终 CSV。"""
        backend = FakeBackend(chunk_delay=0.005, chunks=6)
        mgr = self.make_manager(backend)
        await mgr.start()
        job = await mgr.create_job()
        await _wait_done(job, timeout=10)
        self.assertIs(job.status, JobStatus.SUCCEEDED)
        for name in ("orders", "details"):
            self.assertFalse(os.path.exists(
                os.path.join(self.tmp, job.job_id, f"{name}.csv.partial")))
        with zipfile.ZipFile(mgr.zip_path_if_ready(job.job_id)) as zf:
            for name in ("orders", "details"):
                with open(os.path.join(self.tmp, job.job_id, f"{name}.csv"), "rb") as fp:
                    self.assertEqual(zf.read(f"{name}.csv"), fp.read())
        await mgr.stop()

    @async_test
    async def test_17_repackage_after_restart_with_postgres_offline(self):
        """API 重启（作业元数据从磁盘恢复）且数据库不可用，仍能用 CSV 重打包。"""
        backend = FakeBackend(chunk_delay=0.005, chunks=4)

        def broken_writer(path, files):
            with open(path, "wb") as fp:
                fp.write(b"PK broken")
            raise OSError("Read-only file system")

        mgr = self.make_manager(backend, zip_writer=broken_writer)
        await mgr.start()
        job = await mgr.create_job()
        await _wait_failed(job, timeout=10)
        await mgr.stop()

        # 模拟 API 重启 + 数据库离线：新 manager 用任何调用都抛错的后端
        class OfflineBackend:
            async def acquire_snapshot(self):
                raise ConnectionError("postgres offline")

            async def release_snapshot(self, snapshot_id):
                raise ConnectionError("postgres offline")

            async def snapshot_alive(self, job):
                raise ConnectionError("postgres offline")

            async def export_table(self, *args, **kwargs):
                raise ConnectionError("postgres offline")

        mgr2 = self.make_manager(OfflineBackend())
        await mgr2.start()
        # 作业元数据从磁盘恢复
        restored = mgr2.get_job(job.job_id)
        self.assertIs(restored.status, JobStatus.FAILED)
        # 磁盘恢复可写：repack 成功
        mgr2.repackage(job.job_id)
        await _wait_done(restored, timeout=10)
        self.assertIs(restored.status, JobStatus.SUCCEEDED)
        with zipfile.ZipFile(mgr2.zip_path_if_ready(job.job_id)) as zf:
            self.assertEqual(sorted(zf.namelist()), ["details.csv", "orders.csv"])
        await mgr2.stop()

    @async_test
    async def test_18_zip_lost_after_restart_can_be_rebuilt_from_csv(self):
        """重启后 ZIP 丢失（打包态 DONE 但文件不在）应降级为可重打包，而非谎报成功。"""
        backend = FakeBackend(chunk_delay=0.005, chunks=4)
        mgr = self.make_manager(backend)
        await mgr.start()
        job = await mgr.create_job()
        await _wait_done(job, timeout=10)
        zip_path = mgr.zip_path_if_ready(job.job_id)
        await mgr.stop()

        os.remove(zip_path)  # 模拟 ZIP 被清理/丢失，CSV 仍在

        mgr2 = self.make_manager(FakeBackend())
        await mgr2.start()
        restored = mgr2.get_job(job.job_id)
        self.assertIs(restored.status, JobStatus.FAILED)
        self.assertFalse(restored.zip_ready())
        with self.assertRaises(RuntimeError):
            mgr2.zip_path_if_ready(job.job_id)

        mgr2.repackage(job.job_id)
        await _wait_done(restored, timeout=10)
        with zipfile.ZipFile(mgr2.zip_path_if_ready(job.job_id)) as zf:
            self.assertEqual(sorted(zf.namelist()), ["details.csv", "orders.csv"])
        await mgr2.stop()

    @async_test
    async def test_19_metadata_lost_recovered_from_csv_still_repackable(self):
        """job.json 丢失但两份 CSV 在：按目录恢复为可重打包作业，仍能重建 ZIP。"""
        backend = FakeBackend(chunk_delay=0.005, chunks=4)

        def broken_writer(path, files):
            with open(path, "wb") as fp:
                fp.write(b"PK broken")
            raise OSError("disk full")

        mgr = self.make_manager(backend, zip_writer=broken_writer)
        await mgr.start()
        job = await mgr.create_job()
        await _wait_failed(job, timeout=10)
        await mgr.stop()

        os.remove(os.path.join(self.tmp, job.job_id, "job.json"))

        mgr2 = self.make_manager(FakeBackend())
        await mgr2.start()
        restored = mgr2.get_job(job.job_id)
        self.assertIs(restored.status, JobStatus.FAILED)
        self.assertIn("缺少作业元数据", restored.fail_reason)
        mgr2.repackage(job.job_id)
        await _wait_done(restored, timeout=10)
        with zipfile.ZipFile(mgr2.zip_path_if_ready(job.job_id)) as zf:
            self.assertEqual(sorted(zf.namelist()), ["details.csv", "orders.csv"])
        await mgr2.stop()


# ---------------- 辅助函数 ----------------

async def _wait_failed(job, timeout: float) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if job.status is JobStatus.FAILED:
            return
        await asyncio.sleep(0.02)
    raise AssertionError(f"job 未在 {timeout}s 内失败，状态 {job.status.value}")

async def _wait_table(job, name: str, status: TableStatus, timeout: float) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if job.tables[name].status is status:
            return
        await asyncio.sleep(0.02)
    raise AssertionError(
        f"table {name} 未在 {timeout}s 内到达 {status}，"
        f"实际 {job.tables[name].status.value} err={job.tables[name].last_error}"
    )


async def _wait_attempts(job, name: str, attempts: int, timeout: float) -> None:
    """等待某张表累计尝试次数到达指定值（用于"补读再次断线"场景的可靠等待）。"""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if job.tables[name].attempts >= attempts:
            return
        await asyncio.sleep(0.02)
    raise AssertionError(
        f"table {name} attempts 未在 {timeout}s 内到达 {attempts}，"
        f"实际 {job.tables[name].attempts}"
    )


async def _wait_done(job, timeout: float) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if job.status in (JobStatus.SUCCEEDED, JobStatus.FAILED):
            if job.status is JobStatus.FAILED:
                raise AssertionError(f"job 意外失败：{job.fail_reason}")
            return
        await asyncio.sleep(0.02)
    raise AssertionError(f"job 未在 {timeout}s 内结束，状态 {job.status.value}")


def _count_data_rows(path: str) -> int:
    with open(path, "rb") as fp:
        lines = fp.read().splitlines()
    # 首行 header
    assert lines[0] == b"id,data"
    return len(lines) - 1


if __name__ == "__main__":
    unittest.main(verbosity=2)
