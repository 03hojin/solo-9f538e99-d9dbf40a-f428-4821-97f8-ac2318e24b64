#!/bin/sh
# 等待数据库就绪后启动 API；但数据库长时间不可用时不阻塞启动 ——
# 这样在磁盘恢复可写后，即使 PostgreSQL 离线，也能用已落盘的 CSV 重打包。
set -e

python - <<'PY'
import os, time, sys
import psycopg

dsn = os.environ.get("PG_DSN", "")
deadline = time.time() + float(os.environ.get("DB_WAIT_SECONDS", "30"))
last_err = None
if dsn:
    while time.time() < deadline:
        try:
            with psycopg.connect(dsn, connect_timeout=3) as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT 1")
            print("database is ready", flush=True)
            sys.exit(0)
        except Exception as exc:  # pragma: no cover - 容器启动期容错
            last_err = exc
            time.sleep(1)
print(f"database not ready, starting API anyway (repackage still works): {last_err}",
      file=sys.stderr, flush=True)
PY

exec "$@"
