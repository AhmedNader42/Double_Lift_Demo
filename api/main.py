"""
double-lift-demo  —  real-time availability API

Two background workers continuously refresh Oracle tables:
  • drop_recreate_worker      : DROP DROP_MAIN → RENAME DROP_TEMP → DROP_MAIN  (gap = unavailability)
  • exchange_partition_worker : ALTER TABLE EXCH_MAIN EXCHANGE PARTITION  (atomic, no gap)

A third worker fires SELECT queries against both at a fixed rate and counts hits/misses.

Endpoints
---------
POST /start          kick off the simulation (optional query params: rate_per_sec, rebuild_rows)
POST /stop           stop all workers, freeze stats
GET  /stats          live counters + uptime percentages
GET  /health         Oracle reachability check
"""

import logging
import threading
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Optional

import oracledb
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import HTMLResponse
from pathlib import Path

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------

ORACLE_DSN  = "oracle-xe:1521/XEPDB1"
ORACLE_USER = "DecisionDB"
ORACLE_PASS = "123"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(threadName)s] %(levelname)s: %(message)s",
)
log = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Shared simulation state
# ---------------------------------------------------------------------------

@dataclass
class SimState:
    running: bool            = False
    start_time: Optional[float] = None
    stop_time:  Optional[float] = None

    rate_per_sec: Optional[float] = None
    rebuild_rows: Optional[int]   = None

    drop_main_ok:   int = 0
    drop_main_fail: int = 0
    exch_main_ok:   int = 0
    exch_main_fail: int = 0

    drop_main_cycles: int = 0   # completed drop/recreate cycles
    exch_main_cycles: int = 0   # completed exchange cycles

    lock: threading.Lock = field(default_factory=threading.Lock)

    def reset(self, rate_per_sec: float, rebuild_rows: int):
        with self.lock:
            self.running          = True
            self.start_time       = time.time()
            self.stop_time        = None
            self.rate_per_sec     = rate_per_sec
            self.rebuild_rows     = rebuild_rows
            self.drop_main_ok     = 0
            self.drop_main_fail   = 0
            self.exch_main_ok     = 0
            self.exch_main_fail   = 0
            self.drop_main_cycles = 0
            self.exch_main_cycles = 0

    def snapshot(self) -> dict:
        with self.lock:
            elapsed = (
                (self.stop_time or time.time()) - self.start_time
                if self.start_time else 0
            )
            drop_main_total = self.drop_main_ok + self.drop_main_fail
            exch_main_total = self.exch_main_ok + self.exch_main_fail

            return {
                "running":      self.running,
                "elapsed_sec":  round(elapsed, 1),
                "rate_per_sec": self.rate_per_sec,
                "rebuild_rows": self.rebuild_rows,
                "drop_main": {
                    "strategy":   "drop / recreate",
                    "ok":         self.drop_main_ok,
                    "fail":       self.drop_main_fail,
                    "total":      drop_main_total,
                    "uptime_pct": round(100 * self.drop_main_ok / drop_main_total, 2) if drop_main_total else None,
                    "cycles":     self.drop_main_cycles,
                },
                "exch_main": {
                    "strategy":   "exchange partition",
                    "ok":         self.exch_main_ok,
                    "fail":       self.exch_main_fail,
                    "total":      exch_main_total,
                    "uptime_pct": round(100 * self.exch_main_ok / exch_main_total, 2) if exch_main_total else None,
                    "cycles":     self.exch_main_cycles,
                },
            }


STATE = SimState()
STOP_EVENT = threading.Event()
_THREADS: list[threading.Thread] = []

# Set by each worker once its table is confirmed ready; samplers wait on both
# before counting any queries, eliminating startup-window artifacts.
DROP_MAIN_READY = threading.Event()
EXCH_MAIN_READY = threading.Event()


# ---------------------------------------------------------------------------
# Oracle helpers
# ---------------------------------------------------------------------------

def get_conn() -> oracledb.Connection:
    return oracledb.connect(user=ORACLE_USER, password=ORACLE_PASS, dsn=ORACLE_DSN)


def _safe_exec(cur, sql: str, ignore_codes: set[int]):
    """Execute SQL, silently swallow ORA- codes in ignore_codes."""
    try:
        cur.execute(sql)
    except oracledb.DatabaseError as e:
        (err,) = e.args
        if err.code not in ignore_codes:
            raise


def _build_staging_table(cur, conn, table: str, index_name: str, rebuild_rows: int):
    """Create and populate a fresh staging table + index, dropping any leftovers first."""
    _safe_exec(cur, f"DROP TABLE {table} PURGE", {942})
    _safe_exec(cur, f"DROP INDEX {index_name}",   {1418})

    cur.execute(f"""
        CREATE TABLE {table} (
            id         NUMBER,
            name       VARCHAR2(100),
            department VARCHAR2(50),
            status     VARCHAR2(10)
        )
    """)
    cur.execute(f"""
        INSERT /*+ APPEND */ INTO {table}
        SELECT ROWNUM,
               DBMS_RANDOM.STRING('A', 10),
               CASE MOD(ROWNUM,3)
                   WHEN 0 THEN 'HR'
                   WHEN 1 THEN 'IT'
                   ELSE 'Finance'
               END,
               CASE WHEN ROWNUM = {rebuild_rows} THEN 'READY' ELSE NULL END
        FROM dual CONNECT BY LEVEL <= {rebuild_rows}
    """)
    conn.commit()
    cur.execute(f"CREATE INDEX {index_name} ON {table}(department)")


# ---------------------------------------------------------------------------
# Worker: drop / recreate  (drop_main)
# ---------------------------------------------------------------------------

def drop_recreate_worker(stop_event: threading.Event, rebuild_rows: int):
    """
    Continuously refreshes DROP_MAIN via DROP + RENAME.

    Timeline per cycle
    ------------------
    [build DROP_TEMP + index]      ← DROP_MAIN still live, queries succeed
    [DROP DROP_MAIN PURGE]         ← UNAVAILABILITY STARTS
    [RENAME DROP_TEMP → DROP_MAIN] ← UNAVAILABILITY ENDS
    """
    log.info("drop_recreate_worker started")
    # DROP_MAIN always exists from create_schema.sql — signal ready immediately.
    DROP_MAIN_READY.set()

    while not stop_event.is_set():
        try:
            conn = get_conn()
            conn.autocommit = True
            cur = conn.cursor()

            _build_staging_table(cur, conn, "DROP_TEMP", "idx_drop_temp_dept", rebuild_rows)

            # --- UNAVAILABILITY WINDOW ---
            _safe_exec(cur, "DROP TABLE DROP_MAIN PURGE", {942})
            cur.execute("RENAME DROP_TEMP TO DROP_MAIN")
            _safe_exec(cur, "ALTER INDEX idx_drop_temp_dept RENAME TO idx_drop_main_dept", {4043})
            # --- END UNAVAILABILITY WINDOW ---

            with STATE.lock:
                STATE.drop_main_cycles += 1
            log.info(f"DROP_MAIN cycle {STATE.drop_main_cycles} complete")

            cur.close()
            conn.close()

        except Exception as e:
            log.error(f"drop_recreate_worker error: {e}")
            time.sleep(2)

        stop_event.wait(timeout=0.5)

    log.info("drop_recreate_worker stopped")


# ---------------------------------------------------------------------------
# Worker: exchange partition  (exch_main)
# ---------------------------------------------------------------------------

def exchange_partition_worker(stop_event: threading.Event, rebuild_rows: int):
    """
    Continuously refreshes EXCH_MAIN via EXCHANGE PARTITION.

    EXCH_MAIN is NEVER absent — the exchange is a single dictionary operation.
    """
    log.info("exchange_partition_worker started")
    # EXCH_MAIN exists from create_schema.sql — signal ready immediately.
    EXCH_MAIN_READY.set()

    while not stop_event.is_set():
        try:
            conn = get_conn()
            conn.autocommit = True
            cur = conn.cursor()

            _build_staging_table(cur, conn, "EXCH_TEMP", "idx_exch_temp_dept", rebuild_rows)

            # Atomic swap — EXCH_MAIN never disappears. INCLUDING INDEXES requires
            # the non-partitioned index on EXCH_TEMP to match the LOCAL index on EXCH_MAIN.
            cur.execute("""
                ALTER TABLE EXCH_MAIN
                EXCHANGE PARTITION p_all
                WITH TABLE EXCH_TEMP
                INCLUDING INDEXES
                WITHOUT VALIDATION
            """)

            with STATE.lock:
                STATE.exch_main_cycles += 1
            log.info(f"EXCH_MAIN cycle {STATE.exch_main_cycles} complete")

            cur.close()
            conn.close()

        except Exception as e:
            log.error(f"exchange_partition_worker error: {e}")
            time.sleep(2)

        stop_event.wait(timeout=0.5)

    log.info("exchange_partition_worker stopped")


# ---------------------------------------------------------------------------
# Worker: query sampler
# ---------------------------------------------------------------------------

# ORA error codes that mean the connection itself is dead and must be replaced.
# ORA-00942 (table does not exist) is a statement error — the connection is fine.
_CONNECTION_DEAD_CODES = {
    3113,   # ORA-03113: end-of-file on communication channel
    3114,   # ORA-03114: not connected to ORACLE
    1012,   # ORA-01012: not logged on
    12541,  # ORA-12541: TNS:no listener
    12543,  # ORA-12543: TNS:destination host unreachable
}


def _is_dead_connection(exc: Exception) -> bool:
    """Return True only for connection-level Oracle errors, not statement errors."""
    if isinstance(exc, oracledb.DatabaseError):
        (err,) = exc.args
        return err.code in _CONNECTION_DEAD_CODES
    return False


def _single_table_sampler(
    stop_event: threading.Event,
    table: str,
    interval: float,
    ok_attr: str,
    fail_attr: str,
    worker_id: int,
):
    """
    One thread firing SELECT queries against a single table at `interval` seconds.

    Correctness guarantees
    ----------------------
    1. Each thread has its own dedicated Oracle connection — drop_main and exch_main
       threads never share a connection, so a failure on one table cannot affect the other.

    2. We distinguish statement errors (ORA-00942: table does not exist, which is
       what drop_main produces during its DROP window) from connection-level errors.
       Only genuine connection failures trigger a reconnect; statement errors are
       counted as failures and the loop continues immediately on the same connection.

    3. next_tick is re-anchored after a slow query rather than letting the thread
       try to catch up with a burst, which would inflate the measured fail rate.
    """
    # Block until both tables are confirmed ready before counting any queries.
    while not stop_event.is_set() and not (DROP_MAIN_READY.is_set() and EXCH_MAIN_READY.is_set()):
        time.sleep(0.1)
    if stop_event.is_set():
        return

    conn = None
    while not stop_event.is_set():
        try:
            conn = get_conn()
            break
        except Exception as e:
            log.warning(f"sampler[{table}/{worker_id}]: waiting for Oracle — {e}")
            time.sleep(3)

    if conn is None:
        return

    next_tick = time.time()
    while not stop_event.is_set():
        query_start = time.time()

        try:
            cur = conn.cursor()
            cur.execute(f"SELECT status FROM {table} WHERE status = 'READY'")
            row = cur.fetchone()
            cur.close()
            if row is None:
                raise RuntimeError(f"no READY row in {table}")
            with STATE.lock:
                setattr(STATE, ok_attr, getattr(STATE, ok_attr) + 1)

        except Exception as e:
            with STATE.lock:
                setattr(STATE, fail_attr, getattr(STATE, fail_attr) + 1)
            log.debug(f"sampler[{table}/{worker_id}] fail: {e}")

            # Only reconnect for genuine connection failures, not statement errors.
            # Reconnecting on ORA-00942 would add latency that could make drop_main's
            # unavailability window appear longer than it actually is.
            if _is_dead_connection(e):
                log.warning(f"sampler[{table}/{worker_id}]: dead connection, reconnecting")
                try:
                    conn.close()
                except Exception:
                    pass
                conn = None
                while not stop_event.is_set():
                    try:
                        conn = get_conn()
                        break
                    except Exception:
                        time.sleep(2)
                if conn is None:
                    break

        # Re-anchor next_tick from now rather than the scheduled tick so a slow
        # query (or reconnect) does not cause a catch-up burst on the next cycle.
        elapsed = time.time() - query_start
        if elapsed < interval:
            time.sleep(interval - elapsed)
        next_tick = time.time()

    try:
        if conn:
            conn.close()
    except Exception:
        pass


def build_sampler_threads(
    stop_event: threading.Event,
    rate_per_sec: float,
) -> list[threading.Thread]:
    """
    Spawn enough threads per table to sustain `rate_per_sec`.
    Each thread can realistically sustain ~100 req/s (Oracle RTT bound).
    Threads for drop_main and exch_main are created independently so they have no
    shared state or timing correlation — a stall on drop_main threads has no effect
    on exch_main.
    """
    THREAD_CAPACITY = 100
    n = max(1, -(-int(rate_per_sec) // THREAD_CAPACITY))  # ceiling division
    interval = n / rate_per_sec

    log.info(
        f"query sampler: {rate_per_sec} req/s → {n} thread(s) per table, "
        f"interval={interval * 1000:.1f}ms/thread"
    )

    threads = []
    for table, ok_attr, fail_attr in [
        ("DROP_MAIN", "drop_main_ok", "drop_main_fail"),
        ("EXCH_MAIN", "exch_main_ok", "exch_main_fail"),
    ]:
        for i in range(n):
            threads.append(threading.Thread(
                target=_single_table_sampler,
                args=(stop_event, table, interval, ok_attr, fail_attr, i),
                name=f"sampler-{table}-{i}",
                daemon=True,
            ))
    return threads


# ---------------------------------------------------------------------------
# FastAPI app
# ---------------------------------------------------------------------------

@asynccontextmanager
async def lifespan(app: FastAPI):
    yield
    # Clean shutdown — stop workers if still running
    STOP_EVENT.set()
    for t in _THREADS:
        t.join(timeout=5)


app = FastAPI(
    title="double-lift-demo",
    description="Live availability comparison: DROP/recreate vs EXCHANGE PARTITION",
    lifespan=lifespan,
)


@app.post("/start", summary="Start the simulation")
def start(
    rate_per_sec: float = Query(default=100.0,   ge=0.1,  description="Query rate per second per table"),
    rebuild_rows: int   = Query(default=100000,  ge=1000, description="Rows inserted per refresh cycle"),
):
    global _THREADS

    if STATE.running:
        raise HTTPException(status_code=409, detail="Simulation already running. POST /stop first.")

    STOP_EVENT.clear()
    DROP_MAIN_READY.clear()
    EXCH_MAIN_READY.clear()
    STATE.reset(rate_per_sec, rebuild_rows)

    _THREADS = [
        threading.Thread(target=drop_recreate_worker,      args=(STOP_EVENT, rebuild_rows), name="drop-recreate", daemon=True),
        threading.Thread(target=exchange_partition_worker, args=(STOP_EVENT, rebuild_rows), name="exchange-part",  daemon=True),
        *build_sampler_threads(STOP_EVENT, rate_per_sec),
    ]
    for t in _THREADS:
        t.start()

    log.info(f"Simulation started — rate={rate_per_sec} req/s, rows={rebuild_rows:,}")
    return {"status": "started", "rate_per_sec": rate_per_sec, "rebuild_rows": rebuild_rows}


@app.post("/stop", summary="Stop the simulation")
def stop():
    if not STATE.running:
        raise HTTPException(status_code=409, detail="Simulation is not running.")

    STOP_EVENT.set()
    for t in _THREADS:
        t.join(timeout=10)

    with STATE.lock:
        STATE.running   = False
        STATE.stop_time = time.time()

    log.info("Simulation stopped")
    return STATE.snapshot()


@app.get("/stats", summary="Live simulation statistics")
def stats():
    if STATE.start_time is None:
        return {"status": "idle", "message": "POST /start to begin"}
    return STATE.snapshot()


@app.get("/health", summary="Oracle connectivity check")
def health():
    try:
        conn = get_conn()
        cur  = conn.cursor()
        cur.execute("SELECT 1 FROM dual")
        cur.close()
        conn.close()
        return {"oracle": "ok", "dsn": ORACLE_DSN}
    except Exception as e:
        raise HTTPException(status_code=503, detail=f"Oracle unreachable: {e}")


# ---------------------------------------------------------------------------
# Dashboard
# ---------------------------------------------------------------------------

_DASHBOARD_PATH = Path(__file__).parent / "dashboard.html"


@app.get("/dashboard", response_class=HTMLResponse, include_in_schema=False)
@app.get("/",          response_class=HTMLResponse, include_in_schema=False)
def dashboard():
    return HTMLResponse(content=_DASHBOARD_PATH.read_text(encoding="utf-8"))
