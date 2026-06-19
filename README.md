# Double-Lift Demo

A reproducible benchmark that quantifies the availability cost of refreshing an Oracle table with `DROP` + `RENAME` versus `EXCHANGE PARTITION`.

Two background workers continuously reload identical tables, while a query sampler hits both at a configurable rate. Live hit/miss counters are exposed over a REST API so you can watch the uptime difference accumulate in real time.

Companion code for the blog post: [**Double Lift**](https://ahmadnader.com/blog/double-lift).

---

## Repository layout

```bash
double-lift-demo/
├── database/
│   └── create_schema.sql          # mounted into Oracle's initdb.d; seeds DROP_MAIN and EXCH_MAIN
├── oracle/
│   └── docker-compose.yaml        # Oracle XE 21c (gvenzl/oracle-xe:21-slim)
├── api/
│   ├── main.py                    # FastAPI app — workers + endpoints
│   ├── dashboard.html             # live dashboard served at /
│   ├── requirements.txt
│   ├── Dockerfile
│   └── docker-compose.yaml        # API service, joins double-lift-net
├── LICENSE
└── README.md
```

---

## How it works

Three kinds of threads run concurrently inside a single FastAPI container:

| Thread | What it does |
|---|---|
| `drop-recreate` | Builds `DROP_TEMP` + index offline, then `DROP TABLE DROP_MAIN PURGE` → `RENAME DROP_TEMP TO DROP_MAIN`. Queries fail during the drop+rename window. |
| `exchange-part` | Builds `EXCH_TEMP` + index offline, then `ALTER TABLE EXCH_MAIN EXCHANGE PARTITION p_all WITH TABLE EXCH_TEMP INCLUDING INDEXES WITHOUT VALIDATION`. `EXCH_MAIN` is never absent. |
| `query-sampler` | Fires `SELECT status FROM <table> WHERE status = 'READY'` against both tables at a configured rate and counts hits and misses. |

---

## API endpoints

| Method | Path | Description |
|---|---|---|
| `POST` | `/start` | Start the simulation. Optional params: `rate_per_sec` (default 100), `rebuild_rows` (default 100,000) |
| `POST` | `/stop` | Stop all workers and freeze the final stats |
| `GET` | `/stats` | Live counters — ok/fail per table, uptime %, cycle count, elapsed time |
| `GET` | `/health` | Oracle connectivity check |
| `GET` | `/` or `/dashboard` | Live HTML dashboard |
| `GET` | `/docs` | Interactive Swagger UI |

`drop_main` (`DROP_MAIN`, drop/recreate) and `exch_main` (`EXCH_MAIN`, exchange partition) are the JSON keys used throughout `/stats` and the dashboard.

### Example `/stats` response

```json
{
  "running": true,
  "elapsed_sec": 87.3,
  "drop_main": {
    "strategy": "drop / recreate",
    "ok": 812,
    "fail": 61,
    "total": 873,
    "uptime_pct": 93.01,
    "cycles": 3
  },
  "exch_main": {
    "strategy": "exchange partition",
    "ok": 873,
    "fail": 0,
    "total": 873,
    "uptime_pct": 100.0,
    "cycles": 3
  }
}
```

---

## Prerequisites

- Docker Desktop (Windows/macOS) or Docker Engine + Compose v2 (Linux)
- ~4 GB of free RAM allocated to Docker (Oracle XE is the dominant consumer)
- Ports `1522` (Oracle) and `8000` (API) free on the host

---

## Quick start

**1. Start Oracle** (creates the shared Docker network and seeds the schema):

```bash
cd oracle
docker compose up -d
```

Oracle takes roughly **90 seconds** to reach `DATABASE IS READY TO USE!`. Wait for it:

```bash
docker logs -f oracle-xe
# Press Ctrl+C once you see: DATABASE IS READY TO USE!
```

**2. Start the API**:

```bash
cd ../api
docker compose up -d --build
```

**3. Verify Oracle is reachable from the API**:

```bash
curl http://localhost:8000/health
# Expected: {"oracle":"ok","dsn":"oracle-xe:1521/XEPDB1"}
```

If you get a 503 here, Oracle is still warming up — wait a few seconds and retry.

**4. Watch live stats**:

Open <http://localhost:8000> in your browser. The dashboard lets you start/stop the simulation and shows live uptime, hit/fail counters, and cycle counts for both tables, updating every second.

**5. Stop**:

```bash
curl -X POST http://localhost:8000/stop
```

The `/stop` response contains the final frozen stats.

---

## Tuning the simulation

| Parameter | Default | Effect |
|---|---|---|
| `rate_per_sec` | `100` | Queries per second fired against **each** table. Higher = more granular stats sooner, but more Oracle load when rebuilding the tables. Beware the higher the value the lower the cycles count, and uptime gets higher but with older data. |
| `rebuild_rows` | `100000` | Rows inserted per refresh cycle. More rows = longer rebuild  |

---

## Stopping everything

```bash
# Stop the API
cd api && docker compose down

# Stop Oracle
cd ../oracle && docker compose down
```

---

## License

[MIT](LICENSE)
