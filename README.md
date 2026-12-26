# DistributedFS

A fault-tolerant distributed file storage system built with **FastAPI**, **PostgreSQL**, **SQLAlchemy**, **Alembic**, **Docker Compose**, and **Next.js**. Files are streamed in 1 MiB chunks, checksummed with SHA-256, replicated across independent storage nodes, verified on download with replica failover, and automatically repaired when a node fails.

> **Status:** Functional engineering/portfolio system validated on a three-node Docker Compose deployment. It is **not production-ready** (see [Known Limitations & Future Improvements](#16-known-limitations--future-improvements)).

---

## 1. Project Overview & Problem Statement

Storing files on a single machine creates a single point of failure: a disk failure, process crash, or silent corruption can make data permanently unavailable. DistributedFS addresses this at the application layer by separating **metadata and orchestration** (a coordinator service backed by PostgreSQL) from **chunk storage** (stateless, interchangeable storage-node processes).

Each uploaded file is split into fixed-size binary chunks, hashed with SHA-256, and written atomically to multiple distinct storage nodes. When a node becomes unavailable, downloads fail over to surviving verified replicas, new uploads continue across the remaining active nodes (when enough active nodes remain), and background repair restores missing replica counts automatically.

---

## 2. Implemented Features

- **Streaming uploads & downloads** — Incremental 1 MiB chunk reads and `StreamingResponse` downloads avoid buffering whole files in coordinator RAM.
- **Upload admission control** — Configurable `MAX_FILE_SIZE` (default 500 MiB) enforced pre-parse in ASGI middleware (`HTTP 413`) and per chunk during streaming.
- **SHA-256 integrity verification** — Computed per chunk on upload, verified on storage-node write (`expected_checksum`), checked on every download, and verified again on repair source and destination.
- **Atomic chunk storage** — Parameterized single-codebase storage nodes write to temporary files, `fsync()`, and swap with `os.replace()` (with bounded retry for Windows `PermissionError`), plus symlink rejection and chunk-ID validation.
- **Dynamic node registration & round-robin placement** — Register/deregister nodes via API (`POST /nodes`, `DELETE /nodes/{node_id}`); `select_placement_nodes()` spreads replicas across distinct active nodes.
- **Health monitoring & operational probes** — Separate `/health/live` and `/health/ready` endpoints; background loop probes storage-node readiness every 10 seconds.
- **Metadata-first automatic replica repair** — Uses node chunk inventories (`GET /chunks`) to skip downloading healthy chunks; repairs under-replicated chunks onto healthy active nodes using PostgreSQL advisory locks to coordinate background jobs.
- **Safe file deletion** — Transitions files to `deleting` tombstones under a per-file PostgreSQL advisory lock, verifies no cross-file chunk-key sharing, removes physical replicas across nodes, and preserves tombstones for retry on partial failure (`HTTP 502`).
- **Internal service authentication** — Shared-secret `X-Internal-Token` checked in constant time (`hmac.compare_digest`) on all protected storage-node `/chunks` endpoints; never exposed to browsers.
- **Structured observability** — JSON logs with secret/DSN redaction, `X-Request-ID` generation and propagation across coordinator and storage nodes, and an in-memory `/metrics` endpoint.
- **Alembic schema migrations** — Hardened PostgreSQL schema with `BigInteger` sizes, unique constraints, foreign keys (`CASCADE`/`RESTRICT`), and indexed `files.status`.
- **Safe orphan chunk GC (disabled by default)** — Implemented with dry-run mode, grace period, active-upload protection, and double-snapshot DB verification (`ORPHAN_GC_ENABLED=false`, `ORPHAN_GC_DRY_RUN=true`).
- **Next.js management console** — Dark-theme dashboard with cluster overview, upload progress/cancellation, native streaming downloads, confirmed deletion, node registry, and on-demand health probing.

---

## 3. System Architecture

```mermaid
flowchart TB
    Browser["Next.js Console (:3000)"] -->|"HTTP + CORS (no internal token)"| Coord

    subgraph Net["Private Docker Network (distributedfs)"]
        Coord["Coordinator (FastAPI :8000)\nUpload/Download/Delete API\nhealth_check_loop (10s) · repair_replica_loop (15s)"]
        Migrate["migrate (one-shot)\nalembic upgrade head && seed_nodes.py"]
        PG[("PostgreSQL 17 (:5432)\nVolume: pgdata")]

        N1["storage-node-1 (:9001)\nNODE_ID=node-1\nVolume: node1_chunks"]
        N2["storage-node-2 (:9002)\nNODE_ID=node-2\nVolume: node2_chunks"]
        N3["storage-node-3 (:9003)\nNODE_ID=node-3\nVolume: node3_chunks"]

        Coord --> PG
        Migrate --> PG
        Coord -->|"X-Internal-Token + X-Request-ID"| N1
        Coord -->|"X-Internal-Token + X-Request-ID"| N2
        Coord -->|"X-Internal-Token + X-Request-ID"| N3
    end
```

- Only coordinator port `127.0.0.1:8000` is published on the host in Docker Compose.
- All three storage nodes run the same shared image (`distributedfs-storage-node:local`) built from `storage-node/`, differentiated only by `NODE_ID`, `PORT`, command port, and named volume.

---

## 4. Upload & Download Workflow

```mermaid
sequenceDiagram
    participant C as Client / Browser
    participant Co as Coordinator
    participant DB as PostgreSQL
    participant N1 as Storage Node A
    participant N2 as Storage Node B

    Note over C,N2: Upload Flow (POST /files)
    C->>Co: POST /files (multipart, max 500 MiB)
    Co->>DB: Short read tx: load active nodes + release session
    Co->>Co: Round-robin select RF distinct active nodes
    loop For each 1 MiB chunk
        Co->>Co: Compute SHA-256 checksum
        Co->>N1: POST /chunks (chunk_id, expected_checksum, X-Internal-Token)
        Co->>N2: POST /chunks (chunk_id, expected_checksum, X-Internal-Token)
    end
    Co->>DB: Short write tx: INSERT FileMetadata, FileChunks, ChunkReplicas
    Co-->>C: 200 OK (file_id, size, chunks, replication_factor)

    Note over C,N2: Download Flow (GET /files/{file_id})
    C->>Co: GET /files/{file_id}
    Co->>DB: Short read tx: build chunk/replica plan + release session
    Co->>N1: Stream chunk 0 (verify size + SHA-256 before 200 headers)
    alt Chunk 0 invalid or unreachable
        Co->>N2: Failover stream chunk 0 (verify size + SHA-256)
    end
    Co-->>C: 200 OK StreamingResponse (remaining chunks verified per chunk)
```

- On upload failure or cancellation, previously uploaded chunks are cleaned up via authenticated `DELETE /chunks/{chunk_key}` requests (`asyncio.shield` on cancellation) and metadata is not committed.
- Empty files (0 bytes) are supported cleanly with zero chunks.
- In the browser UI, downloads use a native streaming link (`<a href=... download>`) so large files are not buffered into a JavaScript `Blob`.

---

## 5. Chunking, SHA-256 Integrity & Replication

- **Chunk size:** Coordinator splits uploads into `1 MiB` (`1,048,576` bytes) chunks keyed as `{file_id}_{chunk_number}`.
- **Node limit:** Storage nodes enforce `MAX_CHUNK_BYTES` (default `2 MiB`) during request consumption before buffering.
- **Atomic writes:** Nodes stream incoming bytes into a temporary file inside `CHUNK_DIR`, flush + `os.fsync()`, verify `expected_checksum` when supplied, and swap atomically with `os.replace()`.
- **Replication factor:** Configurable via `REPLICATION_FACTOR` (default `2`). With 3 active storage nodes (`N=3, RF=2`), the cluster tolerates losing any single node while keeping uploads and repair operational.
- **Database integrity:** Enforced via Alembic migration `0002_harden_constraints`: `BigInteger` sizes, `uq_file_chunks_file_id_chunk_number`, `uq_chunk_replicas_chunk_id_node_id`, `uq_storage_nodes_url`, indexed FKs, `ON DELETE CASCADE` (file → chunks → replicas), and `ON DELETE RESTRICT` (node → replicas).

---

## 6. Dynamic Node Selection & Health Monitoring

- **Seeding:** `coordinator/seed_nodes.py` is idempotent and conflict-safe. It seeds `node-1` and `node-2` by default, and optionally seeds `node-3` when `SEED_NODE_3_URL` is set. Duplicate URLs across any pair are rejected.
- **Runtime management:**
  - `GET /nodes` lists registered nodes ordered by `id`.
  - `POST /nodes` validates node ID/URL/status and rejects duplicates (`409`).
  - `DELETE /nodes/{node_id}` rejects deregistration with `409` while replicas still reside on that node.
- **Placement:** `select_placement_nodes()` filters to `active` nodes, deduplicates and sorts by `node_id`, and chooses `REPLICATION_FACTOR` distinct nodes using a deterministic round-robin cursor.
- **Health probes:**
  - `health_check_loop` probes every registered node's `GET /health/ready` every 10 seconds and persists `active`/`inactive` transitions.
  - `GET /nodes/health` runs an on-demand readiness probe, updates node status in PostgreSQL, and distinguishes `ready`, `unready`, and `unavailable`.

---

## 7. Failure Detection, Download Failover & Automatic Repair

1. **Failure detection:** If a storage node stops responding or fails `/health/ready`, the background health loop marks it `inactive` (in live testing, `storage-node-3` was marked `inactive` within ~6 seconds of stopping).
2. **Download failover:** `GET /files/{file_id}` iterates replica candidates for each chunk, verifying exact byte length and SHA-256 checksum (`hmac.compare_digest`). Corrupt or unreachable replicas are skipped automatically.
3. **Metadata-first automatic repair:** Every `REPAIR_INTERVAL` seconds (default `15`), `repair_replica_loop` acquires a PostgreSQL session-level advisory lock (`REPAIR_ADVISORY_LOCK_ID`), loads a bounded batch using a round-robin cursor (`REPAIR_MAX_CHUNKS_PER_CYCLE`, default `500`), and calls `GET /chunks` once per active node:
   - Healthy chunks with sufficient active copies and a stored checksum are **skipped without downloading bytes**.
   - Under-replicated chunks verify a healthy active source copy, upload it to an active node without a copy using `expected_checksum`, verify the destination's returned checksum/size, and only then insert the `ChunkReplica` row.
   - Repair is **additive**: it restores missing copies up to `REPLICATION_FACTOR`, and does not remove extra replicas after a failed node returns.

---

## 8. Safe File Deletion

`DELETE /files/{file_id}` avoids leaving orphaned chunks or broken metadata:

1. Acquires a per-file PostgreSQL advisory lock (`409` if deletion is already running).
2. Transitions `files.status` from `active` to `deleting` in a short committed transaction (immediately hiding the file from `GET /files`, `GET /files/{file_id}`, and repair).
3. Verifies no candidate `chunk_key` is referenced by a different file.
4. Sends authenticated `DELETE /chunks/{chunk_key}` requests to every replica node (treating both `200` and `404` as removed) and deletes each confirmed `ChunkReplica` row.
5. If all replicas are removed, deletes the `FileMetadata` row (`CASCADE` removes remaining chunk records).
6. If any node fails or is unreachable, returns `HTTP 502` and keeps the `deleting` tombstone and remaining replica rows so a subsequent `DELETE /files/{file_id}` can safely finish cleanup.

---

## 9. Technology Stack

| Layer | Technologies |
|---|---|
| Coordinator | Python 3.13, FastAPI, Uvicorn, SQLAlchemy, Alembic, httpx, psycopg2-binary, python-dotenv, python-multipart |
| Storage Nodes | Python 3.13, FastAPI, Uvicorn, python-multipart (single shared codebase & Docker image) |
| Database | PostgreSQL 17 (`postgres:17-alpine` in Docker) |
| Frontend | Next.js 16.5.3 (App Router, Turbopack), React 19.3.1, TypeScript, Tailwind CSS v4, `lucide-react` |
| Deployment | Docker, Docker Compose (isolated named volumes + private bridge network) |
| Testing | Python standard-library `unittest` + `TestClient`, ESLint, `next build` |

---

## 10. Project Directory Structure

```text
distributed-file-storage/
├── README.md
├── docker-compose.yml              # postgres + 3 storage nodes + migrate + coordinator
├── .env.example                    # Local backend env template
├── .env.docker.example             # Docker Compose env template
├── .gitignore
├── .dockerignore
├── coordinator/
│   ├── Dockerfile
│   ├── .dockerignore
│   ├── alembic.ini
│   ├── create_tables.py            # Legacy bootstrap (use Alembic instead)
│   ├── seed_nodes.py               # Idempotent node seeding (optional SEED_NODE_3_URL)
│   ├── requirements.docker.txt     # Minimal pinned runtime deps (9 packages)
│   ├── requirements.txt            # Broad legacy freeze
│   ├── app/
│   │   ├── database.py
│   │   ├── main.py
│   │   └── models.py
│   └── migrations/
│       ├── env.py
│       ├── script.py.mako
│       └── versions/
│           ├── 0001_initial_schema.py
│           ├── 0002_harden_constraints.py
│           └── 0003_add_file_status.py
├── storage-node/
│   ├── Dockerfile                  # Shared image (EXPOSE 9001 9002 9003)
│   ├── .dockerignore
│   ├── requirements.txt
│   └── app/
│       └── main.py
├── storage-node-2/
│   └── app/                        # Local data dirs only (chunks/ and data/ gitignored)
├── frontend/
│   ├── .env.example
│   ├── .gitignore
│   ├── README.md
│   ├── package.json
│   ├── next.config.ts
│   ├── tsconfig.json
│   └── src/
│       ├── app/                    # /, /files, /nodes
│       ├── components/             # AppShell, OverviewDashboard, FilesView, NodesView, etc.
│       └── lib/                    # api.ts, config.ts, format.ts, types.ts
└── tests/                          # 12 unittest modules (110 tests)
```

---

## 11. Local Backend Setup (Windows PowerShell)

1. **Create a virtual environment and install dependencies** (or use the existing root `.venv`):
   ```powershell
   python -m venv .venv
   & ".\.venv\Scripts\python.exe" -m pip install -r coordinator\requirements.docker.txt
   ```

2. **Create `.env` from the template** and set your PostgreSQL URL and a shared internal token (never commit `.env`):
   ```powershell
   Copy-Item .env.example .env
   & ".\.venv\Scripts\python.exe" -c "import secrets; print(secrets.token_urlsafe(32))"
   ```

3. **Run Alembic migrations and seed nodes:**
   ```powershell
   Push-Location coordinator
   & "..\.venv\Scripts\alembic.exe" upgrade head
   & "..\.venv\Scripts\python.exe" seed_nodes.py
   Pop-Location
   ```
   By default, `seed_nodes.py` registers `node-1` (`http://127.0.0.1:9001`) and `node-2` (`http://127.0.0.1:9002`). Set `SEED_NODE_3_URL` to seed a third local node.

4. **Start storage nodes in separate PowerShell terminals** (all run the shared `storage-node/app/main.py`):
   ```powershell
   # Terminal 1 — Node 1
   $env:NODE_ID="node-1"; $env:CHUNK_DIR="storage-node\app\chunks"
   $env:INTERNAL_AUTH_REQUIRED="true"; $env:INTERNAL_API_TOKEN="<same-token>"
   Push-Location storage-node; & "..\.venv\Scripts\python.exe" -m uvicorn app.main:app --host 127.0.0.1 --port 9001; Pop-Location

   # Terminal 2 — Node 2
   $env:NODE_ID="node-2"; $env:CHUNK_DIR="storage-node-2\app\chunks"
   $env:INTERNAL_AUTH_REQUIRED="true"; $env:INTERNAL_API_TOKEN="<same-token>"
   Push-Location storage-node; & "..\.venv\Scripts\python.exe" -m uvicorn app.main:app --host 127.0.0.1 --port 9002; Pop-Location
   ```

5. **Start the coordinator** (Terminal 3):
   ```powershell
   Push-Location coordinator
   & "..\.venv\Scripts\python.exe" -m uvicorn app.main:app --host 127.0.0.1 --port 8000
   Pop-Location
   ```

> **Note:** Use `coordinator/requirements.docker.txt` for clean installs; `coordinator/requirements.txt` is an older broad environment freeze kept for compatibility.

---

## 12. Docker Deployment Setup

Docker Compose starts an isolated PostgreSQL 17 instance, three storage nodes sharing one image, a one-shot `migrate` service (`alembic upgrade head && python seed_nodes.py`), and the coordinator on `http://127.0.0.1:8000`.

1. **Create `.env.docker` from the template** (gitignored; use URL-safe characters for `POSTGRES_PASSWORD`):
   ```powershell
   Copy-Item .env.docker.example .env.docker
   ```
   Generate a random token for `INTERNAL_API_TOKEN`:
   ```powershell
   python -c "import secrets; print(secrets.token_urlsafe(32))"
   ```

2. **Build and start the stack:**
   ```powershell
   docker compose --env-file .env.docker up --build -d
   ```

3. **Check service health:**
   ```powershell
   docker compose --env-file .env.docker ps
   Invoke-RestMethod http://127.0.0.1:8000/health/ready
   Invoke-RestMethod http://127.0.0.1:8000/nodes
   ```

**Persistent volumes:** `pgdata`, `node1_chunks`, `node2_chunks`, and `node3_chunks` are isolated from any local host database or chunk directories. To update running services without losing data, run `up -d` (or `up --build -d`); avoid `docker compose down -v`.

---

## 13. Frontend Setup

See [frontend/README.md](frontend/README.md) for details.

```powershell
cd frontend
npm install
Copy-Item .env.example .env.local   # optional; defaults to http://127.0.0.1:8000
npm run dev
```

Open [http://localhost:3000](http://localhost:3000). The coordinator defaults `CORS_ORIGINS` to `http://localhost:3000,http://127.0.0.1:3000`; update `CORS_ORIGINS` if running the UI from another origin.

---

## 14. Coordinator API Reference

All coordinator routes return `X-Request-ID` and use standard FastAPI error payloads (`{"detail": "..."}`). Browser traffic does **not** use `X-Internal-Token`.

| Method | Path | Description | Notable Responses |
|---|---|---|---|
| `GET` | `/` | Service banner | `200` |
| `GET` | `/health` | Backward-compatible liveness alias | `200` |
| `GET` | `/health/live` | Process/ASGI liveness probe (no DB dependency) | `200` |
| `GET` | `/health/ready` | Readiness probe (PostgreSQL `SELECT 1` + runtime config) | `200`, `503` |
| `GET` | `/metrics` | In-memory operational counters, node counts, active uploads | `200` |
| `POST` | `/files` | Streaming multipart upload (`file` field), replicated across `RF` active nodes | `200`, `400`, `409`, `413`, `502`, `503` |
| `GET` | `/files` | List active files (`file_id`, `filename`, `size`, `node_id`, `uploaded_at`) | `200` |
| `GET` | `/files/{file_id}` | Stream-download file with per-chunk SHA-256 verification and failover | `200`, `404`, `500`, `503` |
| `DELETE` | `/files/{file_id}` | Tombstone + lock-coordinated replica cleanup and metadata deletion | `200`, `404`, `409`, `502` |
| `GET` | `/nodes` | List registered storage nodes ordered by ID | `200` |
| `POST` | `/nodes` | Register a node (`{id, url, status?}`) | `201`, `400`, `409`, `422` |
| `DELETE` | `/nodes/{node_id}` | Deregister a node (blocked while replicas remain on it) | `200`, `400`, `404`, `409` |
| `GET` | `/nodes/health` | Actively probe every node's `/health/ready` and persist updated status | `200` |

Protected storage-node endpoints (`GET /chunks`, `POST /chunks`, `GET /chunks/{chunk_id}`, `DELETE /chunks/{chunk_id}`) require `X-Internal-Token` when `INTERNAL_AUTH_REQUIRED=true` and are not exposed outside the Compose network.

---

## 15. Testing & Verified Three-Node Results

### Automated tests

```powershell
# Backend test suite (isolated mocks/temp dirs; does not touch live DB or chunks)
& ".\.venv\Scripts\python.exe" -m unittest discover -s tests -p "test_*.py"

# Frontend lint & production build
cd frontend
npm run lint
npm run build
```

Latest verified results:
- **Backend:** `110 tests — OK (skipped=2)` (the 2 skips are symlink-creation tests requiring elevated Windows privileges).
- **Frontend:** `npm run lint` passed with 0 errors/warnings; `npm run build` (Next.js 16.5.3 Turbopack + TypeScript strict mode) passed cleanly.

### Verified live three-node Docker validation (`N=3, RF=2`)

Tested against the live Compose stack using disposable files (leaving the baseline file `docker_e2e_test.txt` untouched):

1. **Round-robin placement across all three nodes:** Three uploaded files received distinct pairs of replicas verified directly in `chunk_replicas`:
   - File A → `node-1`, `node-2`
   - File B → `node-2`, `node-3`
   - File C → `node-1`, `node-3`
2. **Failure detection & upload continuity:** After stopping `storage-node-3`, `health_check_loop` marked `node-3` `inactive` (`unavailable`) in ~6.2s while `node-1` and `node-2` remained `active`/`ready`. A fourth disposable file uploaded cleanly (`HTTP 200`) with replicas on `node-1` and `node-2`.
3. **Download integrity during outage:** All four disposable files downloaded (`HTTP 200`) with exact SHA-256 matches while `storage-node-3` was stopped.
4. **Automatic replica repair:** Within seconds of `node-3` becoming `inactive`, `repair_replica_loop` restored missing copies (`chunks_checked=4, chunks_repaired=2, replicas_created=2, failures=0`): File B was repaired onto `node-1`, and File C onto `node-2`.
5. **Node recovery:** Restarting `storage-node-3` returned it to Docker `healthy` and coordinator `active`/`ready` in ~6.6s. Subsequent repair cycles ran cleanly with `failures=0`.
6. **Additive repair behavior confirmed:** Files B and C retained 3 healthy replicas after `node-3` recovered (repair does not prune extra copies).
7. **Safe deletion & baseline restoration:** Deleting the four disposable files via `DELETE /files/{file_id}` removed all physical chunks across all three nodes (2 replicas for A/D, 3 replicas for B/C). The original `docker_e2e_test.txt` remained present with its exact SHA-256 hash.

---

## 16. Known Limitations & Future Improvements

### Known limitations
- **Not production-ready:** No end-user authentication or authorization, plain HTTP (no TLS), single coordinator instance in Compose, and no rate limiting.
- **Additive repair only:** After a failed node recovers, files that were re-replicated onto a surviving node retain extra replicas until deleted.
- **No upload write-path failover:** `upload_file()` picks `REPLICATION_FACTOR` target nodes upfront; if one fails mid-upload while a spare active node exists, the upload fails (`502`) and cleans up instead of retrying the spare node.
- **In-memory metrics & cursor:** `/metrics` counters and the repair round-robin cursor reset when the coordinator restarts.
- **Limited metadata/observability APIs:** No `GET /files/{file_id}/metadata` endpoint for inspecting chunks/checksums/replica locations, no per-node disk usage or chunk counts, and no API endpoint returning per-cycle repair summaries.
- **Tombstone visibility:** Files left in `deleting` after a `502` partial deletion are hidden from `GET /files` and cannot be listed for retry after a browser refresh.
- **Orphan GC disabled by default:** Implemented with safety guards, but kept off (`ORPHAN_GC_ENABLED=false`, `ORPHAN_GC_DRY_RUN=true`) pending longer operational validation.
- **Single-worker default:** Advisory locks protect background repair/GC against concurrent execution, though multi-coordinator deployments have not been live-tested.

### Future improvements
- End-user authentication/authorization (JWT or session-based) and TLS termination.
- Automatic replica rebalancing/pruning of excess copies once a failed node recovers.
- `GET /files/{file_id}/metadata` endpoint and UI chunk/replica inspector.
- Upload retry onto spare active storage nodes when a selected target fails.
- Persistent repair cursor and historical/Prometheus-compatible metrics.
- Listing endpoint for `deleting` tombstones to simplify manual retry.
- Resumable/multipart client uploads and file versioning.
- Live multi-coordinator deployment testing.
