# DistributedFS Frontend

Next.js management console for the DistributedFS coordinator API.

## Prerequisites

- Node.js 20+ and npm
- Running DistributedFS coordinator (local or Docker Compose) reachable at `http://127.0.0.1:8000` (or another configured URL)

## Installation

```powershell
cd frontend
npm install
```

## Configuration

Copy `.env.example` to `.env.local` if you need to override the coordinator URL:

```powershell
Copy-Item .env.example .env.local
```

| Variable | Default | Purpose |
|---|---|---|
| `NEXT_PUBLIC_COORDINATOR_URL` | `http://127.0.0.1:8000` | Base URL of the FastAPI coordinator |

### Backend CORS requirement

The browser calls the coordinator directly without sending internal authentication tokens. The coordinator must allow your frontend origin in `CORS_ORIGINS` (defaults to `http://localhost:3000,http://127.0.0.1:3000`). If you run the frontend on a different origin or port, add it to `CORS_ORIGINS` on the coordinator.

## Development Server

```powershell
npm run dev
```

Open [http://localhost:3000](http://localhost:3000).

Pages:
- `/` — Cluster overview (readiness, node counts, logical storage, in-memory metrics, recent files)
- `/files` — Upload with progress/cancellation, search/sort, native streaming download, confirmed deletion
- `/nodes` — Node registry, manual health probe (`GET /nodes/health`), register/deregister nodes

## Production Build & Lint

```powershell
npm run lint
npm run build
npm run start
```
