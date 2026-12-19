# DistributedFS — Milestone 1: Backend Architecture Audit

## 1. Purpose

This milestone is an **architecture and codebase audit only**. The goal is to understand the existing DistributedFS backend accurately, identify reliability, data-integrity, security, scalability, and maintainability risks, and produce a prioritized implementation plan for the next milestones.

Do not start implementing improvements during this milestone unless I explicitly approve a specific change. Do not redesign the system based on assumptions. First inspect the actual code and explain what it currently does.

## 2. Project context

**Project:** DistributedFS — Fault-Tolerant Distributed File Storage System

**Local project folder:** `C:\Users\Anushka\Downloads\distributed-file-storage`

**Existing architecture:**
- Coordinator: FastAPI, currently expected at `http://127.0.0.1:8000`
- Storage node 1: FastAPI, currently expected at `http://127.0.0.1:9001`
- Storage node 2: FastAPI, currently expected at `http://127.0.0.1:9002`
- Metadata database: PostgreSQL
- ORM: SQLAlchemy
- Frontend: Next.js + TypeScript + Tailwind scaffold exists, but backend work takes priority.

**Existing backend capabilities (reported as implemented):**
- File upload and download
- File chunking (currently reported as 1 MiB chunks)
- Replication across storage nodes (currently reported replication factor 2)
- SHA-256 chunk checksums
- Storage-node health checks
- Replica repair/recovery loop
- Download failover
- File listing and node-health APIs

Treat these as claims to verify from source code, not as proof that every edge case is correctly handled.

## 3. Non-negotiable working rules

Act as my **senior developer pairing partner and technical mentor**, not as an autonomous code generator.

1. **Pair-program with me.** I want to understand and participate in the engineering decisions. Explain the purpose, reasoning, trade-offs, and expected result of each step in beginner-friendly language.
2. **Work incrementally.** Give me one manageable task at a time. Do not dump a long sequence of commands and edits on me. Wait for my output or confirmation before moving on.
3. **Inspect before editing.** Read the relevant existing files and understand their dependencies before proposing a modification.
4. **No unapproved edits.** Do not modify, create, delete, rename, move, or overwrite project files during this audit. Do not run automated refactoring or formatting across the repository. Ask for explicit approval before any later code change.
5. **Protect existing data.** Do not delete, move, overwrite, or clean any files in `storage-node/app/chunks/`, `storage-node/data/`, `storage-node-2/app/chunks/`, or `storage-node-2/data/`. Do not reset, drop, recreate, or truncate the PostgreSQL database. Do not rerun seed scripts blindly.
6. **Protect secrets.** Never ask me to paste `.env`, database passwords, tokens, private keys, or other credentials. If configuration needs inspection, ask me to redact secret values first. Do not print secrets into reports or logs.
7. **Use Windows PowerShell commands.** The project is being developed on Windows. Give commands for PowerShell and state the directory from which they should be run.
8. **Do not repeat completed work.** Do not ask me to reinstall tools, recreate the environment, or retest features without a specific reason. Existing local functionality has already been exercised. Focus this milestone on source-code and architecture review.
9. **Separate facts from assumptions.** Label findings as:
   - Confirmed from code
   - Confirmed by existing project documentation
   - Reported by me but not independently verified
   - Potential risk / needs investigation
10. **Do not claim production readiness.** A working localhost demo is not equivalent to a reliable, secure, deployable distributed system.
11. **Avoid technology inflation.** Do not add Redis, Kubernetes, microservices, or other technologies unless a demonstrated requirement justifies them. Prefer improving the current FastAPI + PostgreSQL + SQLAlchemy architecture.
12. **Explain trade-offs.** For each proposed improvement, explain why it matters, what alternatives exist, and what complexity it introduces.
13. **Keep changes and recommendations minimal and purposeful.** Do not rewrite working code merely to make it look cleaner.
14. **Do not expose personal file contents.** Existing stored files may include personal documents. Refer to them only as existing test data; do not open, display, copy, upload, or publish their contents.

## 4. Audit scope

Inspect the existing repository and cover the following areas.

### A. Repository and architecture overview
- Identify the actual folder structure and important backend files.
- Explain the responsibilities of the coordinator and each storage node.
- Trace how the coordinator communicates with storage nodes.
- Identify configuration sources, environment variables, ports, dependencies, and startup/lifespan behavior.
- Identify duplicated code between the two storage nodes and whether they are configured independently.
- Review README instructions for accuracy against the implementation.

### B. Database schema and data model
Inspect SQLAlchemy models and database setup:
- `FileMetadata`
- `StorageNode`
- `FileReplica`
- `FileChunk`
- `ChunkReplica`
- All relationships, foreign keys, indexes, nullable fields, defaults, and uniqueness constraints.
- Check whether the schema can represent the actual storage design without ambiguity.
- Check whether `FileMetadata.node_id` is meaningful when a file is chunked and replicated across multiple nodes.
- Check whether replica records can become duplicated or orphaned.
- Check whether deleting a file/chunk/node could leave inconsistent metadata.
- Check how schema creation currently works and whether changes to models would require migrations.

Do not make schema changes in this milestone.

### C. Upload lifecycle and failure handling
Trace the complete upload flow from API request to database and storage nodes:
- How the file is read and divided into chunks.
- How storage nodes are selected.
- How replication targets are selected.
- When database records are created, flushed, committed, or rolled back.
- Whether a partially failed upload can leave orphaned chunks or misleading metadata.
- Whether successful responses are sent only after the required replicas are safely stored.
- What happens if one node fails during an upload.
- What happens if the coordinator crashes or the client disconnects mid-upload.
- Whether repeated requests can create duplicate or conflicting data.
- Whether concurrent uploads can interfere with one another.
- Whether file sizes are bounded and whether memory use is safe for large files.

Identify the current behavior precisely. Do not change the upload flow.

### D. Download lifecycle and integrity
Trace how a download is reconstructed:
- How file metadata and chunk order are retrieved.
- How replica candidates are selected.
- How failover works when a node is unavailable.
- Whether chunk length and SHA-256 checksum are checked before reconstruction.
- What happens when all copies of a chunk are unavailable or corrupt.
- Whether the API returns a clear error rather than a silently corrupted or incomplete file.
- Whether the implementation streams downloads or loads the full file into memory.

### E. Storage-node implementation and file safety
Inspect both storage-node implementations:
- Chunk/file upload, retrieval, deletion, and health endpoints.
- How chunk IDs and filenames are handled.
- Whether path traversal or unsafe filenames are possible.
- Whether writes are atomic or can expose partially written chunks.
- Whether existing chunks can be overwritten accidentally.
- Whether requests have size limits and sensible timeouts.
- Whether node APIs are protected from unauthorized requests.
- Whether storage paths are configurable and persistent.

Do not access the contents of stored personal files.

### F. Health monitoring and replica repair
Inspect:
- Health-check interval and timeout behavior.
- How node status is updated and persisted.
- What happens if a health-check task fails.
- How replica repair detects missing, unavailable, or corrupt copies.
- How it chooses a source replica and a destination node.
- Whether it verifies checksums before and after repair.
- Whether it can create duplicate replica rows or overwrite valid data.
- Whether it can repair when a node returns.
- Whether database sessions are closed safely.
- Whether long network calls or synchronous database operations block the event loop.
- Whether multiple coordinator instances could run conflicting repair loops.

### G. API design and error handling
Review:
- Endpoint names, methods, request/response formats, status codes, and validation.
- Consistency of response schemas.
- Error messages and exception handling.
- API documentation quality.
- CORS and frontend integration requirements.
- Whether internal node endpoints are exposed unnecessarily.

Do not change endpoint contracts during the audit.

### H. Security, configuration, and operational readiness
Review:
- Authentication and authorization status.
- Coordinator-to-node trust and access control.
- Secret/configuration handling.
- Logging and sensitive-data exposure.
- File size and request limits.
- Database connection handling.
- Dependency versions and dependency hygiene.
- Backup/recovery assumptions.
- Whether the system can be safely deployed outside localhost.

Do not add authentication or deployment infrastructure during this milestone.

### I. Testing and evidence
Inspect existing tests, if any, and identify important missing test coverage. Do not run destructive tests or tests that modify existing project data. Do not run broad test suites unless I approve them.

For each major finding, point to the exact file and relevant function/class/line range where possible.

## 5. Expected deliverables

At the end of Milestone 1, produce the following audit documents. Do not create or edit these files without asking me first; initially present the contents in the conversation for review.

### Deliverable 1 — Current Architecture
Include:
- A concise explanation of the current architecture.
- A component-responsibility breakdown.
- An upload flow and download flow.
- A replica-repair flow.
- A Mermaid architecture diagram and sequence/flow diagrams where useful.

### Deliverable 2 — Findings Register
Use a table with these columns:

| ID | Area | Finding | Evidence (file/function) | Severity | Impact | Recommended direction |
|---|---|---|---|---|---|---|

Severity:
- **Critical:** risks data loss, corruption, unauthorized access, or severe service failure.
- **High:** major reliability or correctness issue.
- **Medium:** meaningful maintainability, scalability, or operational issue.
- **Low:** improvement with limited immediate impact.

Do not exaggerate severity. Distinguish confirmed defects from potential risks.

### Deliverable 3 — Target Architecture Proposal
Propose a practical target architecture that builds on the existing system. Explain:
- What should remain.
- What should change.
- What should not be introduced yet.
- How metadata, chunks, replicas, and storage nodes should relate.
- How uploads should become transaction-safe.
- How integrity and repair should work.
- How the design can support additional storage nodes later.

Do not implement this proposal.

### Deliverable 4 — Prioritized Engineering Backlog
Organize proposed work into:
- **P0 — Data integrity and correctness**
- **P1 — Reliability and distributed-system behavior**
- **P2 — Security and observability**
- **P3 — Deployment and frontend integration**

For each item include:
- Problem being solved.
- Proposed implementation.
- Dependencies/prerequisites.
- Acceptance criteria that can be objectively checked.
- Risks and rollback considerations.
- Whether a database migration is required.

### Deliverable 5 — Milestone 2 Recommendation
Recommend the single best first implementation task after the audit. Explain why it should come first, its scope, expected files affected, and how we can verify it safely without risking existing stored data.

## 6. Suggested inspection order

Follow this order, adapting only when the code requires it:

1. Read repository structure and README.
2. Inspect coordinator database setup and SQLAlchemy models.
3. Inspect the full coordinator implementation, grouping related endpoints and background tasks.
4. Inspect storage-node 1 implementation.
5. Compare storage-node 2 implementation.
6. Inspect requirements and configuration usage without exposing secrets.
7. Build a call-flow map and data-flow map.
8. Record findings with code evidence.
9. Present the target architecture and prioritized backlog.
10. Review the audit with me and ask for approval before moving to Milestone 2.

Use short inspection steps. After each logical group, explain what you found in plain language and ask for the next relevant file/output if something is missing. Do not ask me to paste the entire repository at once.

## 7. Definition of done

Milestone 1 is complete only when:

- The actual current architecture is documented.
- Upload, download, storage, health-check, and repair flows are traced.
- The database model is assessed against the real behavior.
- Risks are backed by code evidence and correctly prioritized.
- Confirmed issues are separated from unverified concerns.
- A practical target architecture is proposed.
- A prioritized backlog with acceptance criteria is prepared.
- One safe, high-value Milestone 2 task is recommended.
- No project code, configuration, database records, or stored files have been modified.
- I understand the findings and have approved the next milestone.

## 8. Start here

Begin by confirming the project root and inspecting only the repository structure and README. Then explain the architecture you can establish from those sources and identify the next exact file to inspect.

Do not make code changes. Do not run setup commands. Do not test existing functionality just for reassurance. This is a careful source-code and architecture audit.
