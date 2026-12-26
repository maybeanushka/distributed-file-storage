import os
import sys
from typing import Optional
from urllib.parse import urlparse

from sqlalchemy.exc import IntegrityError

DEFAULT_NODE_1_URL = "http://127.0.0.1:9001"
DEFAULT_NODE_2_URL = "http://127.0.0.1:9002"
DEFAULT_NODE_STATUS = "active"


def _normalize_url(raw_url: str, env_name: str) -> str:
    cleaned = raw_url.strip()
    parsed = urlparse(cleaned)
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        raise ValueError(f"{env_name} must be a valid http or https URL")
    if parsed.username or parsed.password:
        raise ValueError(f"{env_name} must not contain embedded credentials")
    if parsed.query or parsed.fragment:
        raise ValueError(f"{env_name} must not contain query parameters or fragments")
    if parsed.path not in ("", "/"):
        raise ValueError(f"{env_name} must be a base URL without a path")
    return f"{parsed.scheme}://{parsed.netloc}".rstrip("/")


def get_seed_node_specs() -> list[tuple[str, str]]:
    """Return configured (node_id, normalized_url) seed pairs."""
    node1_url = _normalize_url(
        os.getenv("SEED_NODE_1_URL", DEFAULT_NODE_1_URL),
        "SEED_NODE_1_URL",
    )
    node2_url = _normalize_url(
        os.getenv("SEED_NODE_2_URL", DEFAULT_NODE_2_URL),
        "SEED_NODE_2_URL",
    )
    specs: list[tuple[str, str]] = [
        ("node-1", node1_url),
        ("node-2", node2_url),
    ]

    raw_node3_url = os.getenv("SEED_NODE_3_URL")
    if raw_node3_url is not None and raw_node3_url.strip():
        node3_url = _normalize_url(raw_node3_url, "SEED_NODE_3_URL")
        specs.append(("node-3", node3_url))

    seen_urls: dict[str, str] = {}
    for node_id, url in specs:
        existing_id = seen_urls.get(url)
        if existing_id is not None:
            raise ValueError(
                f"Seed URLs for {existing_id} and {node_id} must be distinct URLs"
            )
        seen_urls[url] = node_id

    return specs


def seed_nodes(
    session=None,
    node_specs: Optional[list[tuple[str, str]]] = None,
    node_model=None,
) -> dict[str, list[str]]:
    """Idempotently seed storage nodes without overwriting existing records.

    Returns a summary dictionary with keys:
      - created: node IDs inserted
      - unchanged: node IDs already matching both ID and normalized URL
      - conflicts: human-readable conflict descriptions (no rows modified)
    """
    specs = get_seed_node_specs() if node_specs is None else node_specs
    owns_session = session is None

    if owns_session or node_model is None:
        from app.database import SessionLocal
        from app.models import StorageNode

        if node_model is None:
            node_model = StorageNode
        db = SessionLocal() if owns_session else session
    else:
        db = session

    summary: dict[str, list[str]] = {
        "created": [],
        "unchanged": [],
        "conflicts": [],
    }

    try:
        for node_id, url in specs:
            existing_nodes = db.query(node_model).all()
            by_id = next((n for n in existing_nodes if n.id == node_id), None)
            by_url = next(
                (n for n in existing_nodes if n.url.rstrip("/") == url),
                None,
            )

            if by_id is not None and by_id.url.rstrip("/") == url:
                summary["unchanged"].append(node_id)
                print(f"Skipping existing node {node_id} ({url})")
                continue

            if by_id is not None and by_id.url.rstrip("/") != url:
                msg = (
                    f"Conflict for node '{node_id}': existing URL "
                    f"'{by_id.url}' differs from requested '{url}'"
                )
                summary["conflicts"].append(msg)
                print(msg)
                continue

            if by_url is not None and by_url.id != node_id:
                msg = (
                    f"Conflict for URL '{url}': already registered to "
                    f"node '{by_url.id}' instead of '{node_id}'"
                )
                summary["conflicts"].append(msg)
                print(msg)
                continue

            node = node_model(
                id=node_id,
                url=url,
                status=DEFAULT_NODE_STATUS,
            )
            db.add(node)
            try:
                db.commit()
                summary["created"].append(node_id)
                print(f"Added storage node {node_id} ({url})")
            except IntegrityError:
                db.rollback()
                # Re-read state after concurrent insert race.
                refreshed = db.query(node_model).all()
                r_by_id = next((n for n in refreshed if n.id == node_id), None)
                if r_by_id is not None and r_by_id.url.rstrip("/") == url:
                    summary["unchanged"].append(node_id)
                    print(f"Skipping existing node {node_id} ({url})")
                else:
                    msg = f"Conflict seeding node '{node_id}' ({url}) due to concurrent modification"
                    summary["conflicts"].append(msg)
                    print(msg)
        return summary
    except Exception:
        if db is not None:
            db.rollback()
        raise
    finally:
        if owns_session and db is not None:
            db.close()


def main() -> int:
    summary = seed_nodes()
    if summary["conflicts"]:
        print("Storage node seeding completed with conflicts.", file=sys.stderr)
        return 1
    print(
        f"Storage node seeding complete: "
        f"created={len(summary['created'])}, "
        f"unchanged={len(summary['unchanged'])}, "
        f"conflicts=0"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
