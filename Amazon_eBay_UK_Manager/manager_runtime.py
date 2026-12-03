"""Local operational checks. Importing this module has no external side effects."""
import argparse
import hashlib
import json
import os
import re
import sqlite3
import sys
from contextlib import closing, contextmanager
from contextvars import ContextVar
import time
import uuid
import logging
from logging.handlers import RotatingFileHandler
from datetime import datetime, timezone
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path

RELEASE = "1.0.0-rc.1"
SCRAPER_COMMIT = "d0a3e9b55349886654aad3a6ca62f4029569966c"
CONFIG_KEYS = ("EBAY_CLIENT_ID", "EBAY_CLIENT_SECRET", "EBAY_RUNAME")
TABLES = {"catalogue", "catalogue_state", "activity", "ebay_listing_snapshot",
          "listing_local", "stock_sync_journal"}


def event(name, status="ok"):
    # Only controlled event names and statuses are supplied; no payloads or credentials.
    print(json.dumps({"time": datetime.now(timezone.utc).isoformat(),
                      "event": name, "status": status, "release": RELEASE}), flush=True)


# Request-scoped, bounded metadata only. Never record payloads, tokens, URLs
# with query strings, customer information or arbitrary exception messages.
_trace = ContextVar("manager_trace", default=None)
_diagnostic_logger = None

def diagnostic_setup(data_dir):
    global _diagnostic_logger
    try:
        folder=Path(data_dir)/"logs"
        folder.mkdir(parents=True,exist_ok=True)
        logger=logging.getLogger("manager.request_diagnostics."+str(folder))
        logger.setLevel(logging.INFO)
        logger.propagate=False
        if not logger.handlers:
            handler=RotatingFileHandler(folder/"request-diagnostics.jsonl",maxBytes=2_000_000,backupCount=3,encoding="utf-8",delay=True)
            handler.setFormatter(logging.Formatter("%(message)s"))
            logger.addHandler(handler)
        _diagnostic_logger=logger
    except (OSError, ValueError):
        _diagnostic_logger=None

def diagnostic_begin(value):
    trace_id = value if isinstance(value, str) and re.fullmatch(r"[a-zA-Z0-9_-]{8,64}", value) else uuid.uuid4().hex
    return _trace.set({"id": trace_id, "started": time.monotonic(), "steps": []})

def diagnostic_emit(data):
    try:
        line=json.dumps({"time": datetime.now(timezone.utc).isoformat(), "event": "request_diagnostic", **data}, ensure_ascii=True)
        if _diagnostic_logger is not None:
            _diagnostic_logger.info(line)
        else:
            print(line, flush=True)
    except (OSError, ValueError):
        pass

def diagnostic_record(operation, phase, code=None):
    trace = _trace.get()
    entry = {"operation": operation, "phase": phase}
    if code is not None and re.fullmatch(r"[a-zA-Z0-9_,]{1,80}", str(code)):
        entry["code"] = str(code)
    if trace is not None:
        trace["steps"].append(entry)
        if len(trace["steps"]) > 24:
            trace["steps"].pop(0)
    if phase in ("failed", "rejected"):
        diagnostic_emit({"trace": trace["id"] if trace else "background", **entry})

@contextmanager
def diagnostic_span(operation):
    diagnostic_record(operation, "started")
    try:
        yield
    except Exception as exc:
        code = getattr(exc, "code", None)
        reason=getattr(exc,"reason",None)
        kind=type(reason).__name__ if isinstance(reason,BaseException) else type(exc).__name__
        diagnostic_record(operation, "failed", code if isinstance(code, int) else kind)
        raise
    else:
        diagnostic_record(operation, "completed")

def diagnostic_finish(token, method, route, status):
    trace = _trace.get()
    try:
        if trace is None:
            return None
        result = {"trace": trace["id"], "method": method, "route": route,
                  "http": status, "elapsed_ms": round((time.monotonic()-trace["started"])*1000),
                  "steps": trace["steps"]}
        if status >= 400 or any(s["phase"] in ("failed","rejected") for s in trace["steps"]):
            diagnostic_emit(result)
        return result
    finally:
        _trace.reset(token)


def missing_configuration(environ):
    return [key for key in CONFIG_KEYS
            if not str(environ.get(key, "")).strip()
            or str(environ.get(key, "")).strip().startswith("YOUR_")]


def dependency_issues(requirements, installed=version):
    issues = []
    for line in Path(requirements).read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        name, expected = line.split("==", 1)
        try:
            actual = installed(name)
        except PackageNotFoundError:
            actual = None
        if actual != expected:
            issues.append(name)
    return issues


def database_readiness(database):
    """A cheap read-only schema/read check, not a full integrity scan."""
    try:
        path = Path(database).resolve()
        if not path.is_file():
            return False
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=2)) as db:
            names = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            if not TABLES <= names:
                return False
            row = db.execute("SELECT revision FROM catalogue_state WHERE id=1").fetchone()
            return row is not None and type(row[0]) is int and row[0] >= 0
    except (OSError, sqlite3.Error, ValueError):
        return False


def verify_release(root):
    """Check all listed files against the generated manifest; not a digital signature."""
    root = Path(root).resolve()
    data = json.loads((root / "release-manifest.json").read_text(encoding="utf-8"))
    if (data.get("release") != RELEASE or data.get("scraper_commit") != SCRAPER_COMMIT
            or not re.fullmatch(r"[0-9a-f]{40}", data.get("source_commit", ""))):
        raise ValueError("Invalid release manifest metadata")
    entries = data.get("files")
    if not isinstance(entries, dict) or not entries or "Launch.ps1" not in entries:
        raise ValueError("Invalid release file manifest")
    actual = {p.relative_to(root).as_posix() for p in root.rglob("*") if p.is_file()}
    if actual != set(entries) | {"release-manifest.json"}:
        raise ValueError("Release contains missing or unexpected files")
    for relative, expected in entries.items():
        path = (root / relative).resolve()
        if (not path.is_relative_to(root) or not path.is_file()
                or not re.fullmatch(r"[0-9a-f]{64}", expected)
                or hashlib.sha256(path.read_bytes()).hexdigest() != expected):
            raise ValueError("Release file verification failed")
    return data["source_commit"]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--check-dependencies", action="store_true")
    parser.add_argument("--preflight", action="store_true")
    parser.add_argument("--verify-release", type=Path)
    args = parser.parse_args()
    try:
        if args.verify_release:
            verify_release(args.verify_release)
            event("release_files_verified")
            return 0
        if sys.version_info < (3, 10):
            event("unsupported_python", "failed")
            return 1
        issues = dependency_issues(Path(__file__).with_name("runtime-requirements.txt"))
        if issues:
            print("Missing or mismatched package names: " + ", ".join(issues), flush=True)
            return 1
        if args.check_dependencies:
            return 0
        if args.preflight:
            missing = missing_configuration(os.environ)
            if missing:
                print("Missing configuration keys: " + ", ".join(missing), flush=True)
                return 1
            root = Path(__file__).parent
            if not all((root / name).is_file() for name in
                       ("manager.py", "manager.html", "seller_oauth.py", "seller_operations.py",
                        "product_mapping.py", "supplier_rules.py", "seller_validation.py", "routes.py")):
                event("runtime_files_missing", "failed")
                return 1
            event("startup_preflight")
            return 0
        parser.error("Select an operational check")
    except (OSError, ValueError, KeyError, TypeError):
        event("operational_check", "failed")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
