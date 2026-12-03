"""Local background operations. Durable queue, no replay of interrupted external writes."""
from contextlib import closing
from datetime import datetime, timezone
from decimal import Decimal
import json
import logging
from logging.handlers import RotatingFileHandler
from pathlib import Path
import re
import threading
import time
import uuid


class StockSyncBusy(ValueError):
    """Lock contention before any supplier request or eBay mutation."""


def utc():
    return datetime.now(timezone.utc).isoformat()


def validate_config(data):
    if not isinstance(data, dict):
        raise ValueError("Invalid monitoring settings")
    postal = str(data.get("postal", "")).strip().upper()
    if not re.fullmatch(r"[A-Z0-9 ]{5,10}", postal):
        raise ValueError("Enter a full UK delivery postcode")
    markup = data.get("markup")
    if not isinstance(markup, str) or not re.fullmatch(r"[0-9]{1,4}(?:\.[0-9]{1,2})?", markup) or Decimal(markup) > 1000:
        raise ValueError("Invalid GBP markup")
    mode = data.get("mode")
    interval = data.get("interval")
    if mode not in ("automatic", "observe") or type(interval) is not int or interval not in (15, 30, 60, 120):
        raise ValueError("Invalid monitoring mode or interval")
    ids = data.get("ids")
    if ids is not None and (not isinstance(ids, list) or not ids or len(ids) > 50000 or
                            any(not isinstance(x, str) or not re.fullmatch(r"[0-9]{9,15}", x) for x in ids)):
        raise ValueError("Invalid listing selection")
    return {"enabled": True, "postal": postal, "markup": format(Decimal(markup), ".2f"),
            "mode": mode, "interval": interval, "ids": sorted(set(ids)) if ids is not None else None,
            "generation": uuid.uuid4().hex, "next_due": 0}


class BackgroundOperations:
    def __init__(self, connect, data_dir, refresh, sync, backup, ready):
        self.connect, self.refresh, self.sync = connect, refresh, sync
        self.backup, self.ready = backup, ready
        self.lock = threading.RLock()
        self.tick_lock = threading.Lock()
        self.scheduler = None
        self.last_tick = None
        self.last_error = None
        self.stopping = threading.Event()
        self.data_dir = Path(data_dir)
        self.log = logging.getLogger("manager.background." + str(self.data_dir))
        self.log.setLevel(logging.INFO)
        self.log.propagate = False
        if not self.log.handlers:
            folder = self.data_dir / "logs"
            folder.mkdir(exist_ok=True)
            handler = RotatingFileHandler(folder / "background.log", maxBytes=2_000_000, backupCount=4,
                                          encoding="utf-8")
            handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s"))
            self.log.addHandler(handler)
        with closing(connect()) as db, db:
            db.execute("CREATE TABLE IF NOT EXISTS background_settings (id INTEGER PRIMARY KEY CHECK(id=1), payload TEXT NOT NULL)")
            db.execute("INSERT OR IGNORE INTO background_settings VALUES(1,?)",
                       (json.dumps({"enabled": False, "next_due": 0}),))
            db.execute("""CREATE TABLE IF NOT EXISTS background_jobs (
                id INTEGER PRIMARY KEY, generation TEXT NOT NULL, listing_id TEXT NOT NULL,
                state TEXT NOT NULL, created TEXT NOT NULL, finished TEXT, result TEXT)""")
            db.execute("CREATE INDEX IF NOT EXISTS background_job_state ON background_jobs(state,id)")
            db.execute("CREATE TABLE IF NOT EXISTS background_meta (key TEXT PRIMARY KEY,value TEXT NOT NULL)")
            # The process may have died after transmitting a write. Never replay it.
            db.execute("UPDATE background_jobs SET state='review',finished=?,result=? WHERE state='running'",
                       (utc(), json.dumps({"status": "manual_review", "message": "Interrupted operation; reconcile eBay before resuming this listing."})))
        self.log.info("Background controller initialized")

    def settings(self, db):
        return json.loads(db.execute("SELECT payload FROM background_settings WHERE id=1").fetchone()[0])

    def configure(self, data):
        config = validate_config(data)
        with self.lock, closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            if db.execute("SELECT 1 FROM background_jobs WHERE state='running' LIMIT 1").fetchone():
                raise ValueError("Wait for the current check to finish before changing settings")
            db.execute("UPDATE background_jobs SET state='cancelled',finished=? WHERE state='queued'", (utc(),))
            db.execute("UPDATE background_settings SET payload=? WHERE id=1", (json.dumps(config),))
        self.log.info("Background monitoring enabled")
        return self.status()

    def stop_monitoring(self):
        with self.lock, closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            config = self.settings(db)
            config["enabled"] = False
            db.execute("UPDATE background_settings SET payload=? WHERE id=1", (json.dumps(config),))
            db.execute("UPDATE background_jobs SET state='cancelled',finished=? WHERE state='queued'", (utc(),))
        self.log.info("Background monitoring stopped; current operation may finish")
        return self.status()

    def reconcile(self, lid):
        if not isinstance(lid, str) or not re.fullmatch(r"[0-9]{9,15}", lid):
            raise ValueError("Invalid listing ID")
        with self.lock, closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT payload FROM stock_sync_journal WHERE id=?", (lid,)).fetchone()
            if row and json.loads(row[0]).get("state") in ("pending", "uncertain", "temu_pending", "temu_uncertain"):
                raise ValueError("Existing stock journal requires manual reconciliation; no retry permitted")
            db.execute("UPDATE background_jobs SET state='reconciled',finished=? WHERE listing_id=? AND state='review'", (utc(), lid))
        return self.status()

    def status(self):
        with closing(self.connect()) as db:
            config = self.settings(db)
            counts = dict(db.execute("SELECT state,COUNT(*) FROM background_jobs GROUP BY state"))
            def job(row):
                return {"listing_id": row[0], "state": row[1], "finished": row[2],
                        "result": json.loads(row[3]) if row[3] else None}
            recent = [job(r) for r in db.execute(
                "SELECT listing_id,state,finished,result FROM background_jobs "
                "WHERE state IN ('done','failed','review') AND finished IS NOT NULL "
                "ORDER BY finished DESC,id DESC LIMIT 100")]
            latest = {r[0]:job(r) for r in db.execute(
                "SELECT listing_id,state,finished,result FROM background_jobs WHERE id IN "
                "(SELECT MAX(id) FROM background_jobs WHERE state IN ('done','failed','review') GROUP BY listing_id)")}
            changes = [job(r) for r in db.execute(
                "SELECT listing_id,state,finished,result FROM background_jobs "
                "WHERE state='done' AND json_type(result,'$.executed')='object' "
                "ORDER BY finished DESC,id DESC LIMIT 100")]
            last_changes = {r[0]:job(r) for r in db.execute(
                "SELECT listing_id,state,finished,result FROM background_jobs WHERE id IN "
                "(SELECT MAX(id) FROM background_jobs WHERE state='done' "
                "AND json_type(result,'$.executed')='object' GROUP BY listing_id)")}
            scoped = [job(r) for r in db.execute(
                "SELECT listing_id,state,finished,result FROM background_jobs WHERE generation=? "
                "AND id IN (SELECT MAX(id) FROM background_jobs WHERE generation=? "
                "AND state IN ('done','failed','review') GROUP BY listing_id)",
                (config.get("generation",""),config.get("generation","")))]
            summary = dict.fromkeys(("checked","available","unavailable","paused","restored","repriced","warning","failed"),0)
            summary["checked"] = sum(r["state"]=="done" for r in scoped)
            summary["failed"] = sum(r["state"]=="failed" for r in scoped)
            for r in scoped:
                result = r["result"] or {}
                state = result.get("status")
                summary["available"] += int(state in ("in_stock","observed_in_stock","restored"))
                summary["unavailable"] += int(state in ("paused","out_of_stock","observed_out_of_stock"))
                summary["warning"] += int(r["state"]=="review" or state in ("unknown","manual_review") or result.get("price_available") is False)
            # Count verified writes during this monitoring session, not merely stock observations.
            for (raw,) in db.execute("SELECT result FROM background_jobs WHERE generation=? "
                                     "AND state='done' AND json_type(result,'$.executed')='object'",
                                     (config.get("generation",""),)):
                change = json.loads(raw)["executed"]
                summary["repriced"] += int(change.get("price_changed") is True)
                if change.get("quantity_changed") is True:
                    summary["paused"] += int(change.get("new_quantity")==0)
                    summary["restored"] += int((change.get("new_quantity") or 0)>0)
            monitored = db.execute("SELECT COUNT(DISTINCT listing_id) FROM background_jobs WHERE generation=? AND state!='cancelled'",
                                   (config.get("generation",""),)).fetchone()[0]
            revision = db.execute("SELECT MAX(finished) FROM background_jobs WHERE state IN ('done','review','failed')").fetchone()[0]
            meta = dict(db.execute("SELECT key,value FROM background_meta"))
        return {"available": self.scheduler is not None, "enabled": config.get("enabled", False),
                "config": config, "counts": counts, "recent": recent, "latest": latest, "changes": changes,
                "last_changes": last_changes, "summary": summary, "monitored": monitored, "revision": revision,
                "last_tick": self.last_tick,
                "last_error": self.last_error, "last_backup": meta.get("last_backup"),
                "backup_name": meta.get("backup_name"), "next_due": config.get("next_due", 0),
                "database_ready": self.ready()}

    def tick(self):
        if self.stopping.is_set() or not self.tick_lock.acquire(blocking=False):
            return
        try:
            self.last_tick = utc()
            if not self.ready():
                self.last_error = "Database not ready; no scheduled operations"
                return
            self._run()
        except Exception as exc:
            self.last_error = type(exc).__name__ + ": background check failed; no blind retry of writes"
            self.log.error("Background tick failed: %s", type(exc).__name__)
        finally:
            self.tick_lock.release()

    def _run(self):
        with self.lock, closing(self.connect()) as db:
            config = self.settings(db)
            waiting = db.execute("SELECT 1 FROM background_jobs WHERE state='queued' LIMIT 1").fetchone()
        if not config.get("enabled"):
            return
        if not waiting and time.time() >= config.get("next_due", 0):
            # Fresh complete seller inventory; failure never produces a partial queue.
            ids = self.refresh()
            with self.lock, closing(self.connect()) as db, db:
                db.execute("BEGIN IMMEDIATE")
                current = self.settings(db)
                if not current.get("enabled") or current["generation"] != config["generation"]:
                    return
                blocked = {r[0] for r in db.execute("SELECT listing_id FROM background_jobs WHERE state='review'")}
                selected = set(config["ids"]) if config["ids"] is not None else None
                for lid in dict.fromkeys(ids):
                    if lid not in blocked and (selected is None or lid in selected):
                        db.execute("INSERT INTO background_jobs(generation,listing_id,state,created) VALUES(?,?,'queued',?)",
                                   (config["generation"], lid, utc()))
                current["next_due"] = time.time() + current["interval"] * 60
                db.execute("UPDATE background_settings SET payload=? WHERE id=1", (json.dumps(current),))
                # Retain all unresolved reviews; bound completed job history.
                db.execute("DELETE FROM background_jobs WHERE state NOT IN ('queued','running','review') AND id < (SELECT COALESCE(MAX(id),0)-10000 FROM background_jobs)")
        deadline = time.monotonic() + 45
        while not self.stopping.is_set() and time.monotonic() < deadline:
            with self.lock, closing(self.connect()) as db, db:
                db.execute("BEGIN IMMEDIATE")
                current = self.settings(db)
                if not current.get("enabled"):
                    return
                job = db.execute("SELECT id,listing_id FROM background_jobs WHERE state='queued' AND generation=? ORDER BY id LIMIT 1",
                                 (current["generation"],)).fetchone()
                if not job:
                    return
                db.execute("UPDATE background_jobs SET state='running' WHERE id=?", (job[0],))
            payload = {"id": job[1], "postal": current["postal"], "confirmed": True,
                       "monitor_only": current["mode"] == "observe"}
            if current["mode"] == "automatic":
                payload["price_markup"] = current["markup"]
            try:
                result = json.loads(self.sync(payload))
                state = "review" if result.get("status") == "manual_review" else "done"
            except StockSyncBusy:
                # No request started. Keep this job queued unless monitoring was stopped.
                with self.lock, closing(self.connect()) as db, db:
                    db.execute("BEGIN IMMEDIATE")
                    latest = self.settings(db)
                    if latest.get("enabled") and latest.get("generation") == current["generation"]:
                        db.execute("UPDATE background_jobs SET state='queued' WHERE id=?", (job[0],))
                    else:
                        db.execute("UPDATE background_jobs SET state='cancelled',finished=? WHERE id=?", (utc(), job[0]))
                return
            except Exception as exc:
                # The underlying mutation journal remains authoritative.
                state, result = "failed", {"status": "error", "message": type(exc).__name__ + ": check failed"}
                with closing(self.connect()) as db:
                    row = db.execute("SELECT payload FROM stock_sync_journal WHERE id=?", (job[1],)).fetchone()
                if row and json.loads(row[0]).get("state") in ("pending", "uncertain", "temu_pending", "temu_uncertain"):
                    state = "review"
            with self.lock, closing(self.connect()) as db, db:
                db.execute("UPDATE background_jobs SET state=?,finished=?,result=? WHERE id=?",
                           (state, utc(), json.dumps(result), job[0]))
            if result.get("executed"):
                self.log.info("Verified update for listing %s", job[1])
            elif state in ("review", "failed"):
                self.log.warning("Listing %s: %s", job[1], state)
            self.last_error = None
            # Yield between listings so pending interactive checks can take the shared lock.
            if self.stopping.wait(2):
                return

    def daily_backup(self):
        try:
            if not self.ready():
                raise RuntimeError("Database not ready")
            with closing(self.connect()) as db:
                row = db.execute("SELECT value FROM background_meta WHERE key='last_backup'").fetchone()
            if row and row[0][:10] == utc()[:10]:
                return
            name = self.backup()
            with closing(self.connect()) as db, db:
                db.executemany("INSERT OR REPLACE INTO background_meta VALUES (?,?)",
                               [("last_backup", utc()), ("backup_name", name)])
            self.log.info("Verified daily SQLite backup completed")
        except Exception as exc:
            self.log.error("Backup failed: %s", type(exc).__name__)
            self.last_error = "Backup failed; inspect logs"

    def start(self):
        from apscheduler.schedulers.background import BackgroundScheduler
        self.scheduler = BackgroundScheduler(timezone=timezone.utc)
        self.scheduler.add_job(self.tick, "interval", seconds=10, id="supplier", max_instances=1,
                               coalesce=True, next_run_time=datetime.now(timezone.utc))
        self.scheduler.add_job(self.daily_backup, "interval", minutes=30, id="backup", max_instances=1,
                               coalesce=True, next_run_time=datetime.now(timezone.utc))
        self.scheduler.start()

    def shutdown(self):
        self.stopping.set()
        if self.scheduler is not None:
            self.scheduler.shutdown(wait=True)
            self.scheduler = None
        for handler in list(self.log.handlers):
            handler.close()
            self.log.removeHandler(handler)
