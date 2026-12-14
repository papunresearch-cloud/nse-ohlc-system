"""
MASTER ORCHESTRATOR
- Embedded HTTP server on port 10000 (/health, /start, /stop, /sync, /auto-sync-screener, /sync-screener-upload).
- Real-time command bus listener via Firebase /system_commands/stock_event.
- Immediate targeted OHLC initialization (historical + live 0) and /param calculation for additions.
- Admin-level targeted database purge (/stocks, /param, and /display_list/stocks) on deletion.
- Dynamic stock discovery using get_stocklist_mapping(force_reconcile=True).
- Pre-market sync window (08:00–08:30 IST) with 5-minute retry intervals.
- Live market updates (CHILD-2) and parameter calculations.
"""
import os
import sys
import time
import signal
import threading
import json
import shutil
from pathlib import Path
from urllib.parse import urlparse
from http.server import HTTPServer, BaseHTTPRequestHandler
from datetime import datetime, date, time as dt_time, timedelta
import pytz

from config import (
    TIMEZONE,
    LIVE_UPDATE_INTERVAL_SEC,
    SYNC_RETRY_INTERVAL_SEC,
    SYNC_WINDOW_START_HOUR,
    SYNC_WINDOW_START_MIN,
    SYNC_WINDOW_DEADLINE_HOUR,
    SYNC_WINDOW_DEADLINE_MIN,
    PULSE_VALIDITY_SEC,
    TARGET_OHLC_COUNT,
    HISTORICAL_START_INDEX,
    logger
)

try:
    from config import PARAM_UPDATE_INTERVAL_SEC
except ImportError:
    PARAM_UPDATE_INTERVAL_SEC = 900

from firebase_admin import db
from firebase_manager import (
    init_firebase,
    sanitize_key,
    get_stocklist_mapping,
    reconcile_stocklist_with_watchlist,
    get_stock_ohlc,
    clear_live_candle
)
from market_calendar import MarketCalendar
from sync_child import sync_historical_script
from live_child import update_live_script
from yahoo_manager import get_latest_available_trading_date
from alert_notifier import send_server_lifecycle_alert

def add_minutes_to_time(t: dt_time, minutes: int) -> dt_time:
    dt = datetime.combine(date.today(), t) + timedelta(minutes=minutes)
    return dt.time()

def subtract_minutes_from_time(t: dt_time, minutes: int) -> dt_time:
    dt = datetime.combine(date.today(), t) - timedelta(minutes=minutes)
    return dt.time()

# Parameter calculation functions
try:
    from parameter import update_all_parameters, calculate_single_script_parameters
except ImportError:
    from parameter import update_all_parameters
    calculate_single_script_parameters = None

# Screener Pipeline ETL runner
try:
    from RUN_PIPELINE import main as run_screener_pipeline
except ImportError:
    try:
        from basic import run_pipeline as run_screener_pipeline
    except ImportError:
        try:
            from BASIC import run_pipeline as run_screener_pipeline
        except ImportError:
            run_screener_pipeline = None
            logger.warning("[WARNING] Screener ETL script not found. Pipeline sync will be unavailable.")

# Auto-sync worker helper
try:
    from screener_auto_worker import execute_auto_screener_sync
except ImportError:
    execute_auto_screener_sync = None
    logger.warning("[WARNING] screener_auto_worker.py not found. Auto-sync will be unavailable.")

IST = pytz.timezone(TIMEZONE)
_keep_running = True
_shutdown_signal = None
_screener_lock = threading.Lock()


# =====================================================================
# HARDWARE-STYLE FLIP-FLOP & PULSE BUS
# =====================================================================
class SystemStateBus:
    def __init__(self):
        self.lock = threading.Lock()
        self.power_latched_on = True
        self.pulse_sync_time = 0.0

    def trigger_pulse(self, command: str):
        now = time.time()
        with self.lock:
            if command == "START":
                self.power_latched_on = True
                logger.info("[SIGNAL] START pulse captured -> Flip-flop latched ON.")
            elif command == "STOP":
                self.power_latched_on = False
                logger.warning("[SIGNAL] STOP pulse captured -> Flip-flop latched OFF.")
            elif command == "SYNC":
                self.pulse_sync_time = now
                logger.info("[SIGNAL] MANUAL SYNC pulse captured -> Immediate sync scheduled.")

    def check_and_clear_manual_sync(self) -> bool:
        now = time.time()
        with self.lock:
            if (now - self.pulse_sync_time) <= PULSE_VALIDITY_SEC:
                self.pulse_sync_time = 0.0
                return True
        return False

    def is_power_on(self) -> bool:
        with self.lock:
            return self.power_latched_on


STATE_BUS = SystemStateBus()


# =====================================================================
# BACKGROUND ASYNC WORKERS
# =====================================================================
def dispatch_auto_screener_sync_job(database_date: str = None):
    """Runs automated proxy download + ETL pipeline in a background thread."""
    if not execute_auto_screener_sync:
        logger.error("[AUTO-SYNC] Cannot run auto sync: screener_auto_worker is not loaded.")
        return

    if not _screener_lock.acquire(blocking=False):
        logger.warning("[AUTO-SYNC] A screener sync is already active.")
        return

    def worker():
        try:
            logger.info("[AUTO-SYNC] Commencing automated proxy export and sync...")
            execute_auto_screener_sync(database_date=database_date)
            logger.info("[AUTO-SYNC] Automated sync job finished successfully.")
        except Exception as e:
            logger.error(f"[AUTO-SYNC] Job failed: {e}", exc_info=True)
        finally:
            _screener_lock.release()

    threading.Thread(target=worker, daemon=True).start()


def dispatch_manual_screener_sync_job(csv_bytes: bytes, database_date: str = None):
    """Handles manual uploaded CSV execution, runs pipeline, updates telemetry, and cleans up."""
    if not run_screener_pipeline:
        logger.error("[MANUAL-SYNC] Cannot run pipeline: Screener ETL runner is not loaded.")
        return

    if not _screener_lock.acquire(blocking=False):
        logger.warning("[MANUAL-SYNC] A screener sync is already active.")
        return

    def worker():
        root_screener = Path.cwd() / "screener.csv"
        now_ist = datetime.now(IST)
        effective_date = database_date or now_ist.strftime("%Y-%m-%d")

        try:
            # 1. Write uploaded bytes directly to root screener.csv
            with open(root_screener, "wb") as f:
                f.write(csv_bytes)
            logger.info(f"[MANUAL-SYNC] Uploaded screener.csv saved ({len(csv_bytes)} bytes).")

            # 2. Run Screener ETL pipeline
            logger.info("[MANUAL-SYNC] Executing Screener ETL pipeline...")
            run_screener_pipeline()
            logger.info("[MANUAL-SYNC] Pipeline stages finished successfully.")

            # 3. Update health telemetry
            now_ist_str = now_ist.strftime("%Y-%m-%d %H:%M:%S IST")
            db.reference("system_status/screener_sync").update({
                "Date of database data": effective_date,
                "last_screener_db": now_ist_str,
                "last_sync_time": now_ist_str,
                "status": "SUCCESS",
                "sync_source": "MANUAL_UPLOAD"
            })
            logger.info(f"[MANUAL-SYNC] Health status updated: Last Screener DB -> {now_ist_str}")

        except Exception as e:
            logger.error(f"[MANUAL-SYNC] Manual sync failed: {e}", exc_info=True)
            try:
                db.reference("system_status/screener_sync").update({
                    "status": f"FAILED: {str(e)[:100]}",
                    "last_error_time": datetime.now(IST).strftime("%Y-%m-%d %H:%M:%S IST")
                })
            except Exception:
                pass
        finally:
            # 4. Clean up temporary screener.csv
            try:
                if root_screener.exists():
                    root_screener.unlink()
                logger.info("[MANUAL-SYNC] Local temporary screener.csv cleaned successfully.")
            except Exception as clean_err:
                logger.warning(f"[MANUAL-SYNC] Cleanup warning: {clean_err}")
            _screener_lock.release()

    threading.Thread(target=worker, daemon=True).start()


# =====================================================================
# HTTP PULSE RECEIVER & COMMAND SERVER
# =====================================================================
class PulseCommandServer(BaseHTTPRequestHandler):
    def _apply_cors_headers(self):
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, HEAD, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "*")

    def do_OPTIONS(self):
        self.send_response(204)
        self._apply_cors_headers()
        self.end_headers()

    def do_HEAD(self):
        self.send_response(200)
        self._apply_cors_headers()
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.send_header("Content-Length", "0")
        self.end_headers()

    def do_GET(self):
        parsed_url = urlparse(self.path)
        path = parsed_url.path.lower().strip()
        state_str = "ON" if STATE_BUS.is_power_on() else "OFF"

        if path in ("/health", "/ping"):
            self._send_resp(200, f"OK - State: {state_str}\n")
        elif path in ("/start", "/api/start"):
            STATE_BUS.trigger_pulse("START")
            self._send_resp(200, "START latched ON.\n")
        elif path in ("/stop", "/api/stop"):
            STATE_BUS.trigger_pulse("STOP")
            self._send_resp(200, "STOP latched OFF.\n")
        elif path in ("/sync", "/api/sync"):
            STATE_BUS.trigger_pulse("SYNC")
            self._send_resp(200, "MANUAL SYNC triggered.\n")
        elif path in ("/auto-sync-screener", "/api/auto-sync-screener"):
            dispatch_auto_screener_sync_job()
            self._send_json_resp(200, {"status": "started", "message": "Automated Screener download and sync initiated."})
        else:
            self._send_resp(200, f"State: {state_str}\n")

    def do_POST(self):
        parsed_url = urlparse(self.path)
        path = parsed_url.path.lower().strip()

        # Handle Manual CSV File Upload (multipart/form-data)
        if path in ("/sync-screener-upload", "/api/sync-screener-upload"):
            try:
                content_type = self.headers.get("Content-Type", "")
                content_length = int(self.headers.get("Content-Length", 0))

                if "multipart/form-data" not in content_type:
                    self._send_json_resp(400, {"error": "Expected multipart/form-data"})
                    return

                # Extract multipart boundary delimiter
                boundary_marker = content_type.split("boundary=")[-1].strip().strip('"').encode("utf-8")
                body_bytes = self.rfile.read(content_length)

                parts = body_bytes.split(b"--" + boundary_marker)
                uploaded_csv = None
                database_date = None

                for part in parts:
                    if b'name="file"' in part:
                        # Extract binary body after header boundary
                        header_and_data = part.split(b"\r\n\r\n", 1)
                        if len(header_and_data) == 2:
                            file_bytes = header_and_data[1]
                            if file_bytes.endswith(b"\r\n"):
                                file_bytes = file_bytes[:-2]
                            uploaded_csv = file_bytes

                    elif b'name="database_date"' in part:
                        header_and_data = part.split(b"\r\n\r\n", 1)
                        if len(header_and_data) == 2:
                            val = header_and_data[1].split(b"\r\n")[0].decode("utf-8", errors="ignore").strip()
                            database_date = val

                if not uploaded_csv:
                    self._send_json_resp(400, {"error": "No file received in upload payload"})
                    return

                dispatch_manual_screener_sync_job(csv_bytes=uploaded_csv, database_date=database_date)
                self._send_json_resp(200, {"status": "started", "message": "Manual CSV uploaded. ETL pipeline started."})
                return

            except Exception as e:
                logger.error(f"[MANUAL-SYNC] Upload route error: {e}", exc_info=True)
                self._send_json_resp(500, {"error": f"Upload processing failed: {str(e)}"})
                return

        # Parse JSON body for other commands
        content_length = int(self.headers.get("Content-Length", 0))
        payload_data = {}
        if content_length > 0:
            try:
                body = self.rfile.read(content_length).decode("utf-8")
                payload_data = json.loads(body)
            except Exception:
                pass

        if path in ("/auto-sync-screener", "/api/auto-sync-screener"):
            target_date = payload_data.get("database_date")
            dispatch_auto_screener_sync_job(database_date=target_date)
            self._send_json_resp(200, {"status": "started", "message": "Automated Screener download & sync initiated."})
        elif path in ("/sync", "/api/sync"):
            STATE_BUS.trigger_pulse("SYNC")
            self._send_resp(200, "MANUAL SYNC triggered via POST.\n")
        elif path in ("/start", "/api/start"):
            STATE_BUS.trigger_pulse("START")
            self._send_resp(200, "START latched ON.\n")
        elif path in ("/stop", "/api/stop"):
            STATE_BUS.trigger_pulse("STOP")
            self._send_resp(200, "STOP latched OFF.\n")
        else:
            self.send_response(404)
            self._apply_cors_headers()
            self.end_headers()

    def _send_resp(self, code: int, message: str):
        payload = message.encode("utf-8")
        self.send_response(code)
        self._apply_cors_headers()
        self.send_header("Cache-Control", "no-store, no-cache, must-revalidate, max-age=0")
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def _send_json_resp(self, code: int, data: dict):
        payload = json.dumps(data).encode("utf-8")
        self.send_response(code)
        self._apply_cors_headers()
        self.send_header("Cache-Control", "no-store, no-cache, must-revalidate, max-age=0")
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def log_message(self, format, *args):
        return


def start_http_listener():
    port = int(os.environ.get("PORT", 10000))
    server = HTTPServer(("0.0.0.0", port), PulseCommandServer)
    logger.info(f"[HTTP] Command server listening on 0.0.0.0:{port}")
    threading.Thread(target=server.serve_forever, daemon=True).start()


def handle_shutdown(signum, frame):
    global _keep_running, _shutdown_signal
    logger.info(f"Signal ({signum}) caught. Terminating Master gracefully...")
    _shutdown_signal = signum
    _keep_running = False


signal.signal(signal.SIGINT, handle_shutdown)
signal.signal(signal.SIGTERM, handle_shutdown)


# =====================================================================
# MASTER ORCHESTRATOR
# =====================================================================
class MasterOrchestrator:
    def __init__(self):
        init_firebase()
        self.calendar = MarketCalendar()

        self.last_planned_date = None
        self.is_today_trading_day = False
        self.sync_audit_reported_today = False

        self.last_sync_attempt_time = 0.0
        self.last_live_update_time = 0.0
        self.last_param_calc_time = 0.0
        self.last_heartbeat_time = 0.0
        self.last_command_ts = time.time() * 1000
        self.server_start_epoch = 0.0
        self.server_start_ist = ""
        self.instance_id = f"{int(time.time())}-{os.getpid()}"

        self.post_market_sync_done = False
        self.post_market_screener_done = False
        self.post_market_param_done = False

        self.script_status = {}

    def purge_live_candles(self):
        """Clears temporary intraday node 0 across stocks after official session is locked in node 1."""
        logger.info("[POST-MARKET] Purging intraday live node 0 across database...")
        cleared = 0
        for name in list(self.script_status.keys()):
            try:
                safe_key = sanitize_key(name)
                if safe_key:
                    clear_live_candle(safe_key)
                    cleared += 1
            except Exception as e:
                logger.debug(f"[POST-MARKET] Failed to clear node 0 for {name}: {e}")
        logger.info(f"[POST-MARKET] Cleared node 0 for {cleared} stocks.")

    def record_server_start(self):
        """Records server startup timestamp to Firebase and sends a one-time Telegram alert."""
        self.server_start_epoch = time.time()
        self.server_start_ist = datetime.now(IST).strftime("%Y-%m-%d %H:%M:%S IST")
        prev_stop_time = None

        try:
            existing = db.reference("system_status").get() or {}
            if isinstance(existing, dict):
                prev_stop_time = existing.get("last_stop_time")

            db.reference("system_status").update({
                "backend_power": "RUNNING",
                "active_instance_id": self.instance_id,
                "last_start_time": self.server_start_ist,
                "start_epoch": self.server_start_epoch,
                "last_heartbeat": self.server_start_ist,
                "heartbeat_epoch": self.server_start_epoch
            })
            self.last_heartbeat_time = self.server_start_epoch
            logger.info(f"[LIFECYCLE] Server start recorded -> {self.server_start_ist}")
        except Exception as e:
            logger.error(f"[LIFECYCLE] Failed to record server start: {e}")

        threading.Thread(
            target=send_server_lifecycle_alert,
            kwargs={
                "event_type": "STARTED",
                "started_at": self.server_start_ist,
                "stopped_at": prev_stop_time
            },
            daemon=True
        ).start()

    def record_server_stop(self):
        """Records server stop timestamp and running hours to Firebase and sends a one-time Telegram alert."""
        stop_epoch = time.time()
        stop_ist_str = datetime.now(IST).strftime("%Y-%m-%d %H:%M:%S IST")
        running_hours = round(max(0.0, (stop_epoch - self.server_start_epoch) / 3600.0), 2) if self.server_start_epoch else 0.0

        try:
            existing = db.reference("system_status").get() or {}
            active_id = existing.get("active_instance_id") if isinstance(existing, dict) else None
            is_superseded = bool(active_id and active_id != self.instance_id)

            update_payload = {
                "last_stop_time": stop_ist_str,
                "stop_epoch": stop_epoch,
                "last_running_hours": running_hours
            }
            if not is_superseded:
                update_payload["backend_power"] = "STOPPED"

            db.reference("system_status").update(update_payload)
            logger.info(
                f"[LIFECYCLE] Server stop recorded -> {stop_ist_str} "
                f"(Running: {running_hours:.2f} hrs, superseded={is_superseded})"
            )
        except Exception as e:
            logger.error(f"[LIFECYCLE] Failed to record server stop: {e}")

        send_server_lifecycle_alert(
            event_type="STOPPED",
            started_at=self.server_start_ist,
            stopped_at=stop_ist_str,
            running_hours=running_hours,
            signal_num=_shutdown_signal
        )

    def record_heartbeat(self):
        try:
            now_epoch = time.time()
            now_ist_str = datetime.now(IST).strftime("%Y-%m-%d %H:%M:%S IST")
            power_status = "RUNNING" if STATE_BUS.is_power_on() else "STOPPED"

            db.reference("system_status").update({
                "backend_power": power_status,
                "last_heartbeat": now_ist_str,
                "heartbeat_epoch": now_epoch
            })
            self.last_heartbeat_time = now_epoch
            logger.info(f"[HEARTBEAT] Telemetry updated -> {now_ist_str}")
        except Exception as e:
            logger.error(f"[HEARTBEAT] Failed to update telemetry: {e}")

    def check_stock_event_trigger(self) -> tuple[bool, dict]:
        try:
            cmd = db.reference("system_commands/stock_event").get()
            if isinstance(cmd, dict):
                ts = float(cmd.get("timestamp", 0))
                if ts > self.last_command_ts:
                    self.last_command_ts = ts
                    return True, cmd
        except Exception as e:
            logger.error(f"[EVENT] Error reading stock_event: {e}")
        return False, {}

    def handle_stock_addition(self, stock_name: str, ticker: str):
        safe_key = sanitize_key(stock_name)
        resolved_ticker = ticker or f"{safe_key}.NS"
        logger.info(f"[EVENT-HANDLER] ADD received for '{safe_key}' ({resolved_ticker}). Initiating instant sync...")

        self.replan_daily_routine()
        success, msg = sync_historical_script(safe_key, resolved_ticker, gap_trading_days=300, calendar=self.calendar)
        if success:
            logger.info(f"[EVENT-HANDLER] Historical 300 bars seeded for {safe_key}: {msg}")
            try:
                update_live_script(safe_key, resolved_ticker)
                logger.info(f"[EVENT-HANDLER] Live index 0 initialized for {safe_key}.")
            except Exception as e:
                logger.warning(f"[EVENT-HANDLER] Live index 0 init error for {safe_key}: {e}")

            if calculate_single_script_parameters:
                try:
                    logger.info(f"[EVENT-HANDLER] Triggering parameter calculation for {safe_key}...")
                    param_success = calculate_single_script_parameters(safe_key)
                    if param_success:
                        logger.info(f"[EVENT-HANDLER] /param/{safe_key} successfully populated! ✅")
                except Exception as p_err:
                    logger.error(f"[EVENT-HANDLER] Parameter calculation failed for {safe_key}: {p_err}")
        else:
            logger.error(f"[EVENT-HANDLER] Historical sync failed for {safe_key}: {msg}")

    def handle_stock_deletion(self, stock_name: str):
        safe_key = sanitize_key(stock_name)
        logger.info(f"[EVENT-HANDLER] DELETE received for '{safe_key}'. Commencing admin purge...")

        try:
            db.reference(f"stocks/{safe_key}").delete()
            logger.info(f"[EVENT-HANDLER] Successfully purged /stocks/{safe_key}")
        except Exception as e:
            logger.error(f"[EVENT-HANDLER] Failed to delete /stocks/{safe_key}: {e}")

        try:
            db.reference(f"param/{safe_key}").delete()
            logger.info(f"[EVENT-HANDLER] Successfully purged /param/{safe_key}")
        except Exception as e:
            logger.error(f"[EVENT-HANDLER] Failed to delete /param/{safe_key}: {e}")

        try:
            db.reference(f"display_list/stocks/{safe_key}").delete()
            logger.info(f"[EVENT-HANDLER] Successfully purged /display_list/stocks/{safe_key}")
        except Exception as e:
            logger.error(f"[EVENT-HANDLER] Failed to delete display_list entry for {safe_key}: {e}")

        self.replan_daily_routine()

    def run(self):
        logger.info("==================================================")
        logger.info("NSE EQUITY OHLC DATABASE MAINTENANCE ACTIVE")
        logger.info("==================================================")

        self.replan_daily_routine()
        self.record_server_start()

        threading.Thread(target=self.execute_historical_sync, kwargs={"is_manual": False}, daemon=True).start()

        while _keep_running:
            try:
                now_epoch = time.time()
                now_ist = datetime.now(IST)
                today_date = now_ist.date()
                now_time = now_ist.time()

                if (now_epoch - self.last_heartbeat_time) >= 300:
                    self.record_heartbeat()

                has_event, event_payload = self.check_stock_event_trigger()
                if has_event:
                    action = event_payload.get("action")
                    stock = event_payload.get("stock")
                    ticker = event_payload.get("ticker", "")

                    if action == "ADD" and stock:
                        threading.Thread(target=self.handle_stock_addition, args=(stock, ticker), daemon=True).start()
                    elif action == "DELETE" and stock:
                        threading.Thread(target=self.handle_stock_deletion, args=(stock,), daemon=True).start()
                    continue

                if STATE_BUS.check_and_clear_manual_sync():
                    logger.info("[OVERRIDE PULSE] Immediate sync commanded. Running reconciliation...")
                    self.replan_daily_routine()
                    threading.Thread(target=self.execute_historical_sync, kwargs={"is_manual": True}, daemon=True).start()
                    continue

                if not STATE_BUS.is_power_on():
                    time.sleep(5)
                    continue

                if self.last_planned_date != today_date:
                    self.replan_daily_routine()

                if not self.is_today_trading_day:
                    time.sleep(5)
                    continue

                # Derive dynamic session schedule (Regular vs Muhurat vs Override)
                session_window = self.calendar.get_trading_session_window(today_date)
                if session_window:
                    start_time, end_time, session_name = session_window
                    if start_time == dt_time(9, 15):
                        sync_start = dt_time(SYNC_WINDOW_START_HOUR, SYNC_WINDOW_START_MIN)
                        sync_cutoff = dt_time(SYNC_WINDOW_DEADLINE_HOUR, SYNC_WINDOW_DEADLINE_MIN)
                    else:
                        sync_start = subtract_minutes_from_time(start_time, 60)
                        sync_cutoff = subtract_minutes_from_time(start_time, 15)

                    t_post_sync = add_minutes_to_time(end_time, 30)      # 16:00 for regular
                    t_post_screener = add_minutes_to_time(end_time, 45)  # 16:15 for regular
                    t_post_param = add_minutes_to_time(end_time, 60)     # 16:30 for regular
                else:
                    sync_start = dt_time(SYNC_WINDOW_START_HOUR, SYNC_WINDOW_START_MIN)
                    sync_cutoff = dt_time(SYNC_WINDOW_DEADLINE_HOUR, SYNC_WINDOW_DEADLINE_MIN)
                    t_post_sync = dt_time(16, 0)
                    t_post_screener = dt_time(16, 15)
                    t_post_param = dt_time(16, 30)

                # Pre-Market Sync Window
                if sync_start <= now_time < sync_cutoff:
                    has_unsynced = any(not s["synced"] for s in self.script_status.values())
                    if has_unsynced and (now_epoch - self.last_sync_attempt_time >= SYNC_RETRY_INTERVAL_SEC):
                        logger.info("[SCHEDULE] Pre-market sync window active. Retrying unsynced scripts...")
                        self.execute_historical_sync(is_manual=False)
                        self.last_sync_attempt_time = now_epoch

                if now_time >= sync_cutoff and not self.sync_audit_reported_today:
                    self.log_detailed_sync_audit()
                    self.sync_audit_reported_today = True

                self.calendar.refresh_calendar()
                status, _ = self.calendar.get_market_status()

                # Live Market Hours
                if status == "LIVE":
                    if (now_epoch - self.last_live_update_time) >= LIVE_UPDATE_INTERVAL_SEC:
                        self.execute_live_updates()
                        self.last_live_update_time = now_epoch

                    if (now_epoch - self.last_param_calc_time) >= PARAM_UPDATE_INTERVAL_SEC:
                        active_synced = [name for name, meta in self.script_status.items() if meta["synced"]]
                        if active_synced:
                            update_all_parameters(active_synced)
                        self.last_param_calc_time = now_epoch

                # Post-Market Automation Pipeline (16:00 -> 16:15 -> 16:30 -> 16:35)
                if status == "CLOSED":
                    # Step 1: 16:00 IST - Sync Official Closing Candles into /stocks/<CODE>/1
                    if now_time >= t_post_sync and not self.post_market_sync_done:
                        logger.info(f"[POST-MARKET] Triggering 16:00 Post-Market Historical Sync for {today_date}...")
                        self.post_market_sync_done = True
                        def _run_post_sync():
                            self.execute_historical_sync(is_manual=True)
                            self.purge_live_candles()
                            logger.info("[POST-MARKET] 16:00 Historical Sync and node 0 cleanup completed. ✅")
                        threading.Thread(target=_run_post_sync, daemon=True).start()

                    # Step 2: 16:15 IST - Auto-Run Screener Sync (G, F, T scores)
                    if now_time >= t_post_screener and not self.post_market_screener_done:
                        logger.info(f"[POST-MARKET] Triggering 16:15 Screener Auto-Sync for {today_date}...")
                        self.post_market_screener_done = True
                        dispatch_auto_screener_sync_job()

                    # Step 3: 16:30 IST - Auto-Run Param Calc (Bind official close + Screener scores into /param)
                    if now_time >= t_post_param and not self.post_market_param_done:
                        logger.info(f"[POST-MARKET] Triggering 16:30 Param Calc for {today_date}...")
                        self.post_market_param_done = True
                        def _run_post_param():
                            update_all_parameters()
                            logger.info("[POST-MARKET] 16:30 Parameter calculation completed. ✅")
                            # Step 4: 16:35 IST - Lock system status
                            try:
                                db.reference("system_status").update({
                                    "daily_cycle": "VERIFIED_LOCKED",
                                    "last_verified_at": datetime.now(IST).strftime("%Y-%m-%d %H:%M:%S IST")
                                })
                                logger.info("[POST-MARKET] 16:35 System verified & locked for night/weekend. 🔒")
                            except Exception as lock_err:
                                logger.warning(f"[POST-MARKET] Failed to record locked status: {lock_err}")
                        threading.Thread(target=_run_post_param, daemon=True).start()

                time.sleep(5)

            except Exception as e:
                logger.critical(f"Unhandled exception in master loop: {e}", exc_info=True)
                time.sleep(5)

        self.record_server_stop()
        logger.info("Master orchestrator stopped cleanly.")

    def replan_daily_routine(self):
        now_ist = datetime.now(IST)
        today = now_ist.date()
        self.calendar.refresh_calendar()

        self.is_today_trading_day = self.calendar.is_trading_day(today)
        self.last_planned_date = today
        self.sync_audit_reported_today = False
        self.post_market_sync_done = False
        self.post_market_screener_done = False
        self.post_market_param_done = False

        stock_map = get_stocklist_mapping(force_reconcile=True)
        new_status = {}
        for name, ticker in stock_map.items():
            if name in self.script_status and self.script_status[name]["synced"]:
                new_status[name] = self.script_status[name]
                new_status[name]["ticker"] = ticker
            else:
                new_status[name] = {
                    "synced": False,
                    "last_attempt_at": None,
                    "error": "Awaiting daily sync",
                    "ticker": ticker
                }

        self.script_status = new_status
        status_label = "TRADING SESSION" if self.is_today_trading_day else "NON-TRADING DAY (Closed)"
        logger.info(f"[PLANNER] Plan for {today} IST refreshed: {status_label} ({len(self.script_status)} stocks)")

    def execute_historical_sync(self, is_manual: bool = False):
        now_str = datetime.now(IST).strftime("%Y-%m-%d %H:%M:%S")

        for name, meta in list(self.script_status.items()):
            if not _keep_running:
                break
            if not STATE_BUS.is_power_on() and not is_manual:
                break

            if meta["synced"] and not is_manual:
                continue

            meta["last_attempt_at"] = now_str
            ticker = meta["ticker"]

            try:
                gap = self._calculate_script_gap(name, ticker)
                if gap == 0:
                    meta["synced"] = True
                    meta["error"] = None
                    logger.info(f"[{name}] Index 1 matches latest exchange session. Synced.")
                    continue

                success, msg = sync_historical_script(name, ticker, gap_trading_days=gap, calendar=self.calendar)

                if success:
                    meta["synced"] = True
                    meta["error"] = None
                    logger.info(f"[{name}] Sync successful: {msg}")
                    try:
                        update_live_script(name, ticker)
                    except Exception as live_err:
                        logger.warning(f"[{name}] Live candle init skipped: {live_err}")
                else:
                    meta["synced"] = False
                    meta["error"] = msg
                    logger.warning(f"[{name}] Sync incomplete: {msg}")

            except Exception as e:
                meta["synced"] = False
                meta["error"] = f"Exception: {str(e)}"
                logger.error(f"Sync fault caught for [{name}]: {e}", exc_info=True)

        try:
            synced_count = len([k for k, v in self.script_status.items() if v["synced"]])
            total_count = len(self.script_status)
            db.reference("system_status/sync_data").update({
                "last_sync_time": datetime.now(IST).strftime("%Y-%m-%d %H:%M:%S IST"),
                "total_registered": total_count,
                "synced_count": synced_count,
                "status": "VERIFIED" if (total_count > 0 and synced_count == total_count) else "IDLE"
            })
        except Exception:
            pass

    def _calculate_script_gap(self, display_name: str, ticker: str) -> int:
        existing_ohlc = get_stock_ohlc(display_name)
        if not existing_ohlc or not isinstance(existing_ohlc, dict):
            return TARGET_OHLC_COUNT

        idx1 = existing_ohlc.get("1")
        if not idx1 or "date" not in idx1:
            return TARGET_OHLC_COUNT

        try:
            latest_fb_date = datetime.strptime(str(idx1["date"]), "%Y-%m-%d").date()
        except ValueError:
            return TARGET_OHLC_COUNT

        latest_yahoo_date = get_latest_available_trading_date(ticker)
        if not latest_yahoo_date:
            return 0

        return self.calendar.get_trading_day_gap(latest_fb_date, latest_yahoo_date)

    def execute_live_updates(self):
        logger.info("[CHILD-2] Starting 5-minute live update cycle...")
        updated_count = 0

        for name, meta in self.script_status.items():
            if not _keep_running or not STATE_BUS.is_power_on():
                break

            if not meta["synced"]:
                continue

            try:
                update_live_script(name, meta["ticker"])
                updated_count += 1
            except Exception as e:
                logger.error(f"[{name}] Live update failed: {e}", exc_info=True)

        try:
            db.reference("system_status/live_data").update({
                "last_update_time": datetime.now(IST).strftime("%Y-%m-%d %H:%M:%S IST"),
                "tickers_updated": updated_count,
                "status": "STREAMING"
            })
        except Exception:
            pass

    def log_detailed_sync_audit(self):
        synced = [k for k, v in self.script_status.items() if v["synced"]]
        unsynced = [k for k, v in self.script_status.items() if not v["synced"]]

        logger.info("=" * 85)
        logger.info("                   SCRIPT-WISE SYNCHRONIZATION AUDIT REPORT")
        logger.info("=" * 85)
        logger.info(f"Total: {len(self.script_status)} | Synced: {len(synced)} | Failed/Unsynced: {len(unsynced)}")

        if synced:
            logger.info("[ACTIVE / SYNCHRONIZED SCRIPTS]")
            for s in synced:
                logger.info(f"  ✓ {s:<24} | Synced At: {self.script_status[s]['last_attempt_at']}")

        if unsynced:
            logger.error("[ISOLATED / UNSYNCHRONIZED SCRIPTS - DATABASE SYNCH ERROR]")
            for u in unsynced:
                info = self.script_status[u]
                logger.error(f"  ✗ {u:<24} | Last Attempt: {info['last_attempt_at']} | Error: {info['error']}")
        else:
            logger.info("All registered stocks successfully synchronized. Live updater ready.")
        logger.info("=" * 85)


if __name__ == "__main__":
    start_http_listener()
    orchestrator = MasterOrchestrator()
    orchestrator.run()