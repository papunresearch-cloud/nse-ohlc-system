"""
===============================================================================
ALERT NOTIFICATION ENGINE (TELEGRAM DIRECT API - STATE EDGE TRIGGERED)
===============================================================================
- Runs during live market hours (09:15 - 15:30 IST) via master.py background thread.
- Tracks state transitions: HIGH_BREAKOUT, LOW_BREAKDOWN, and NORMAL (reset).
- Pure Edge-Triggered Architecture: Dispatches immediate Telegram message on
  EVERY state change (New State != Last Dispatched State).
- No calendar-day lockout (once-a-day logic completely removed).
- Isolated tracking node: /alerts/<CODE>/dispatch
===============================================================================
"""

from datetime import datetime
import requests
import pytz
from firebase_admin import db

from config import (
    TIMEZONE,
    TELEGRAM_BOT_TOKEN,
    TELEGRAM_CHAT_ID,
    logger
)
from firebase_manager import init_firebase, sanitize_key

IST = pytz.timezone(TIMEZONE)


def resolve_telegram_recipients(target_chat_ids: list = None) -> set:
    """Resolves valid numeric Telegram Chat IDs from provided list and config fallback."""
    recipients = set()
    candidates = list(target_chat_ids or [])
    if TELEGRAM_CHAT_ID:
        candidates.append(TELEGRAM_CHAT_ID)

    for cid in candidates:
        clean_cid = str(cid).strip()
        if not clean_cid:
            continue
        digits_only = clean_cid[1:] if clean_cid.startswith("-") else clean_cid
        if digits_only.isdigit() and len(digits_only) >= 5:
            recipients.add(clean_cid)

    return recipients


def _post_telegram_message(recipients: set, message: str, tag: str, timeout: int = 10):
    """Dispatches a Markdown message to all resolved Telegram recipients."""
    if not TELEGRAM_BOT_TOKEN:
        logger.warning(f"[{tag}] TELEGRAM_BOT_TOKEN is not configured. Skipping dispatch.")
        return

    if not recipients:
        logger.warning(f"[{tag}] No valid numeric Telegram Chat IDs found.")
        return

    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    for chat_id in recipients:
        try:
            payload = {
                "chat_id": chat_id,
                "text": message,
                "parse_mode": "Markdown"
            }
            res = requests.post(url, json=payload, timeout=timeout)
            if res.status_code == 200:
                logger.info(f"[{tag}] Delivered to Chat ID {chat_id}")
            else:
                logger.warning(f"[{tag}] Delivery failed for Chat ID {chat_id} (HTTP {res.status_code}): {res.text}")
        except Exception as e:
            logger.error(f"[{tag}] Network error delivering to Chat ID {chat_id}: {e}")


def send_server_lifecycle_alert(
    event_type: str,
    started_at: str,
    stopped_at: str = None,
    running_hours: float = None,
    signal_num: int = None
):
    """Sends a one-time Telegram notification when the Render backend starts or stops."""
    init_firebase()
    active_chat_ids = []
    try:
        alerts_root = db.reference("alerts").get() or {}
        if isinstance(alerts_root, dict):
            contacts_raw = alerts_root.get("whatsapp", {}) or {}
            items = contacts_raw.values() if isinstance(contacts_raw, dict) else (contacts_raw if isinstance(contacts_raw, list) else [])
            for item in items:
                if isinstance(item, dict) and item.get("enabled", True):
                    cid = str(item.get("phone", "")).strip()
                    if cid:
                        active_chat_ids.append(cid)
    except Exception as e:
        logger.warning(f"[SERVER-TELEGRAM] Could not read Firebase alert contacts, using fallback: {e}")

    recipients = resolve_telegram_recipients(active_chat_ids)
    logger.info(f"[SERVER-TELEGRAM] Dispatching {event_type} alert to {len(recipients)} recipient(s)...")

    if event_type == "STARTED":
        prev_stop_line = f"• *Last Stop:* `{stopped_at}`\n" if stopped_at else ""
        message = (
            f"🟢 *RENDER SERVER STARTED*\n\n"
            f"• *Start Time:* `{started_at}`\n"
            f"{prev_stop_line}"
            f"• *Status:* `ONLINE / AWAKE`\n"
        )
    else:
        hrs_str = f"{running_hours:.2f} hrs" if running_hours is not None else "0.00 hrs"
        reason_str = f"Signal {signal_num}" if signal_num is not None else "Graceful Shutdown"
        message = (
            f"🔴 *RENDER SERVER STOPPED*\n\n"
            f"• *Stop Time:* `{stopped_at or 'N/A'}`\n"
            f"• *Start Time:* `{started_at or 'N/A'}`\n"
            f"• *Running Hours:* `{hrs_str}`\n"
            f"• *Reason:* `{reason_str}`\n"
        )

    _post_telegram_message(recipients, message, tag="SERVER-TELEGRAM", timeout=10)


def send_telegram_alert(target_chat_ids: list, stock_code: str, alert_type: str, cmp_val: float, boundary_val: float = None):
    """Sends Markdown formatted alert message via official Telegram Bot API."""
    recipients = resolve_telegram_recipients(target_chat_ids)

    # Visual indicators and formatted message construction
    now_time_str = datetime.now(IST).strftime('%H:%M:%S IST')
    if alert_type == "HIGH_BREAKOUT":
        icon = "🚀"
        signal_title = "HIGH BREAKOUT"
        detail_line = f"• *Target High Limit:* ₹`{boundary_val:.2f}`\n" if boundary_val else ""
    elif alert_type == "LOW_BREAKDOWN":
        icon = "🔻"
        signal_title = "LOW BREAKDOWN"
        detail_line = f"• *Target Low Limit:* ₹`{boundary_val:.2f}`\n" if boundary_val else ""
    else:  # NORMAL / RESET
        icon = "🟢"
        signal_title = "CHANNEL RESET (NORMAL)"
        detail_line = "• *Status:* Price normalized back within preset limits\n"

    message = (
        f"{icon} *STOCK ALERT: {stock_code}*\n\n"
        f"• *Signal:* `{signal_title}`\n"
        f"• *CMP:* ₹`{cmp_val:.2f}`\n"
        f"{detail_line}"
        f"• *Time:* `{now_time_str}`\n"
    )

    _post_telegram_message(recipients, message, tag="ALERT-TELEGRAM", timeout=10)


def evaluate_market_alerts():
    """
    Evaluates current price states against previous dispatch records.
    Triggers on edge transitions: NONE -> HI, NONE -> LO, or HI/LO -> NONE.
    """
    init_firebase()
    try:
        alerts_root = db.reference("alerts").get() or {}
        if not isinstance(alerts_root, dict):
            return

        # 1. Global Master Switch
        if bool(alerts_root.get("master_disable", False)):
            logger.debug("[ALERT-EVAL] Alerts globally disabled (master_disable=True). Skipping pass.")
            return

        # 2. Extract enabled Chat IDs from Firebase alerts configuration
        active_chat_ids = []
        contacts_dict = alerts_root.get("whatsapp", {}) or {}
        if isinstance(contacts_dict, dict):
            for item in contacts_dict.values():
                if isinstance(item, dict) and item.get("enabled", True):
                    cid = str(item.get("phone", "")).strip()
                    if cid.isdigit() and len(cid) in [8, 9, 10]:
                        active_chat_ids.append(cid)

        # Fallback to TELEGRAM_CHAT_ID from config
        if not active_chat_ids and TELEGRAM_CHAT_ID:
            active_chat_ids.append(str(TELEGRAM_CHAT_ID).strip())

        if not active_chat_ids:
            return

        stock_controls = alerts_root.get("stock_controls", {})
        param_snapshot = db.reference("param").get() or {}
        detailed_snapshot = db.reference("watchlist/detailedDb").get() or {}

        for stock_code, param_data in param_snapshot.items():
            if not isinstance(param_data, dict):
                continue

            safe_code = sanitize_key(stock_code)

            # Check per-stock control switch
            stock_cfg = stock_controls.get(safe_code) or stock_controls.get(stock_code) or {}
            if stock_cfg.get("enabled") is False:
                continue

            # Verify CMP
            cmp_val = param_data.get("CMP")
            if cmp_val is None or not isinstance(cmp_val, (int, float)) or cmp_val <= 0:
                continue

            # Retrieve preset boundaries
            stock_details = detailed_snapshot.get(safe_code) or detailed_snapshot.get(stock_code) or {}
            p_high = stock_details.get("preset_high")
            p_low = stock_details.get("preset_low")

            hi_flag = param_data.get("Hi") is True
            lo_flag = param_data.get("Lo") is True

            # Determine the current true state of the stock
            current_state = "NONE"
            boundary_val = 0.0

            if (p_high is not None and cmp_val > float(p_high) and float(p_high) < 9999999) or hi_flag:
                current_state = "HIGH_BREAKOUT"
                boundary_val = float(p_high) if p_high is not None else float(cmp_val)
            elif (p_low is not None and cmp_val < float(p_low) and float(p_low) > 0) or lo_flag:
                current_state = "LOW_BREAKDOWN"
                boundary_val = float(p_low) if p_low is not None else float(cmp_val)

            # Fetch previously dispatched state from isolated node
            stock_dispatch_node = (alerts_root.get(safe_code) or {}).get("dispatch", {})
            last_state = stock_dispatch_node.get("last_signal")

            # First run initialization: if no state is recorded yet and stock is normal, initialize silently
            if last_state is None:
                if current_state == "NONE":
                    db.reference(f"alerts/{safe_code}/dispatch").update({
                        "last_signal": "NONE",
                        "dispatched_price": cmp_val,
                        "updated_at": datetime.now(IST).strftime("%Y-%m-%d %H:%M:%S IST")
                    })
                    continue
                else:
                    # If it boots up already in a breached state, establish baseline as NONE so it triggers
                    last_state = "NONE"

            # Pure Edge Trigger: Execute ONLY on state change
            if current_state != last_state:
                logger.info(f"[ALERT-TRIGGER] State change for {safe_code}: {last_state} -> {current_state} (CMP={cmp_val})")

                # Send Telegram message
                send_telegram_alert(active_chat_ids, safe_code, current_state, cmp_val, boundary_val)

                # Update the dispatched state in Firebase
                db.reference(f"alerts/{safe_code}/dispatch").update({
                    "last_signal": current_state,
                    "dispatched_price": cmp_val,
                    "boundary_value": boundary_val,
                    "updated_at": datetime.now(IST).strftime("%Y-%m-%d %H:%M:%S IST")
                })

    except Exception as e:
        logger.error(f"[ALERT-ENGINE-ERROR] Alert evaluation pass failed: {e}", exc_info=True)