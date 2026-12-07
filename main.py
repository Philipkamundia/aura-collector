# =============================================================================
# AURA — Single-process entry point
# =============================================================================
# Runs the collector and the prediction engine on one server, two threads.
#
# Thread 1 — Collector:   polls the API, records every match to Supabase
# Thread 2 — Predictor:   reads Supabase, sends Telegram alerts pre-kickoff
#
# Both threads share nothing except the database.
# If either thread crashes it is restarted automatically.
# Railway keeps the whole process alive with restartPolicyType = "always".
# =============================================================================

import logging
import os
import signal
import sys
import threading
import time

import config

# Debug: print all env vars that matter at startup
logging.basicConfig(
    level=getattr(logging, config.LOG_LEVEL),
    format=config.LOG_FORMAT,
)
logger = logging.getLogger(__name__)

def _log_env():
    db_url = os.environ.get("DATABASE_URL", "NOT SET")
    # Mask password for log safety
    if db_url and "@" in db_url:
        parts   = db_url.split("@")
        masked  = parts[0].rsplit(":", 1)[0] + ":***@" + parts[1]
    else:
        masked = db_url
    logger.info(f"ENV DATABASE_URL  = {masked}")
    logger.info(f"ENV TELEGRAM_TOKEN set: {bool(os.environ.get('TELEGRAM_BOT_TOKEN'))}")
    logger.info(f"ENV TELEGRAM_CHAT  set: {bool(os.environ.get('TELEGRAM_CHAT_ID'))}")
    logger.info(f"ENV LOG_LEVEL      = {os.environ.get('LOG_LEVEL', 'NOT SET')}")

logging.basicConfig(
    level=getattr(logging, config.LOG_LEVEL),
    format=config.LOG_FORMAT,
)
logger = logging.getLogger(__name__)

RESTART_DELAY = 10   # seconds before restarting a crashed thread


def run_collector():
    """Runs the collector engine. Restarts on any unhandled exception."""
    from collector import Engine
    import database as db_module
    backoff = RESTART_DELAY
    while True:
        try:
            logger.info("[COLLECTOR] Starting…")
            # Clear singleton so a fresh connection is made on restart
            db_module.Database._instances.clear()
            db     = db_module.Database(config.DATABASE_URL)
            engine = Engine(db)
            engine.run()
            backoff = RESTART_DELAY
        except SystemExit:
            logger.info("[COLLECTOR] SystemExit — shutting down.")
            raise
        except Exception as e:
            logger.error(f"[COLLECTOR] Crashed: {e}", exc_info=True)
            logger.info(f"[COLLECTOR] Restarting in {backoff}s…")
            time.sleep(backoff)
            backoff = min(backoff * 2, 60)


def run_predictor():
    """Runs the prediction engine. Restarts on any unhandled exception."""
    from predictor import PredictionEngine
    backoff = RESTART_DELAY
    while True:
        try:
            logger.info("[PREDICTOR] Starting…")
            engine = PredictionEngine()
            engine.run()
            backoff = RESTART_DELAY
        except SystemExit:
            logger.info("[PREDICTOR] SystemExit — shutting down.")
            raise
        except Exception as e:
            logger.error(f"[PREDICTOR] Crashed: {e}", exc_info=True)
            logger.info(f"[PREDICTOR] Restarting in {backoff}s…")
            time.sleep(backoff)
            backoff = min(backoff * 2, 60)


def main():
    logger.info("=" * 60)
    logger.info("AURA — Starting collector + predictor on single server")
    logger.info("=" * 60)
    _log_env()

    # Graceful shutdown on SIGINT / SIGTERM
    shutdown = threading.Event()

    def handle_signal(signum, frame):
        logger.info("Shutdown signal received — stopping.")
        shutdown.set()
        sys.exit(0)

    signal.signal(signal.SIGINT,  handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)

    # Start both threads as daemons so they die with the main process
    collector_thread = threading.Thread(
        target=run_collector,
        name="collector",
        daemon=True,
    )
    predictor_thread = threading.Thread(
        target=run_predictor,
        name="predictor",
        daemon=True,
    )

    collector_thread.start()
    logger.info("[MAIN] Collector thread started.")

    # Give collector 5 seconds to initialise before predictor starts
    # (so the DB schema is ready and the first scan has run)
    time.sleep(5)

    predictor_thread.start()
    logger.info("[MAIN] Predictor thread started.")

    # Keep main thread alive — monitor both threads and log if one dies
    while not shutdown.is_set():
        if not collector_thread.is_alive():
            logger.error("[MAIN] Collector thread died — restarting.")
            collector_thread = threading.Thread(
                target=run_collector, name="collector", daemon=True
            )
            collector_thread.start()

        if not predictor_thread.is_alive():
            logger.error("[MAIN] Predictor thread died — restarting.")
            predictor_thread = threading.Thread(
                target=run_predictor, name="predictor", daemon=True
            )
            predictor_thread.start()

        shutdown.wait(timeout=30)


if __name__ == "__main__":
    main()
