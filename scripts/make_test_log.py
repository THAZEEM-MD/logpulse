"""Generate a 100,000-line dummy test.log file with INFO, WARN, and ERROR entries."""

import random

TOTAL_LINES = 100_000
LEVELS = ["INFO", "INFO", "INFO", "INFO", "WARN", "ERROR"]
MESSAGES = {
    "INFO": "Request processed successfully (status=200)",
    "WARN": "Slow database query detected (latency=420ms)",
    "ERROR": "Internal server error while handling request (status=500)",
}

with open("test.log", "w", encoding="utf-8") as f:
    for i in range(1, TOTAL_LINES + 1):
        level = random.choice(LEVELS)
        f.write(f"2026-01-01 12:00:{i % 60:02d} [{level}] req_id={i} {MESSAGES[level]}\n")

print(f"Generated test.log with {TOTAL_LINES:,} lines.")
