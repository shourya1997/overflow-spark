"""Explicit schemas. Schema inference would cost an extra pass and hide type drift."""

EVENT_TYPES = ["placed", "shipped", "delivered", "cancelled", "returned"]

# Landing files are JSON. Columns that do not parse become null and the full line is
# kept in _corrupt, so a malformed record is quarantined rather than lost.
RAW_EVENT = """
    event_id STRING, order_id STRING, seller_id STRING, event_type STRING,
    event_ts TIMESTAMP, amount_paise BIGINT, payment_mode STRING, _corrupt STRING
"""

EVENT_COLUMNS = [
    "event_id", "order_id", "seller_id", "event_type", "event_ts", "amount_paise", "payment_mode",
]
