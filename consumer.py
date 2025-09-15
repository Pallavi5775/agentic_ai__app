from confluent_kafka import Consumer
import json
import psycopg2  # PostgreSQL
from influxdb_client import InfluxDBClient, Point, WritePrecision
from datetime import datetime

# ---------------------------
# PostgreSQL Connection
# ---------------------------
pg_conn = psycopg2.connect(
    host="localhost",
    database="development_products",
    user="postgres",
    password="12345"
)
pg_cursor = pg_conn.cursor()

def write_to_postgres(data):
    """
    Insert normalized & enriched event into Postgres
    """
    query = """
    INSERT INTO market_events
    (symbol, asset_type,
     daily_close, daily_open, daily_high, daily_low, daily_volume,
     momentum, pct_change, signal,
     source_time, event_time)
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())
    ON CONFLICT (symbol, event_time) DO UPDATE
    SET daily_close  = EXCLUDED.daily_close,
        daily_open   = EXCLUDED.daily_open,
        daily_high   = EXCLUDED.daily_high,
        daily_low    = EXCLUDED.daily_low,
        daily_volume = EXCLUDED.daily_volume,
        momentum     = EXCLUDED.momentum,
        pct_change   = EXCLUDED.pct_change,
        signal       = EXCLUDED.signal,
        source_time  = EXCLUDED.source_time,
        updated_at   = NOW();
    """
    pg_cursor.execute(
        query,
        (
            data["symbol"],
            data["assetType"],

            # Daily bar values
            data.get("dailyBar", {}).get("c", 0),
            data.get("dailyBar", {}).get("o", 0),
            data.get("dailyBar", {}).get("h", 0),
            data.get("dailyBar", {}).get("l", 0),
            data.get("dailyBar", {}).get("v", 0),

            # Enrichment fields
            data.get("momentum", 0),
            data.get("pct_change", 0),
            data.get("signal", "HOLD"),

            # Original source timestamp
            data.get("dailyBar", {}).get("t")
        )
    )
    pg_conn.commit()

# ---------------------------
# InfluxDB Connection
# ---------------------------
influx_client = InfluxDBClient(
    url="http://localhost:8181",
    token="apiv3_LxQpind2YVfjQbaI8TmIso8g0VIZWkg2cxCRXxZUWeI1-QlpqCO81XL0Ula33CMerlVrhUWOmSRig8TCKkFL-g",
    org="pallavi-org"
)
write_api = influx_client.write_api()

def write_to_tsdb(data):
    """
    Write normalized & enriched event to TSDB
    """
    ts_str = data.get("dailyBar", {}).get("t")
    ts = datetime.fromisoformat(ts_str.replace("Z", "+00:00")) if ts_str else None

    point = (
        Point("market_prices")
        .tag("symbol", str(data["symbol"]))
        .tag("asset_type", str(data.get("assetType", "unknown")))
        .field("close", float(data.get("dailyBar", {}).get("c", 0)))
        .field("momentum", float(data.get("momentum", 0)))
        .field("pct_change", float(data.get("pct_change", 0)))
        .field("signal", str(data.get("signal", "HOLD")))
        .time(ts, WritePrecision.NS)
    )
    write_api.write(bucket="market_bucket", record=point)

# ---------------------------
# Kafka Consumer Configuration
# ---------------------------
consumer = Consumer({
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'market_data_enricher',
    'auto.offset.reset': 'earliest'
})

topics = ['alpaca-options', 'alpaca-stocks', 'alpaca-crypto']
consumer.subscribe(topics)

def enrich_for_trading(data, topic):
    """
    Compute indicators & add assetType dynamically from topic
    """
    enriched = data.copy()

    # Inject assetType from topic if missing
    if "assetType" not in enriched:
        if "stocks" in topic:
            enriched["assetType"] = "stock"
        elif "crypto" in topic:
            enriched["assetType"] = "crypto"
        elif "options" in topic:
            enriched["assetType"] = "option"
        else:
            enriched["assetType"] = "unknown"

    # Momentum
    daily_close = data.get("dailyBar", {}).get("c", 0)
    prev_close = data.get("prevDailyBar", {}).get("c", 0)
    enriched["momentum"] = daily_close - prev_close if prev_close else 0

    # % Change
    enriched["pct_change"] = (
        (daily_close - prev_close) / prev_close * 100 if prev_close else 0
    )

    # Trading signal
    if enriched["pct_change"] > 2:
        enriched["signal"] = "BUY"
    elif enriched["pct_change"] < -2:
        enriched["signal"] = "SELL"
    else:
        enriched["signal"] = "HOLD"

    return enriched

# ---------------------------
# Consume Loop
# ---------------------------
print(f"Listening for messages on topics: {topics}")

while True:
    msg = consumer.poll(1.0)  # timeout 1 sec
    if msg is None:
        continue
    if msg.error():
        print(f"Consumer error: {msg.error()}")
        continue

    # Parse message
    data = json.loads(msg.value().decode("utf-8"))

    # Normalize + Enrich
    enriched_data = enrich_for_trading(data, msg.topic())

    # Debug log
    print(f"Enriched Event: {enriched_data}")

    # Write to Postgres & Influx
    write_to_postgres(enriched_data)
    write_to_tsdb(enriched_data)
