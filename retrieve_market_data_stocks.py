import json
import requests


import json
from confluent_kafka import Producer

conf = {
    'bootstrap.servers': 'localhost:9092',   # replace with your broker
}
producer = Producer(conf)

# --- Function to deliver report ---
def delivery_report(err, msg):
    if err is not None:
        print(f"Delivery failed: {err}")
    else:
        print(f"Message delivered to {msg.topic()} [{msg.partition()}] @ offset {msg.offset()}")


url = "https://data.alpaca.markets/v2/stocks/snapshots?symbols=AAPL%2CTSLA"

headers = {
    "accept": "application/json",
    "APCA-API-KEY-ID": "PKWY7DOIYHO6B757CIGB",
    "APCA-API-SECRET-KEY": "3VybtgrOIp1iRhjEAQfpO6pg82Hs24lDBvl40S5Z"
}

response = requests.get(url, headers=headers)

topic = "alpaca-stocks"

data = response.json()
# Conversion to desired format
formatted_data = []

for symbol, snapshot in data.items():
    formatted_data.append({
        "symbol": symbol,
        "dailyBar": snapshot.get("dailyBar"),
        "latestQuote": snapshot.get("latestQuote"),
        "latestTrade": snapshot.get("latestTrade"),
        "minuteBar": snapshot.get("minuteBar"),
        "prevDailyBar": snapshot.get("prevDailyBar")
    })
for record in formatted_data:
    key = record["symbol"]  # dynamic key per record
    value = json.dumps(record)
    producer.produce(topic, key=key, value=value, callback=delivery_report)

# Flush to ensure all messages are sent
producer.flush()