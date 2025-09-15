import requests


url = "https://data.alpaca.markets/v1beta1/options/snapshots/AAPL?feed=indicative&limit=100"

headers = {
    "accept": "application/json",
    "APCA-API-KEY-ID": "PKWY7DOIYHO6B757CIGB",
    "APCA-API-SECRET-KEY": "3VybtgrOIp1iRhjEAQfpO6pg82Hs24lDBvl40S5Z"
}

response = requests.get(url, headers=headers)

snapshots = response.json().get("snapshots", {})

option_symbols = list(snapshots.keys())
comma_separated = ",".join(option_symbols)
print(comma_separated)

url = f"https://data.alpaca.markets/v1beta1/options/snapshots?symbols={comma_separated}&feed=indicative&limit=100"

headers = {
    "accept": "application/json",
    "APCA-API-KEY-ID": "PKWY7DOIYHO6B757CIGB",
    "APCA-API-SECRET-KEY": "3VybtgrOIp1iRhjEAQfpO6pg82Hs24lDBvl40S5Z"
}

response = requests.get(url, headers=headers)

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

# --- Sample Alpaca Response ---
alpaca_response = response.json()

# --- Flatten snapshots ---
topic = "alpaca-options"

for symbol, snapshot in alpaca_response["snapshots"].items():
    message = {
        "symbol": symbol,
        "dailyBar": snapshot.get("dailyBar"),
        "latestQuote": snapshot.get("latestQuote"),
        "latestTrade": snapshot.get("latestTrade"),
        "minuteBar": snapshot.get("minuteBar"),
        "prevDailyBar": snapshot.get("prevDailyBar")
    }
    
    # Convert dict -> JSON string
    producer.produce(topic, key=symbol, value=json.dumps(message), callback=delivery_report)

# Flush producer (send all messages)
producer.flush()



