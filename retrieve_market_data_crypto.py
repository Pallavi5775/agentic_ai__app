import requests

url = "https://data.alpaca.markets/v1beta3/crypto/us/snapshots?symbols=BTC%2FUSD%2CLTC%2FUSD"

headers = {"accept": "application/json"}

response = requests.get(url, headers=headers)

snapshots_data= response.json()


# Convert to desired format
formatted_data = []

for symbol, snapshot in snapshots_data.get("snapshots", {}).items():
    formatted_data.append({
        "symbol": symbol,
        "dailyBar": snapshot.get("dailyBar"),
        "latestQuote": snapshot.get("latestQuote"),
        "latestTrade": snapshot.get("latestTrade"),
        "minuteBar": snapshot.get("minuteBar"),
        "prevDailyBar": snapshot.get("prevDailyBar")
    })


from confluent_kafka import Producer
import json

# Initialize Kafka producer
producer = Producer({
    'bootstrap.servers': 'localhost:9092'
})

# Delivery callback
def delivery_report(err, msg):
    if err is not None:
        print(f"Delivery failed for {msg.key()}: {err}")
    else:
        print(f"Message delivered to {msg.topic()} [{msg.partition()}] with key {msg.key()}")

topic = "alpaca-crypto"

# Push each symbol as a separate Kafka message
for symbol, snapshot in snapshots_data.get("snapshots", {}).items():
    message = {
        "symbol": symbol,
        "dailyBar": snapshot.get("dailyBar"),
        "latestQuote": snapshot.get("latestQuote"),
        "latestTrade": snapshot.get("latestTrade"),
        "minuteBar": snapshot.get("minuteBar"),
        "prevDailyBar": snapshot.get("prevDailyBar")
    }
    
    producer.produce(
        topic=topic,
        key=symbol,               # dynamic key per symbol
        value=json.dumps(message),
        callback=delivery_report
    )

# Ensure all messages are sent
producer.flush()        