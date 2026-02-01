import json
import time
import requests
from kafka import KafkaProducer

import os

# Get the broker address from environment variable, OR default to localhost (for testing)
KAFKA_BROKER = os.getenv('KAFKA_BROKER', 'localhost:9092')

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BROKER,
    value_serializer=lambda x: json.dumps(x).encode('utf-8')
)

def fetch_price():
    # Fetch Bitcoin price from CoinGecko (Free API)
    url = "https://api.coingecko.com/api/v3/simple/price?ids=bitcoin&vs_currencies=usd&include_last_updated_at=true"
    try:
        response = requests.get(url)
        if response.status_code == 200:
            data = response.json()
            payload = {
                "asset": "BTC",
                "price": data['bitcoin']['usd'],
                "timestamp": data['bitcoin']['last_updated_at']
            }
            return payload
        else:
            print("API Limit reached or Error.")
            return None
    except Exception as e:
        print(f"Error fetching data: {e}")
        return None

print("Starting Producer... Press Ctrl+C to stop.")

while True:
    price_data = fetch_price()
    if price_data:
        # Send data to the topic 'market_prices'
        producer.send('market_prices', price_data)
        print(f"Sent: {price_data}")
    
    # Wait 20 seconds to be safe with free API limits
    time.sleep(20)