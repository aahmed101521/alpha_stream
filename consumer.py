import json
import time
import pandas as pd
from kafka import KafkaConsumer
import s3fs

# 1. Connect to Redpanda
consumer = KafkaConsumer(
    'market_prices',
    bootstrap_servers='localhost:9092',
    auto_offset_reset='earliest',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

# 2. Setup S3 Connection (MinIO)
s3 = s3fs.S3FileSystem(
    client_kwargs={'endpoint_url': 'http://localhost:9000'},
    key='admin',
    secret='password'
)

print("Listening for messages...")
buffer = []
BATCH_SIZE = 3  # Lowered to 3 so you see results faster!

for message in consumer:
    data = message.value
    buffer.append(data)
    print(f"Received: {data['price']}")

    if len(buffer) >= BATCH_SIZE:
        df = pd.DataFrame(buffer)
        filename = f"market-data/btc_{int(time.time())}.parquet"
        
        # 3. Write to MinIO
        with s3.open(filename, 'wb') as f:
            df.to_parquet(f)
            
        print(f"--- Saved batch to S3: {filename} ---")
        buffer = []