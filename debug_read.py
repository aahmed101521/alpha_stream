import s3fs
import pandas as pd

# Connection
fs = s3fs.S3FileSystem(
    client_kwargs={'endpoint_url': 'http://localhost:9000'},
    key='admin',
    secret='password'
)

# 1. Get the first file
files = fs.glob("market-data/processed_averages/*.parquet")
if not files:
    print("❌ No files found!")
    exit()

target_file = files[-1] # Pick the newest one
print(f"🧐 Attempting to read: {target_file}")

# 2. Try to read it
try:
    with fs.open(target_file, 'rb') as f:
        df = pd.read_parquet(f)
        
    print("\n✅ SUCCESS! Data read successfully:")
    print(df.head())
    print("\nColumns found:", df.columns)
    
except Exception as e:
    print("\n❌ CRASH REPORT:")
    print(e)