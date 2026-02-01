import s3fs

print("--- DIAGNOSIS STARTING ---")

# Connect to MinIO
fs = s3fs.S3FileSystem(
    client_kwargs={'endpoint_url': 'http://localhost:9000'},
    key='admin',
    secret='password'
)

# 1. Check if Bucket Exists
try:
    buckets = fs.ls('/')
    print(f"✅ Buckets found: {buckets}")
    
    if 'market-data' not in [b.split('/')[-1] for b in buckets]:
        print("❌ CRITICAL ERROR: 'market-data' bucket is MISSING.")
        print("   Fix: Run 'docker exec minio mc mb myminio/market-data'")
    else:
        print("✅ 'market-data' bucket exists.")

        # 2. Check for Processed Files
        files = fs.glob("s3://market-data/processed_averages/*.parquet")
        if not files:
            print("⚠️ Bucket is empty. Spark has not written any files yet.")
            print("   Status: Waiting for Spark to close the first time window.")
        else:
            print(f"✅ SUCCESS: Found {len(files)} parquet files!")
            print(f"   Files: {files}")

except Exception as e:
    print(f"❌ Connection Error: {e}")

print("--- DIAGNOSIS COMPLETE ---")