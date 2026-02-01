import streamlit as st
import pandas as pd
import s3fs
import os
import time
import plotly.graph_objects as go # We use Plotly for better charts

# --- CONFIGURATION ---
st.set_page_config(page_title="AlphaStream Terminal", layout="wide")
st.title("⚡ AlphaStream: Algorithmic Trading Terminal")

# Connection details
# FIX: Allow Docker to inject the correct address ('minio:9000')
S3_ENDPOINT = os.getenv('S3_ENDPOINT', 'http://localhost:9000') 
S3_BUCKET_NAME = "market-data"
S3_PATH = "processed_averages"

# Connect to MinIO
fs = s3fs.S3FileSystem(
    client_kwargs={'endpoint_url': S3_ENDPOINT},
    key='admin',
    secret='password'
)

def load_data():
    try:
        # 1. List files 
        files = fs.glob(f"{S3_BUCKET_NAME}/{S3_PATH}/*.parquet")
        
        if not files:
            return pd.DataFrame()
            
        # 2. Read latest files (Last 20 to generate a good trend line)
        latest_files = sorted(files)[-20:] 
        dfs = []
        
        for file in latest_files:
            try:
                with fs.open(file, 'rb') as f:
                    dfs.append(pd.read_parquet(f))
            except:
                pass
        
        if not dfs:
            return pd.DataFrame()

        # 3. Combine
        combined_df = pd.concat(dfs, ignore_index=True)

        # 4. Clean Timestamp
        if 'window' in combined_df.columns:
            combined_df['time_end'] = combined_df['window'].apply(lambda x: x['end'])
        elif 'timestamp' in combined_df.columns:
            combined_df['time_end'] = combined_df['timestamp']
            
        # 5. Sort
        if 'time_end' in combined_df.columns:
            combined_df = combined_df.sort_values("time_end")
            
        return combined_df
        
    except Exception as e:
        return pd.DataFrame()

# --- MAIN APP LOOP ---
placeholder = st.empty()

while True:
    df = load_data()
    
    with placeholder.container():
        if df.empty or len(df) < 5: # Need at least 5 points for the Slow MA
            st.info("⏳ Gathering enough data for signals... (Need 5+ minutes of history)")
        else:
            # --- ALGO LOGIC LAYER ---
            # 1. The Spark Data (Fast Line)
            df['Fast_MA'] = df['moving_avg_price']
            
            # 2. Calculate Slow Moving Average (Slow Line - Last 5 mins)
            df['Slow_MA'] = df['Fast_MA'].rolling(window=5).mean()
            
            # 3. Determine Signal
            latest = df.iloc[-1]
            fast = latest['Fast_MA']
            slow = latest['Slow_MA']
            
            # Logic: If Fast is higher than Slow, we are in an uptrend
            signal = "HOLD"
            color = "gray"
            if fast > slow:
                signal = "BUY"
                color = "green"
            elif fast < slow:
                signal = "SELL"
                color = "red"

            # --- VISUALIZATION ---
            # Top Metrics
            kpi1, kpi2, kpi3, kpi4 = st.columns(4)
            
            kpi1.metric("Asset", "BTC/USD")
            kpi2.metric("Market Price (Avg)", f"${fast:,.2f}")
            kpi3.metric("Trend Baseline", f"${slow:,.2f}")
            
            # The Big Signal Badge
            kpi4.markdown(f"""
                <div style="text-align: center; border: 2px solid {color}; padding: 5px; border-radius: 5px;">
                    <h2 style="color: {color}; margin:0;">{signal}</h2>
                </div>
            """, unsafe_allow_html=True)

            # Professional Chart (Plotly)
            st.subheader("📈 Algorithmic Trends")
            
            fig = go.Figure()
            
            # Add Fast Line (Blue)
            fig.add_trace(go.Scatter(
                x=df['time_end'], y=df['Fast_MA'],
                mode='lines+markers', name='Fast MA (1m)',
                line=dict(color='cyan', width=2)
            ))
            
            # Add Slow Line (Orange)
            fig.add_trace(go.Scatter(
                x=df['time_end'], y=df['Slow_MA'],
                mode='lines', name='Slow MA (5m)',
                line=dict(color='orange', width=2, dash='dash')
            ))
            
            fig.update_layout(
                template="plotly_dark",
                height=500,
                xaxis_title="Time",
                yaxis_title="Price (USD)"
            )
            
            st.plotly_chart(fig, use_container_width=True)

            # Raw Data
            with st.expander("View System Logs"):
                st.dataframe(df.tail(10), use_container_width=True)

    time.sleep(2)