import streamlit as st
import pandas as pd
import plotly.express as px
import os
import time

st.set_page_config(page_title="Real-Time Stock Analytics", layout="wide")

st.title("📈 Real-Time Stock Market Analytics (Kafka + Spark)")
st.markdown("**Architecture:** Kafka → Spark Structured Streaming → Parquet → Streamlit")

DATA_PATH = "./stock_output_parquet"

placeholder = st.empty()
status_msg = st.empty()

while True:
    try:
        if os.path.exists(DATA_PATH) and len(os.listdir(DATA_PATH)) > 0:
            df = pd.read_parquet(DATA_PATH)

            if not df.empty:
                status_msg.empty()

                df["event_time"] = pd.to_datetime(df["event_time"])

                # Latest record for KPIs
                latest = df.sort_values("event_time", ascending=False).iloc[0]

                # Graph ke liye last 50 points
                graph_df = df.sort_values("event_time").tail(50)

                with placeholder.container():
                    col1, col2, col3 = st.columns(3)
                    col1.metric("Live Price", f"${latest['price']:.2f}")
                    col2.metric("Status", latest["anomaly_flag"])
                    col3.metric("Last Update", latest["event_time"].strftime("%H:%M:%S"))

                    fig = px.line(
                        graph_df,
                        x="event_time",
                        y="price",
                        title="Live Price Trend",
                        template="plotly_dark"
                    )
                    fig.update_traces(mode="lines+markers")
                    st.plotly_chart(fig, use_container_width=True)

                    st.subheader("⚠️ Recent Anomalies")
                    anomalies = df[df["anomaly_flag"] != "NORMAL"].tail(5)
                    if not anomalies.empty:
                        st.dataframe(anomalies, use_container_width=True)
                    else:
                        st.success("No anomalies detected.")

        else:
            status_msg.info("⏳ Waiting for Spark to write first Parquet batch...")

    except Exception:
        pass  # Spark write/read conflict ho to silently retry

    time.sleep(1)
