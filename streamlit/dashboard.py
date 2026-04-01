import streamlit as st
import clickhouse_connect
import pandas as pd
import plotly.express as px
from datetime import datetime

st.set_page_config(page_title="Weather Pipeline Dashboard", layout="wide")
st.title("Real-Time Weather Dashboard")
st.caption(f"Last refreshed: {datetime.now().strftime('%H:%M:%S')}")

@st.cache_resource
def get_client():
    return clickhouse_connect.get_client(host="clickhouse", port=8123)

try:
    client = get_client()

    @st.cache_data(ttl=30)
    def get_data():
        return client.query_df("""
            SELECT city, timestamp, temperature, humidity, wind_speed, description
            FROM weather.readings
            WHERE timestamp >= now() - INTERVAL 1 HOUR
            ORDER BY timestamp DESC
        """)

    df = get_data()

    if df.empty:
        st.warning("No data yet. Make sure the producer is running.")
    else:
        col1, col2, col3, col4 = st.columns(4)
        col1.metric("Cities tracked", df["city"].nunique())
        col2.metric("Avg Temperature", f"{df['temperature'].mean():.1f} °C")
        col3.metric("Avg Humidity", f"{df['humidity'].mean():.0f}%")
        col4.metric("Records (1h)", len(df))

        st.plotly_chart(
            px.line(df, x="timestamp", y="temperature", color="city",
                    title="Temperature over time (last 1 hour)"),
            use_container_width=True
        )

        col_a, col_b = st.columns(2)
        with col_a:
            st.plotly_chart(
                px.bar(df.groupby("city")["humidity"].mean().reset_index(),
                       x="city", y="humidity", title="Average Humidity by City"),
                use_container_width=True
            )
        with col_b:
            st.plotly_chart(
                px.bar(df.groupby("city")["wind_speed"].mean().reset_index(),
                       x="city", y="wind_speed", title="Average Wind Speed by City"),
                use_container_width=True
            )

        st.subheader("Latest readings")
        st.dataframe(df.head(50), use_container_width=True)

except Exception as e:
    st.error(f"Could not connect to ClickHouse: {e}")
    st.info("ClickHouse may still be starting up. Refresh in a few seconds.")