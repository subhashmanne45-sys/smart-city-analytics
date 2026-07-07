"""
Smart City Analytics Dashboard
---------------------------------
Streamlit dashboard displaying live traffic, weather, and pollution
metrics, AI-generated insights, and anomaly alerts.

Run with:
    streamlit run dashboard/app.py
"""

import os
import sys

import pandas as pd
import plotly.express as px
import streamlit as st
from sqlalchemy import create_engine

sys.path.append(os.path.join(os.path.dirname(__file__), "..", "data_ingestion"))
from config import Config  # noqa: E402

st.set_page_config(
    page_title="Smart City Analytics",
    page_icon="🏙️",
    layout="wide",
)

REFRESH_INTERVAL_SEC = 30


@st.cache_resource
def get_engine():
    return create_engine(Config.sqlalchemy_url())


def load_table(query, params=None):
    engine = get_engine()
    try:
        return pd.read_sql(query, engine, params=params)
    except Exception as e:
        st.error(f"Database query failed: {e}")
        return pd.DataFrame()


def main():
    st.title("🏙️ Smart City Analytics Platform")
    st.caption(
        "Real-time traffic, weather, and pollution analytics with "
        "AI-generated predictive insights"
    )

    # Auto-refresh
    st_autorefresh = st.empty()
    with st_autorefresh:
        st.caption(f"Auto-refreshing every {REFRESH_INTERVAL_SEC}s — "
                   f"or click 'Rerun' in the menu to refresh now.")

    locations = [loc["name"] for loc in Config.LOCATIONS]
    selected_location = st.selectbox("Select location", ["All"] + locations)

    location_filter = "" if selected_location == "All" else (
        f"WHERE location = '{selected_location}'"
    )

    # -----------------------------------------------------------------------
    # Latest snapshot metrics
    # -----------------------------------------------------------------------
    st.subheader("📊 Live Snapshot")

    traffic_latest = load_table(
        f"""
        SELECT DISTINCT ON (location) location, vehicle_count, avg_speed_kmph,
               congestion_score, event_time
        FROM traffic_data
        {location_filter}
        ORDER BY location, event_time DESC
        """
    )
    weather_latest = load_table(
        f"""
        SELECT DISTINCT ON (location) location, temperature_c, humidity_pct,
               wind_speed_kmph, rainfall_mm, condition, weather_severity_score, event_time
        FROM weather_data
        {location_filter}
        ORDER BY location, event_time DESC
        """
    )
    pollution_latest = load_table(
        f"""
        SELECT DISTINCT ON (location) location, pm25, pm10, co_ppm, no2_ppb,
               pollution_index, event_time
        FROM pollution_data
        {location_filter}
        ORDER BY location, event_time DESC
        """
    )

    col1, col2, col3 = st.columns(3)
    with col1:
        st.markdown("**🚗 Traffic**")
        if not traffic_latest.empty:
            avg_congestion = traffic_latest["congestion_score"].mean()
            st.metric("Avg Congestion Score", f"{avg_congestion:.1f} / 100")
            st.dataframe(traffic_latest, use_container_width=True, hide_index=True)
        else:
            st.info("No traffic data yet. Start the producers and stream processor.")

    with col2:
        st.markdown("**🌦️ Weather**")
        if not weather_latest.empty:
            avg_severity = weather_latest["weather_severity_score"].mean()
            st.metric("Avg Severity Score", f"{avg_severity:.1f} / 100")
            st.dataframe(weather_latest, use_container_width=True, hide_index=True)
        else:
            st.info("No weather data yet.")

    with col3:
        st.markdown("**🏭 Pollution**")
        if not pollution_latest.empty:
            avg_index = pollution_latest["pollution_index"].mean()
            st.metric("Avg Pollution Index", f"{avg_index:.1f}")
            st.dataframe(pollution_latest, use_container_width=True, hide_index=True)
        else:
            st.info("No pollution data yet.")

    st.divider()

    # -----------------------------------------------------------------------
    # Trends
    # -----------------------------------------------------------------------
    st.subheader("📈 Trends (Last 100 Records)")

    trend_tabs = st.tabs(["Congestion Score", "Pollution Index", "Weather Severity"])

    with trend_tabs[0]:
        df = load_table(
            f"""
            SELECT location, congestion_score, event_time FROM traffic_data
            {location_filter}
            ORDER BY event_time DESC LIMIT 100
            """
        )
        if not df.empty:
            fig = px.line(df.sort_values("event_time"), x="event_time",
                           y="congestion_score", color="location",
                           title="Congestion Score Over Time")
            st.plotly_chart(fig, use_container_width=True)
        else:
            st.info("No data available yet.")

    with trend_tabs[1]:
        df = load_table(
            f"""
            SELECT location, pollution_index, event_time FROM pollution_data
            {location_filter}
            ORDER BY event_time DESC LIMIT 100
            """
        )
        if not df.empty:
            fig = px.line(df.sort_values("event_time"), x="event_time",
                           y="pollution_index", color="location",
                           title="Pollution Index Over Time")
            st.plotly_chart(fig, use_container_width=True)
        else:
            st.info("No data available yet.")

    with trend_tabs[2]:
        df = load_table(
            f"""
            SELECT location, weather_severity_score, event_time FROM weather_data
            {location_filter}
            ORDER BY event_time DESC LIMIT 100
            """
        )
        if not df.empty:
            fig = px.line(df.sort_values("event_time"), x="event_time",
                           y="weather_severity_score", color="location",
                           title="Weather Severity Score Over Time")
            st.plotly_chart(fig, use_container_width=True)
        else:
            st.info("No data available yet.")

    st.divider()

    # -----------------------------------------------------------------------
    # AI Insights & Anomalies
    # -----------------------------------------------------------------------
    col_a, col_b = st.columns(2)

    with col_a:
        st.subheader("🤖 AI Recommendations")
        insights = load_table(
            f"""
            SELECT location, insight_text, model_used, generated_at
            FROM ai_insights
            {location_filter}
            ORDER BY generated_at DESC LIMIT 10
            """
        )
        if not insights.empty:
            for _, row in insights.iterrows():
                with st.container(border=True):
                    st.markdown(f"**{row['location']}** · "
                                 f"_{row['generated_at']}_ · "
                                 f"`{row['model_used']}`")
                    st.write(row["insight_text"])
        else:
            st.info("No AI insights generated yet. Start the AI agent.")

    with col_b:
        st.subheader("🚨 Anomaly Alerts")
        anomalies = load_table(
            f"""
            SELECT category, location, metric_name, metric_value,
                   threshold_value, severity, description, detected_at
            FROM anomalies
            {location_filter}
            ORDER BY detected_at DESC LIMIT 10
            """
        )
        if not anomalies.empty:
            severity_colors = {
                "critical": "🔴", "high": "🟠", "medium": "🟡", "low": "🟢"
            }
            for _, row in anomalies.iterrows():
                icon = severity_colors.get(row["severity"], "⚪")
                with st.container(border=True):
                    st.markdown(
                        f"{icon} **{row['category'].title()}** anomaly at "
                        f"**{row['location']}** · _{row['detected_at']}_"
                    )
                    st.write(
                        f"{row['metric_name']} = {row['metric_value']:.2f} "
                        f"(threshold {row['threshold_value']})"
                    )
        else:
            st.success("No anomalies detected. All systems normal.")


if __name__ == "__main__":
    main()
