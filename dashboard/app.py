"""
E-Commerce Analytics Dashboard
===============================
Streamlit dashboard connecting to PostgreSQL for live business intelligence.
Auto-refreshes every 10 seconds.

Runs LOCALLY: streamlit run dashboard/app.py
"""

import os
import time
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import psycopg2
import streamlit as st
from dotenv import load_dotenv

# =============================================================================
# Configuration - Load credentials from project root .env file
# Local dashboard must use 127.0.0.1:5433 (host -> PostgreSQL published port)
# Port 5433 used because 5432 is taken by local Windows PostgreSQL installation
# =============================================================================
PROJECT_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_ROOT / ".env", override=True)

POSTGRES_HOST = "127.0.0.1"
POSTGRES_PORT = "5433"
POSTGRES_DB = "ecommerce"
POSTGRES_USER = "admin"
POSTGRES_PASSWORD = "admin"

print(f"DEBUG - Connecting to {POSTGRES_HOST}:{POSTGRES_PORT} as {POSTGRES_USER} with password {POSTGRES_PASSWORD}")

REFRESH_INTERVAL_SECONDS = 5


def get_db_connection(max_retries: int = 3, retry_delay: int = 2):
    """
    Create PostgreSQL connection with retry logic.
    Returns None if connection fails after all retries.
    """
    for attempt in range(1, max_retries + 1):
        try:
            conn = psycopg2.connect(
                host=POSTGRES_HOST,
                port=POSTGRES_PORT,
                dbname=POSTGRES_DB,
                user=POSTGRES_USER,
                password=POSTGRES_PASSWORD,
                connect_timeout=5,
            )
            return conn
        except psycopg2.OperationalError as exc:
            if attempt < max_retries:
                time.sleep(retry_delay)
            else:
                st.error(f"Database connection failed: {exc}")
                return None
    return None


@st.cache_data(ttl=REFRESH_INTERVAL_SECONDS)
def run_query(query: str) -> pd.DataFrame:
    """
    Execute SQL query and return results as DataFrame.
    Cache expires every refresh interval.
    """
    conn = get_db_connection()
    if conn is None:
        return pd.DataFrame()

    try:
        df = pd.read_sql_query(query, conn)
        return df
    except Exception as exc:
        st.warning(f"Query error: {exc}")
        return pd.DataFrame()
    finally:
        conn.close()


def table_exists(table_name: str) -> bool:
    """Check if a table or view exists in PostgreSQL."""
    df = run_query(f"""
        SELECT EXISTS (
            SELECT 1
            FROM information_schema.tables
            WHERE table_schema = 'public'
              AND table_name = '{table_name}'
        ) AS exists
    """)
    return not df.empty and df["exists"].iloc[0]


def check_data_available() -> bool:
    """Check if raw_events table has any data."""
    df = run_query("SELECT COUNT(*) AS cnt FROM raw_events")
    return not df.empty and df["cnt"].iloc[0] > 0


def check_dbt_ready() -> bool:
    """Check if dbt staging view has been created."""
    return table_exists("stg_events")


def render_metric_cards() -> None:
    """Top row: 3 metric cards for revenue, orders, and conversion rate."""
    # Total revenue today from purchase events
    revenue_df = run_query("""
        SELECT COALESCE(SUM(price * quantity), 0) AS total_revenue
        FROM stg_events
        WHERE event_type = 'purchase'
          AND event_date = CURRENT_DATE
    """)

    # Total orders today
    orders_df = run_query("""
        SELECT COUNT(*) AS total_orders
        FROM stg_events
        WHERE event_type = 'purchase'
          AND event_date = CURRENT_DATE
    """)

    # Overall conversion rate from funnel mart
    conversion_df = run_query("""
        SELECT
            CASE
                WHEN SUM(total_page_views) > 0
                THEN ROUND(
                    (SUM(total_purchases)::NUMERIC / SUM(total_page_views)) * 100, 2
                )
                ELSE 0
            END AS conversion_rate
        FROM mart_funnel
    """)

    total_revenue = revenue_df["total_revenue"].iloc[0] if not revenue_df.empty else 0
    total_orders = orders_df["total_orders"].iloc[0] if not orders_df.empty else 0
    conversion_rate = conversion_df["conversion_rate"].iloc[0] if not conversion_df.empty else 0

    col1, col2, col3 = st.columns(3)

    with col1:
        st.metric(
            label="Total Revenue Today",
            value=f"${total_revenue:,.2f}",
        )

    with col2:
        st.metric(
            label="Total Orders Today",
            value=f"{int(total_orders):,}",
        )

    with col3:
        st.metric(
            label="Overall Conversion Rate",
            value=f"{conversion_rate:.2f}%",
        )


def render_revenue_by_category() -> None:
    """Horizontal bar chart of revenue by product category."""
    df = run_query("""
        SELECT
            category,
            SUM(price * quantity) AS revenue
        FROM stg_events
        WHERE event_type = 'purchase'
        GROUP BY category
        ORDER BY revenue DESC
    """)

    if df.empty:
        st.info("Waiting for revenue data...")
        return

    fig = px.bar(
        df,
        x="revenue",
        y="category",
        orientation="h",
        color="category",
        title="Revenue by Category",
        labels={"revenue": "Revenue ($)", "category": "Category"},
    )
    fig.update_layout(
        showlegend=False,
        plot_bgcolor="rgba(0,0,0,0)",
        paper_bgcolor="rgba(0,0,0,0)",
        font_color="#FAFAFA",
        height=400,
    )
    st.plotly_chart(fig, use_container_width=True)


def render_conversion_funnel() -> None:
    """Funnel chart: page_views -> add_to_carts -> purchases."""
    df = run_query("""
        SELECT
            SUM(total_page_views) AS page_views,
            SUM(total_add_to_carts) AS add_to_carts,
            SUM(total_purchases) AS purchases
        FROM mart_funnel
    """)

    # Guard against empty, None, or zero values
    if df.empty or df["page_views"].iloc[0] is None or df["page_views"].iloc[0] == 0:
        st.info("Waiting for funnel data...")
        return

    page_views = int(df["page_views"].iloc[0] or 0)
    add_to_carts = int(df["add_to_carts"].iloc[0] or 0)
    purchases = int(df["purchases"].iloc[0] or 0)

    fig = go.Figure(
        go.Funnel(
            y=["Page Views", "Add to Cart", "Purchases"],
            x=[page_views, add_to_carts, purchases],
            textinfo="value+percent initial",
            marker=dict(color=["#636EFA", "#EF553B", "#00CC96"]),
        )
    )
    fig.update_layout(
        title="Conversion Funnel",
        plot_bgcolor="rgba(0,0,0,0)",
        paper_bgcolor="rgba(0,0,0,0)",
        font_color="#FAFAFA",
        height=400,
    )
    st.plotly_chart(fig, use_container_width=True)


def render_revenue_over_time() -> None:
    """Line chart of revenue over the last 2 hours at per-minute granularity."""
    df = run_query("""
        SELECT
            DATE_TRUNC('minute', event_timestamp) AS minute,
            SUM(price * quantity) AS revenue
        FROM stg_events
        WHERE event_type = 'purchase'
          AND event_timestamp >= NOW() - INTERVAL '2 hours'
        GROUP BY DATE_TRUNC('minute', event_timestamp)
        ORDER BY minute
    """)

    if df.empty:
        st.info("Waiting for time-series revenue data...")
        return

    fig = px.line(
        df,
        x="minute",
        y="revenue",
        title="Revenue Over Time (Last 2 Hours)",
        labels={"minute": "Time", "revenue": "Revenue ($)"},
        markers=True,
    )
    fig.update_layout(
        plot_bgcolor="rgba(0,0,0,0)",
        paper_bgcolor="rgba(0,0,0,0)",
        font_color="#FAFAFA",
        height=400,
    )
    fig.update_traces(line_color="#00C853")
    st.plotly_chart(fig, use_container_width=True)


def render_top_products() -> None:
    """Table of top 5 products by revenue."""
    df = run_query("""
        SELECT
            product_name,
            COUNT(*) AS orders,
            SUM(price * quantity) AS revenue,
            ROUND(AVG(price)::NUMERIC, 2) AS avg_price
        FROM stg_events
        WHERE event_type = 'purchase'
        GROUP BY product_name
        ORDER BY revenue DESC
        LIMIT 5
    """)

    st.subheader("Top 5 Products")

    if df.empty:
        st.info("Waiting for product data...")
        return

    df["revenue"] = df["revenue"].apply(lambda x: f"${x:,.2f}")
    df["avg_price"] = df["avg_price"].apply(lambda x: f"${x:,.2f}")
    df.columns = ["Product Name", "Orders", "Revenue", "Avg Price"]
    st.dataframe(df, use_container_width=True, hide_index=True)


def main() -> None:
    """
    Main dashboard layout with auto-refresh every 10 seconds.
    """
    # Page configuration - wide layout
    st.set_page_config(
        page_title="E-Commerce Analytics",
        page_icon="📊",
        layout="wide",
    )

    # Header with last updated timestamp in top right
    header_col1, header_col2 = st.columns([3, 1])
    with header_col1:
        st.title("📊 E-Commerce Analytics Dashboard")
    with header_col2:
        st.markdown(
            f"<p style='text-align: right; color: #888; margin-top: 1.5rem;'>"
            f"Last updated: {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')}"
            f"</p>",
            unsafe_allow_html=True,
        )

    st.markdown("---")

    # Check if data is available
    if not check_data_available():
        st.warning("⏳ Waiting for data... Start the event generator to begin streaming events.")
        st.info(
            "Run: `python generator/event_generator.py` "
            "after `docker-compose up -d` is healthy."
        )
        time.sleep(REFRESH_INTERVAL_SECONDS)
        st.rerun()
        return

    if not check_dbt_ready():
        st.warning("⏳ Waiting for dbt transformations... Data is streaming but marts are not ready yet.")
        st.info("dbt runs automatically every 5 minutes. This usually takes 1-2 minutes after first events.")
        time.sleep(REFRESH_INTERVAL_SECONDS)
        st.rerun()
        return

    # Metric cards - top row
    render_metric_cards()

    st.markdown("---")

    # Charts row 1: Revenue by Category + Conversion Funnel
    chart_col1, chart_col2 = st.columns(2)
    with chart_col1:
        render_revenue_by_category()
    with chart_col2:
        render_conversion_funnel()

    # Charts row 2: Revenue over time + Top products
    chart_col3, chart_col4 = st.columns(2)
    with chart_col3:
        render_revenue_over_time()
    with chart_col4:
        render_top_products()

    # Auto-refresh every 10 seconds
    time.sleep(REFRESH_INTERVAL_SECONDS)
    st.rerun()


if __name__ == "__main__":
    main()