import streamlit as st
import pandas as pd
import psycopg2
import plotly.express as px
import os

# ==============================
# ENV CONFIG
# ==============================
DB_HOST = os.getenv("DB_HOST", "postgres_bd")
DB_USER = os.getenv("DB_USER", "skoggalaliyannage")
DB_PASSWORD = os.getenv("DB_PASSWORD", "jFZYbLD3NLw8sfiN")
DB_NAME = os.getenv("DB_NAME", "skoggalaliyannage_db")

# ==============================
# PAGE SETUP
# ==============================
st.set_page_config(
    page_title="Games Analytics Dashboard",
    page_icon="🎮",
    layout="wide"
)

st.title("🎮 Games Analytics Dashboard")

# ==============================
# CONNECT TO POSTGRESQL
# ==============================
def load_data():
    try:
        conn = psycopg2.connect(
            host=DB_HOST,
            database=DB_NAME,
            user=DB_USER,
            password=DB_PASSWORD
        )

        query = """
        SELECT 
            appid,
            name,
            price,
            positive,
            negative,
            score_rank,
            average_playtime_forever,
            developers,
            publishers
        FROM cleaned_games
        ORDER BY positive DESC
        LIMIT 500;
        """

        df = pd.read_sql(query, conn)
        conn.close()
        return df

    except Exception as e:
        st.error("Failed to load data from PostgreSQL")
        st.code(str(e))
        return None


df = load_data()

if df is None:
    st.stop()

# ==============================
# RAW DATA DISPLAY
# ==============================
st.subheader("Cleaned Games Dataset")
st.dataframe(df, use_container_width=True)

# ==============================
# METRIC CARDS
# ==============================
c1, c2, c3 = st.columns(3)

c1.metric("Total Games Loaded", len(df))
c2.metric("Avg Playtime (hrs)", round(df["average_playtime_forever"].mean() / 60, 2))
c3.metric("Avg Score Rank", round(df["score_rank"].mean(), 2))

st.markdown("---")

# ==============================
# VISUALIZATIONS
# ==============================

# ---- 1. Top 20 games by positive reviews ----
st.subheader("Top 20 Games by Positive Reviews")

top20 = df.nlargest(20, "positive")
fig1 = px.bar(top20, x="name", y="positive", title="Top 20 Games by Positive Reviews")
fig1.update_layout(xaxis_tickangle=-45)
st.plotly_chart(fig1, use_container_width=True)

# ---- 2. Price vs Score Rank ----
st.subheader("Relationship Between Price & Score Rank")

fig2 = px.scatter(
    df,
    x="price",
    y="score_rank",
    color="developers",
    title="Price vs Score Rank",
    hover_data=["name"]
)
st.plotly_chart(fig2, use_container_width=True)

# ---- 3. Playtime vs Positive Reviews ----
st.subheader("Playtime vs Positive Reviews")

fig3 = px.scatter(
    df,
    x="average_playtime_forever",
    y="positive",
    color="publishers",
    title="Playtime vs Positive Reviews",
    hover_data=["name"]
)
st.plotly_chart(fig3, use_container_width=True)

st.markdown("---")
st.success("Dashboard loaded successfully!")



