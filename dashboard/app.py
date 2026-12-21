import psycopg2
import streamlit as st

from db import query


st.title("Tartu Bus Delays")
st.write("Choose a page from the sidebar.")

try:
    row_count = query("SELECT COUNT(*) AS row_count FROM gold.stop_arrival_stats")[0]["row_count"]
except psycopg2.errors.UndefinedTable:
    st.warning("The Gold table has not been built. Run build_stop_arrival_stats in Airflow, then refresh.")
except psycopg2.Error:
    st.error("Could not read the Gold table. Check PostgreSQL and the dashboard connection settings.")
else:
    st.metric("Gold reporting rows", row_count)
    if row_count == 0:
        st.info("Wait for stop arrivals to be processed, then refresh the Gold table and reload this page.")
