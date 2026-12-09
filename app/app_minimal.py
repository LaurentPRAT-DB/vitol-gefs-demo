"""Minimal smoke test — no SDK, no SQL, just Streamlit rendering."""
import streamlit as st

st.set_page_config(page_title="GEFS Test", layout="wide")
st.title("GEFS Forecast Explorer")
st.success("App is running correctly.")
st.write("Databricks Apps + Streamlit stack verified.")
