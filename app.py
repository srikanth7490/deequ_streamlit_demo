# app.py
import streamlit as st

st.set_page_config(page_title="Deequ Data Quality Dashboard", layout="wide")

st.title("Marin County Data Quality (Local on Mac)")

st.write(
    """
    This demo creates a few sample Spark tables, runs **Deequ** checks via **pydeequ**, 
    and shows the results below.
    """
)

# Lazy import so we can show a nice error if dq_engine is broken
try:
    from dq_engine import run_all_tables
    engine_loaded = True
except Exception as e:
    engine_loaded = False
    st.error("Error importing `dq_engine`. Check the terminal for details.")
    st.exception(e)

if engine_loaded:
    if st.button("Run Data Quality Checks"):
        with st.spinner("Running Deequ checks on sample tables..."):
            try:
                checks_df, metrics_df, offenders_df = run_all_tables()
            except Exception as e:
                st.error("Error while running Deequ checks. See details below.")
                st.exception(e)
            else:
                st.success("Checks completed ✅")

                table_names = sorted(metrics_df["table_name"].unique())
                select_options = ["All tables"] + table_names
                selected_table = st.sidebar.selectbox("Select table", select_options)

                if selected_table == "All tables":
                    st.header("Summary for: All tables")
                    table_checks = checks_df
                    table_metrics = metrics_df
                else:
                    st.header(f"Summary for table: `{selected_table}`")
                    table_checks = checks_df[checks_df["table_name"] == selected_table]
                    table_metrics = metrics_df[metrics_df["table_name"] == selected_table]

                st.subheader("Metrics (success metrics)")
                st.dataframe(table_metrics, use_container_width=True)

                st.subheader("Check Results (constraints)")
                st.dataframe(table_checks, use_container_width=True)

                if "constraint_status" in table_checks.columns:
                    st.subheader("Constraint Status Overview")
                    status_counts = (
                        table_checks["constraint_status"]
                        .value_counts()
                        .rename_axis("status")
                        .reset_index(name="count")
                        .set_index("status")
                    )
                    st.bar_chart(status_counts)

                # Show top offending IDs per table/issue
                with st.expander("All offending IDs by rule"):
                    if selected_table == "All tables":
                        st.dataframe(offenders_df, use_container_width=True)
                    else:
                        offenders_for_table = offenders_df[offenders_df["table_name"] == selected_table]
                        if offenders_for_table.empty:
                            st.write("No offending IDs collected for this table.")
                        else:
                            st.dataframe(offenders_for_table, use_container_width=True)
    else:
        st.info("Click **Run Data Quality Checks** to execute Deequ on the sample tables.")
