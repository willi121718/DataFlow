import os

import pandas as pd
import streamlit as st

from dashboard.client import ApiClient, BackendError

PAGES = ["Overview", "Data Ingestion", "Data Quality", "Automation", "Reports"]


def pick_run(api: ApiClient, key: str) -> str | None:
    runs = [run for run in api.rows("/api/v1/etl/runs") if run["status"] == "completed"]
    if not runs:
        st.info("Belum ada hasil ETL. Mulai dari Data Ingestion.")
        return None
    labels = {
        run["id"]: f"{run['created_at'][:19].replace('T', ' ')} UTC · {run['id'][:8]}"
        for run in runs
    }
    return st.selectbox("Eksekusi ETL", labels, format_func=labels.__getitem__, key=key)


def overview(api: ApiClient) -> None:
    run_id = pick_run(api, "overview_run")
    if run_id is None:
        return
    result = api.data("GET", f"/api/v1/analytics/{run_id}/summary")
    metrics = st.columns(5)
    metrics[0].metric("Pendapatan", result["total_revenue"])
    metrics[1].metric("Kuantitas", result["total_quantity"])
    metrics[2].metric("Transaksi", result["transaction_count"])
    metrics[3].metric("Produk unik", result["unique_products"])
    metrics[4].metric("Rata-rata transaksi", result["average_transaction_value"])
    products = api.data("GET", f"/api/v1/analytics/{run_id}/products")
    if products:
        st.subheader("Kuantitas per produk")
        st.bar_chart(pd.DataFrame(products[:12]), x="product", y="quantity", horizontal=True)
        st.subheader("Peringkat produk menurut pendapatan")
        st.dataframe(products, hide_index=True, width="stretch")
    else:
        st.info("Eksekusi ini tidak memiliki transaksi kanonis.")


def data_ingestion(api: ApiClient) -> None:
    source = st.radio("Sumber", ["CSV", "XLSX", "REST"], horizontal=True)
    file = None
    alias = None
    if source == "REST":
        alias = st.text_input("Nama sumber terkonfigurasi")
    else:
        file = st.file_uploader("Dataset penjualan", type=[source.lower()])
    if st.button("Jalankan ingestion", type="primary", disabled=not (file or alias)):
        with st.spinner("Memvalidasi dan menyimpan dataset…"):
            if file is not None:
                kind = "csv" if source == "CSV" else "excel"
                result = api.ingest(kind, files={"file": (file.name, file.getvalue())})
            else:
                result = api.ingest("api", source=alias)
        st.session_state["ingestion_result"] = result
        st.session_state.pop("etl_result", None)

    result = st.session_state.get("ingestion_result")
    if result:
        st.caption(f"Ingestion {result['id']} · {result['status']}")
        cols = st.columns(3)
        cols[0].metric(
            "Input", result["total_records"] if result["total_records"] is not None else "—"
        )
        cols[1].metric("Valid", result["valid_records"])
        cols[2].metric("Ditolak", result["rejected_records"])
        if result["status"] == "failed":
            st.error(result["error_detail"])
        elif st.button("Jalankan ETL"):
            with st.spinner("Memproses transaksi kanonis…"):
                st.session_state["etl_result"] = api.data(
                    "POST",
                    "/api/v1/etl/runs",
                    json={"ingestion_id": result["id"]},
                )
    if etl := st.session_state.get("etl_result"):
        st.success(f"ETL {etl['id']} selesai. Hasil tersedia di Overview dan Reports.")


def data_quality(api: ApiClient) -> None:
    run_id = pick_run(api, "quality_run")
    if run_id is None:
        return
    quality = api.data("GET", f"/api/v1/analytics/{run_id}/quality")
    cols = st.columns(4)
    for column, label, key in zip(
        cols[:3],
        ("Acceptance", "Duplicate", "Conflict"),
        ("acceptance_rate", "duplicate_rate", "conflict_rate"),
    ):
        column.metric(label, f"{quality[key]}%")
    cols[3].metric("Ditolak saat ingestion", quality["ingestion_rejected_records"])
    st.subheader("Distribusi record tervalidasi")
    st.bar_chart(
        pd.DataFrame(
            {
                "Klasifikasi": ["Diproses", "Duplicate", "Conflict"],
                "Record": [
                    quality["processed_records"],
                    quality["duplicate_records"],
                    quality["conflicting_records"],
                ],
            }
        ),
        x="Klasifikasi",
        y="Record",
    )
    issues = api.rows(f"/api/v1/etl/runs/{run_id}/issues")
    if issues:
        st.subheader("Duplicate dan conflict")
        st.dataframe(issues, hide_index=True, width="stretch")
    else:
        st.info("Tidak ada duplicate atau conflict.")


def automation(api: ApiClient) -> None:
    with st.expander("Buat job"):
        pipeline = st.radio(
            "Pipeline",
            ["existing_etl", "rest_etl"],
            format_func={
                "existing_etl": "ETL dari ingestion",
                "rest_etl": "REST lalu ETL",
            }.__getitem__,
        )
        ingestions = []
        if pipeline == "existing_etl":
            ingestions = [
                row["id"] for row in api.rows("/api/v1/ingestions") if row["status"] == "completed"
            ]
        with st.form("new_job"):
            name = st.text_input("Nama job")
            source = (
                st.selectbox("Ingestion selesai", ingestions)
                if pipeline == "existing_etl"
                else st.text_input("Nama sumber REST terkonfigurasi")
            )
            interval = st.number_input("Interval (detik)", min_value=1, value=60, step=1)
            enabled = st.checkbox("Jadwal aktif", value=True)
            if st.form_submit_button(
                "Simpan job", disabled=pipeline == "existing_etl" and not ingestions
            ):
                field = "source_ingestion_id" if pipeline == "existing_etl" else "source_name"
                api.data(
                    "POST",
                    "/api/v1/jobs",
                    json={
                        "name": name,
                        "pipeline_type": pipeline,
                        field: source,
                        "interval_seconds": interval,
                        "enabled": enabled,
                    },
                )
                st.success("Job tersimpan.")

    jobs = api.rows("/api/v1/jobs")
    if not jobs:
        st.info("Belum ada job automation.")
        return
    st.dataframe(
        [
            {key: job[key] for key in ("name", "pipeline_type", "interval_seconds", "enabled")}
            for job in jobs
        ],
        hide_index=True,
        width="stretch",
    )
    options = {job["id"]: job for job in jobs}
    job_id = st.selectbox(
        "Kelola job", options, format_func=lambda key: f"{options[key]['name']} · {key[:8]}"
    )
    job = options[job_id]
    path = f"/api/v1/jobs/{job_id}"
    left, right = st.columns(2)
    if left.button("Nonaktifkan jadwal" if job["enabled"] else "Aktifkan jadwal"):
        api.data("PATCH", path, json={"enabled": not job["enabled"]})
        st.rerun()
    if right.button("Jalankan manual", type="primary"):
        with st.spinner("Menjalankan pipeline…"):
            api.data("POST", path + "/run")

    executions = api.rows(path + "/executions")
    if not executions:
        st.info("Belum ada riwayat eksekusi.")
        return
    st.subheader("Riwayat eksekusi")
    st.dataframe(
        [
            {
                key: run[key]
                for key in ("started_at", "trigger_type", "status", "attempt_count", "error_code")
            }
            for run in executions
        ],
        hide_index=True,
        width="stretch",
    )
    labels = {run["id"]: f"{run['status']} · {run['id'][:8]}" for run in executions}
    execution_id = st.selectbox("Detail eksekusi", labels, format_func=labels.__getitem__)
    execution_path = f"/api/v1/job-executions/{execution_id}"
    detail = api.data("GET", execution_path)
    if detail["error_detail"]:
        st.warning(detail["error_detail"])
    if detail["attempts"]:
        st.dataframe(detail["attempts"], hide_index=True, width="stretch")
    if detail["status"] == "failed" and detail["retryable"]:
        if st.button("Coba ulang eksekusi"):
            with st.spinner("Melanjutkan stage yang belum selesai…"):
                api.data("POST", execution_path + "/retry")
            st.rerun()


def reports(api: ApiClient) -> None:
    run_id = pick_run(api, "report_run")
    if run_id is None:
        return
    st.subheader("Preview record kanonis")
    page = api.data("GET", f"/api/v1/etl/runs/{run_id}/records", params={"limit": 50})
    if page["items"]:
        st.dataframe(page["items"], hide_index=True, width="stretch")
        st.caption(f"{len(page['items'])} dari {page['total']} record.")
    else:
        st.info("Eksekusi ini tidak memiliki record kanonis.")
    st.subheader("Agregasi produk")
    products = api.data("GET", f"/api/v1/analytics/{run_id}/products")
    st.dataframe(products, hide_index=True, width="stretch")
    for column, extension, mime in zip(
        st.columns(2),
        ("csv", "xlsx"),
        ("text/csv", "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"),
    ):
        with column:
            cache_key = f"download_{extension}"
            if st.button(f"Siapkan {extension.upper()}"):
                with st.spinner("Menyiapkan laporan…"):
                    st.session_state[cache_key] = (run_id, api.download(run_id, extension))
            cached = st.session_state.get(cache_key)
            if cached and cached[0] == run_id:
                st.download_button(
                    f"Unduh {extension.upper()}",
                    cached[1],
                    file_name=f"dataflow-{run_id}.{extension}",
                    mime=mime,
                )


def main() -> None:
    st.set_page_config(page_title="DataFlow", layout="wide")
    st.sidebar.title("DataFlow")
    selected = st.sidebar.radio("Navigasi", PAGES, label_visibility="collapsed")
    st.title(selected)
    try:
        api = ApiClient(os.environ.get("DATAFLOW_DASHBOARD_BACKEND_URL", "http://127.0.0.1:8000"))
        with st.spinner("Memuat data…"):
            dict(zip(PAGES, (overview, data_ingestion, data_quality, automation, reports)))[
                selected
            ](api)
    except BackendError as error:
        st.error(str(error))
    except (KeyError, TypeError, ValueError):
        st.error("Backend mengembalikan struktur data yang tidak dapat dibaca.")


if __name__ == "__main__":
    main()
