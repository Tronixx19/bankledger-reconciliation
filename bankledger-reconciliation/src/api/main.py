from fastapi import FastAPI, Header, HTTPException, Query
from src.api.schemas import (
    BatchMetricsResponse,
    DiscrepancyItem,
    IngestTriggerRequest,
    IngestTriggerResponse,
)
from src.db import get_connection
from src.etl.pipeline import run_reconciliation_pipeline

app = FastAPI(
    title="BankLedger Reconciliation & Ingestion API",
    version="1.0.0",
    description="Servicio de ingesta idempotente (Bronze/Silver/Gold) y auditoría de conciliación bancaria.",
)


@app.get("/health")
def health_check() -> dict[str, str]:
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT 1 AS ok")
            cur.fetchone()
    finally:
        conn.close()
    return {"status": "ok", "database": "mysql"}


@app.post("/api/v1/ingest/trigger", response_model=IngestTriggerResponse)
def trigger_ingest(
    payload: IngestTriggerRequest,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
) -> IngestTriggerResponse:
    effective_batch_id = payload.batch_id or idempotency_key
    try:
        result = run_reconciliation_pipeline(
            csv_path=payload.csv_path,
            batch_id=effective_batch_id,
        )
    except FileNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Error en pipeline ETL: {exc}") from exc
    return IngestTriggerResponse(**result)


@app.get("/api/v1/reconciliation/discrepancies", response_model=list[DiscrepancyItem])
def list_discrepancies(
    batch_id: str | None = Query(default=None),
    severity: str | None = Query(default=None, pattern="^(LOW|MEDIUM|HIGH)$"),
    discrepancy_type: str | None = Query(default=None),
    resolved: bool | None = Query(default=None),
    limit: int = Query(default=50, ge=1, le=500),
) -> list[DiscrepancyItem]:
    clauses: list[str] = []
    params: list[object] = []

    if batch_id:
        clauses.append("batch_id = %s")
        params.append(batch_id)
    if severity:
        clauses.append("severity = %s")
        params.append(severity)
    if discrepancy_type:
        clauses.append("discrepancy_type = %s")
        params.append(discrepancy_type)
    if resolved is not None:
        clauses.append("resolved = %s")
        params.append(int(resolved))

    where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    sql = f"""
        SELECT reconciliation_id, batch_id, transaction_id, account_id,
               discrepancy_type, acquirer_amount, ledger_amount, diff_amount,
               severity, resolved, detected_at
        FROM reconciliation_results
        {where_sql}
        ORDER BY reconciliation_id ASC
        LIMIT %s
    """
    params.append(limit)

    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            rows = cur.fetchall()
    finally:
        conn.close()

    return [
        DiscrepancyItem(
            **{**r, "resolved": bool(r["resolved"])}
        )
        for r in rows
    ]


@app.get("/api/v1/batches/{batch_id}/metrics", response_model=BatchMetricsResponse)
def get_batch_metrics(batch_id: str) -> BatchMetricsResponse:
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT batch_id, source_filename, file_sha256, total_rows,
                       clean_rows, quarantine_rows, status, created_at
                FROM raw_batches
                WHERE batch_id = %s
                """,
                (batch_id,),
            )
            batch = cur.fetchone()
            if not batch:
                raise HTTPException(status_code=404, detail=f"Lote '{batch_id}' no encontrado.")

            cur.execute(
                "SELECT COUNT(*) AS cnt FROM reconciliation_results WHERE batch_id = %s",
                (batch_id,),
            )
            disc_count = cur.fetchone()["cnt"]
    finally:
        conn.close()

    return BatchMetricsResponse(**batch, discrepancy_count=disc_count)