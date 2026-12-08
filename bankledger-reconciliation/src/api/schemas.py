from datetime import datetime
from decimal import Decimal
from pydantic import BaseModel, Field


class IngestTriggerRequest(BaseModel):
    csv_path: str = Field(
        default="data/raw/settlement_batch_001.csv",
        description="Ruta relativa o absoluta del archivo CSV de liquidación",
    )
    batch_id: str | None = Field(
        default=None,
        description="Identificador opcional del lote; si se omite se deriva del SHA-256",
    )


class IngestTriggerResponse(BaseModel):
    batch_id: str
    total_rows_in_file: int
    unique_clean_rows: int
    quarantined_rows: int
    discrepancies_detected: int
    elapsed_seconds: float
    status: str


class DiscrepancyItem(BaseModel):
    reconciliation_id: int
    batch_id: str
    transaction_id: str
    account_id: str
    discrepancy_type: str
    acquirer_amount: Decimal | None = None
    ledger_amount: Decimal | None = None
    diff_amount: Decimal | None = None
    severity: str
    resolved: bool
    detected_at: datetime


class BatchMetricsResponse(BaseModel):
    batch_id: str
    source_filename: str
    file_sha256: str
    total_rows: int
    clean_rows: int
    quarantine_rows: int
    discrepancy_count: int
    status: str
    created_at: datetime