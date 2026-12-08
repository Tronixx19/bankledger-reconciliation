from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
import hashlib
import json
import time
import polars as pl
from src.db import get_connection

VALID_CURRENCIES = {"CLP", "USD"}
VALID_TX_TYPES = {"DEBIT", "CREDIT"}


def compute_sha256(file_path: Path) -> str:
    hasher = hashlib.sha256()
    with file_path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            hasher.update(chunk)
    return hasher.hexdigest()


def _parse_amount(raw_val: object) -> tuple[Decimal | None, str | None]:
    if raw_val is None:
        return None, "NULL_AMOUNT"
    s = str(raw_val).strip()
    if s == "" or s.lower() in {"nan", "none", "null"}:
        return None, "EMPTY_AMOUNT"
    try:
        val = Decimal(s)
    except InvalidOperation:
        return None, "INVALID_AMOUNT_FORMAT"
    if not val.is_finite() or val == Decimal("0"):
        return None, "NON_FINITE_OR_ZERO_AMOUNT"
    return val.quantize(Decimal("0.01")), None


def _parse_timestamp(raw_val: object) -> tuple[datetime | None, str | None]:
    if raw_val is None:
        return None, "NULL_TIMESTAMP"
    s = str(raw_val).strip()
    if not s:
        return None, "EMPTY_TIMESTAMP"
    for fmt in (
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%dT%H:%M:%S%z",
        "%Y-%m-%dT%H:%M:%S.%f%z",
        "%Y-%m-%dT%H:%M:%S",
    ):
        try:
            dt = datetime.strptime(s, fmt)
            if dt.tzinfo is not None:
                dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
            return dt, None
        except ValueError:
            continue
    return None, "INVALID_TIMESTAMP_FORMAT"


def _classify_severity(currency: str, diff_abs: Decimal) -> str:
    if currency == "CLP":
        if diff_abs >= Decimal("100000"):
            return "HIGH"
        if diff_abs >= Decimal("5000"):
            return "MEDIUM"
        return "LOW"
    if diff_abs >= Decimal("500"):
        return "HIGH"
    if diff_abs >= Decimal("25"):
        return "MEDIUM"
    return "LOW"


def run_reconciliation_pipeline(
    csv_path: str | Path, batch_id: str | None = None
) -> dict:
    start_perf = time.perf_counter()
    path = Path(csv_path)
    if not path.exists():
        raise FileNotFoundError(f"Archivo no encontrado: {path}")

    file_hash = compute_sha256(path)
    resolved_batch_id = batch_id or f"BATCH-{file_hash[:12].upper()}"

    df = pl.read_csv(path, infer_schema=False)
    total_rows = df.height
    df_dedup = df.unique(subset=["transaction_id"], keep="first", maintain_order=True)

    clean_rows_to_insert: list[tuple] = []
    quarantine_rows_to_insert: list[tuple] = []

    for row in df_dedup.iter_rows(named=True):
        tx_id = str(row.get("transaction_id") or "").strip()
        acc_id = str(row.get("account_id") or "").strip()
        curr = str(row.get("currency") or "").strip().upper()
        tx_type = str(row.get("tx_type") or "").strip().upper()

        reasons: list[str] = []
        if not tx_id:
            reasons.append("MISSING_TRANSACTION_ID")
        if not acc_id:
            reasons.append("MISSING_ACCOUNT_ID")
        if curr not in VALID_CURRENCIES:
            reasons.append(f"INVALID_CURRENCY:{curr or 'EMPTY'}")
        if tx_type not in VALID_TX_TYPES:
            reasons.append(f"INVALID_TX_TYPE:{tx_type or 'EMPTY'}")

        amount_dec, amt_err = _parse_amount(row.get("amount"))
        if amt_err:
            reasons.append(amt_err)

        occurred_dt, ts_err = _parse_timestamp(row.get("occurred_at"))
        if ts_err:
            reasons.append(ts_err)

        if reasons:
            quarantine_rows_to_insert.append((
                resolved_batch_id,
                tx_id or None,
                json.dumps(row, ensure_ascii=False),
                "; ".join(reasons),
            ))
        else:
            clean_rows_to_insert.append((
                tx_id,
                resolved_batch_id,
                acc_id,
                amount_dec,
                curr,
                tx_type,
                occurred_dt,
            ))

    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT IGNORE INTO raw_batches
                    (batch_id, source_filename, file_sha256, total_rows, clean_rows, quarantine_rows, status)
                VALUES (%s, %s, %s, %s, %s, %s, 'PROCESSING')
                """,
                (
                    resolved_batch_id,
                    path.name,
                    file_hash,
                    total_rows,
                    len(clean_rows_to_insert),
                    len(quarantine_rows_to_insert),
                ),
            )

            cur.execute(
                "SELECT COUNT(*) AS cnt FROM quarantine_transactions WHERE batch_id = %s",
                (resolved_batch_id,),
            )
            existing_q = cur.fetchone()["cnt"]
            if existing_q == 0 and quarantine_rows_to_insert:
                cur.executemany(
                    """
                    INSERT INTO quarantine_transactions
                        (batch_id, raw_transaction_id, raw_payload, reject_reason)
                    VALUES (%s, %s, %s, %s)
                    """,
                    quarantine_rows_to_insert,
                )

            if clean_rows_to_insert:
                cur.executemany(
                    """
                    INSERT IGNORE INTO clean_transactions
                        (transaction_id, batch_id, account_id, amount, currency, tx_type, occurred_at)
                    VALUES (%s, %s, %s, %s, %s, %s, %s)
                    """,
                    clean_rows_to_insert,
                )

            cur.execute(
                """
                SELECT transaction_id, account_id, amount, currency
                FROM clean_transactions
                WHERE batch_id = %s
                """,
                (resolved_batch_id,),
            )
            clean_db_rows = cur.fetchall()

            cur.execute(
                "SELECT transaction_id, account_id, expected_amount, currency FROM internal_ledger"
            )
            ledger_rows = cur.fetchall()

            clean_map = {r["transaction_id"]: r for r in clean_db_rows}
            ledger_map = {r["transaction_id"]: r for r in ledger_rows}

            discrepancies: list[tuple] = []

            for tx_id, c_row in clean_map.items():
                l_row = ledger_map.get(tx_id)
                c_amt = Decimal(str(c_row["amount"]))
                c_curr = c_row["currency"]
                acc_id = c_row["account_id"]

                if l_row is None:
                    discrepancies.append((
                        resolved_batch_id,
                        tx_id,
                        acc_id,
                        "MISSING_IN_LEDGER",
                        c_amt,
                        None,
                        c_amt,
                        _classify_severity(c_curr, abs(c_amt)),
                    ))
                    continue

                l_amt = Decimal(str(l_row["expected_amount"]))
                l_curr = l_row["currency"]

                if c_curr != l_curr:
                    discrepancies.append((
                        resolved_batch_id,
                        tx_id,
                        acc_id,
                        "CURRENCY_MISMATCH",
                        c_amt,
                        l_amt,
                        None,
                        "HIGH",
                    ))
                elif c_amt != l_amt:
                    diff = c_amt - l_amt
                    discrepancies.append((
                        resolved_batch_id,
                        tx_id,
                        acc_id,
                        "AMOUNT_MISMATCH",
                        c_amt,
                        l_amt,
                        diff,
                        _classify_severity(c_curr, abs(diff)),
                    ))

            for tx_id, l_row in ledger_map.items():
                if tx_id not in clean_map:
                    l_amt = Decimal(str(l_row["expected_amount"]))
                    l_curr = l_row["currency"]
                    discrepancies.append((
                        resolved_batch_id,
                        tx_id,
                        l_row["account_id"],
                        "MISSING_IN_ACQUIRER",
                        None,
                        l_amt,
                        -l_amt,
                        _classify_severity(l_curr, abs(l_amt)),
                    ))

            if discrepancies:
                cur.executemany(
                    """
                    INSERT IGNORE INTO reconciliation_results
                        (batch_id, transaction_id, account_id, discrepancy_type,
                         acquirer_amount, ledger_amount, diff_amount, severity)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                    """,
                    discrepancies,
                )

            cur.execute(
                """
                UPDATE raw_batches
                SET status = 'RECONCILED',
                    clean_rows = %s,
                    quarantine_rows = %s
                WHERE batch_id = %s
                """,
                (len(clean_rows_to_insert), len(quarantine_rows_to_insert), resolved_batch_id),
            )

        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()

    elapsed_sec = round(time.perf_counter() - start_perf, 3)
    return {
        "batch_id": resolved_batch_id,
        "total_rows_in_file": total_rows,
        "unique_clean_rows": len(clean_rows_to_insert),
        "quarantined_rows": len(quarantine_rows_to_insert),
        "discrepancies_detected": len(discrepancies),
        "elapsed_seconds": elapsed_sec,
        "status": "RECONCILED",
    }


if __name__ == "__main__":
    summary = run_reconciliation_pipeline("data/raw/settlement_batch_001.csv")
    print(json.dumps(summary, indent=2, ensure_ascii=False))