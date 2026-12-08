from datetime import datetime, timedelta, timezone
from pathlib import Path
import csv
import random
import numpy as np
from src.db import get_connection

RAW_DIR = Path("data/raw")
OUTPUT_CSV = RAW_DIR / "settlement_batch_001.csv"


def generate_dataset(total_rows: int = 50_000, seed: int = 42) -> None:
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    rng = np.random.default_rng(seed)
    random.seed(seed)

    base_time = datetime.now(timezone.utc) - timedelta(days=1)
    num_accounts = 1_500
    accounts = [f"ACC-{i:05d}" for i in range(1, num_accounts + 1)]
    tx_types = ["DEBIT", "CREDIT"]

    base_tx_ids = [f"TX-{i:08d}" for i in range(1, total_rows + 1)]
    chosen_accounts = rng.choice(accounts, size=total_rows)
    chosen_types = rng.choice(tx_types, size=total_rows, p=[0.7, 0.3])

    is_usd = rng.random(total_rows) < 0.15
    currencies = np.where(is_usd, "USD", "CLP")
    amounts = np.where(
        is_usd,
        np.round(rng.uniform(5.0, 2500.0, size=total_rows), 2),
        np.round(rng.uniform(1000.0, 1_500_000.0, size=total_rows), 0),
    )

    offsets_minutes = rng.integers(0, 1440, size=total_rows)
    timestamps = [
        (base_time + timedelta(minutes=int(m))).strftime("%Y-%m-%d %H:%M:%S")
        for m in offsets_minutes
    ]

    rows: list[dict[str, str]] = []
    ledger_records: list[tuple[str, str, float, str, str]] = []

    for i in range(total_rows):
        tx_id = base_tx_ids[i]
        acc = str(chosen_accounts[i])
        curr = str(currencies[i])
        tx_type = str(chosen_types[i])
        amt = float(amounts[i])
        occurred = timestamps[i]

        if i % 25 != 0:
            ledger_records.append((tx_id, acc, amt, curr, "POSTED"))
        else:
            if i % 100 == 0:
                alt_curr = "USD" if curr == "CLP" else "CLP"
                ledger_records.append((tx_id, acc, amt, alt_curr, "POSTED"))
            else:
                diff = 250.0 if curr == "CLP" else 12.50
                ledger_records.append((tx_id, acc, round(amt + diff, 2), curr, "POSTED"))

        rows.append({
            "transaction_id": tx_id,
            "account_id": acc,
            "amount": f"{amt:.2f}",
            "currency": curr,
            "tx_type": tx_type,
            "occurred_at": occurred,
        })

    for j in range(1, 151):
        extra_id = f"TX-LEDGER-ONLY-{j:05d}"
        acc = str(accounts[j % len(accounts)])
        ledger_records.append((extra_id, acc, 15000.00, "CLP", "POSTED"))

    for dup_idx in range(100, 500):
        rows.append(rows[dup_idx].copy())

    for err_idx in range(1000, 1080):
        rows[err_idx]["amount"] = "INVALID_AMOUNT"
    for err_idx in range(1100, 1180):
        rows[err_idx]["currency"] = "EUR"
    for err_idx in range(1200, 1290):
        rows[err_idx]["occurred_at"] = "BAD_TIMESTAMP"

    random.shuffle(rows)

    with OUTPUT_CSV.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=["transaction_id", "account_id", "amount", "currency", "tx_type", "occurred_at"],
        )
        writer.writeheader()
        writer.writerows(rows)

    print(f"CSV generado en {OUTPUT_CSV} con {len(rows)} filas.")

    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.executemany(
                """
                INSERT IGNORE INTO internal_ledger (transaction_id, account_id, expected_amount, currency, status)
                VALUES (%s, %s, %s, %s, %s)
                """,
                ledger_records,
            )
        conn.commit()
    finally:
        conn.close()

    print(f"Insertados/verificados {len(ledger_records)} registros en internal_ledger.")


if __name__ == "__main__":
    generate_dataset()