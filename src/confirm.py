from __future__ import annotations

from collections import defaultdict

import pandas as pd
from common import BUCKET, RESULTS, S3_ENDPOINT, catalog, fmt_int, s3_client

GOLD = "gold.salary_by_stack"


def human(size: int) -> str:
    for unit in ("Б", "КБ", "МБ", "ГБ"):
        if size < 1024 or unit == "ГБ":
            return f"{size:.1f} {unit}" if unit != "Б" else f"{size} {unit}"
        size /= 1024
    return str(size)


def print_snapshot_history(gold) -> None:
    print(f"\nтаблица gold: {gold.location()}")
    print(f"текущий снапшот: {gold.current_snapshot().snapshot_id}")
    print("\nснапшоты:")
    print("snapshot_id | parent_id | операция")
    for snap in gold.snapshots():
        print(
            f"{snap.snapshot_id} | {snap.parent_snapshot_id or '-'} | "
            f"{snap.summary.operation.value if snap.summary else '-'}"
        )
    print("\nссылки:")
    for name, ref in gold.refs().items():
        print(f"{name}: {ref.snapshot_id} ({ref.snapshot_ref_type.value})")


def print_versions(gold) -> None:
    old_snapshot = gold.snapshot_by_name("hw3")
    hw3 = gold.scan(snapshot_id=old_snapshot.snapshot_id).to_arrow().to_pandas()
    current = gold.scan().to_arrow().to_pandas()
    print("\nверсии витрины:")
    versions = (
        ("hw3", old_snapshot.snapshot_id, hw3),
        ("min10", gold.current_snapshot().snapshot_id, current),
    )
    for label, snapshot_id, df in versions:
        print(
            f"{label}: строк {fmt_int(len(df))}, "
            f"с медианой {fmt_int(df['median_salary'].notna().sum())}, "
            f"снапшот {snapshot_id}"
        )

    top = (
        current[current["median_salary"].notna()]
        .sort_values(["stack_size", "salary_vacancies"], ascending=[True, False])
        .groupby("stack_size")
        .head(3)
    )
    print("\nверх витрины min10:")
    print(
        top[
            [
                "stack_size",
                "stack_key",
                "vacancies",
                "salary_vacancies",
                "median_salary",
            ]
        ].to_string(index=False)
    )


def print_bucket_summary() -> None:
    client = s3_client()
    totals = defaultdict(lambda: [0, 0])
    total_objects = 0
    total_bytes = 0
    pages = client.get_paginator("list_objects_v2").paginate(Bucket=BUCKET)
    for page in pages:
        for obj in page.get("Contents", []):
            prefix = "/".join(obj["Key"].split("/")[:2])
            size = obj["Size"]
            layer_total = totals[prefix]
            layer_total[0] += 1
            layer_total[1] += size

            total_objects += 1
            total_bytes += size

    print(f"бакет: {BUCKET}")
    print(f"endpoint: {S3_ENDPOINT}")
    print(f"объектов: {fmt_int(total_objects)}, объём: {human(total_bytes)}")
    print("\nобъекты по префиксам:")
    print("префикс | объектов | объём")
    rows = []
    for prefix, (count, size) in sorted(totals.items()):
        print(f"{prefix} | {fmt_int(count)} | {human(size)}")
        rows.append({"префикс": prefix, "объектов": count, "байт": size})
    pd.DataFrame(rows).to_csv(RESULTS / "s3_prefixes.csv", index=False)


def main() -> None:
    print_bucket_summary()

    gold = catalog().load_table(GOLD)
    print_snapshot_history(gold)
    print_versions(gold)


if __name__ == "__main__":
    main()
