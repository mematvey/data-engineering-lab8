from __future__ import annotations

import argparse

import pandas as pd
from common import RESULTS, catalog, fmt_int


def print_bronze_summary() -> None:
    table = catalog().load_table("bronze.vacancies")
    print(f"таблица: {table.name()}")
    print(f"расположение: {table.location()}")
    print(f"строк: {fmt_int(table.scan().count())}")
    print(f"колонок: {len(table.schema().columns)}")
    print(f"файлов данных: {len(list(table.scan().plan_files()))}")
    print(f"снапшотов: {len(table.snapshots())}")
    print("колонки:")
    print(", ".join(f"{c.name} {c.field_type}" for c in table.schema().columns))


def print_silver_summary() -> None:
    table = catalog().load_table("silver.vacancies")
    print(f"таблица: {table.name()}")
    print(f"расположение: {table.location()}")
    print(f"строк: {fmt_int(table.scan().count())}")
    print(f"партиции: {table.spec()}")
    print(f"файлов данных: {len(list(table.scan().plan_files()))}")
    checks = pd.read_csv(RESULTS / "quality_checks.csv")
    arrow = table.scan(selected_fields=("salary", "skills_count")).to_arrow()
    salary = arrow.column("salary").to_pylist()
    skill_counts = arrow.column("skills_count").to_pylist()

    n_salary = sum(amount is not None for amount in salary)
    n_skills = sum(bool(count) for count in skill_counts)
    n_both = sum(
        amount is not None and bool(count)
        for amount, count in zip(salary, skill_counts)
    )

    print(f"\nс зарплатой: {fmt_int(n_salary)}")
    print(f"с навыками: {fmt_int(n_skills)}")
    print(f"с навыками и зарплатой: {fmt_int(n_both)}")
    print("\nПроверка")
    print(checks.rename(columns={"проверка": "показатель"}).to_string(index=False))
    months = pd.read_csv(RESULTS / "silver_months.csv")
    print("\nвакансии по месяцам:")
    print(months.to_string(index=False))


def print_gold_counts(df: pd.DataFrame, label: str) -> None:
    medians = fmt_int(df["median_salary"].notna().sum())
    print(f"версия {label}: строк {fmt_int(len(df))}, с медианой {medians}")
    print(
        df.groupby("stack_size")
        .agg(стеков=("stack_key", "size"), медиан=("median_salary", "count"))
        .to_string()
    )


def print_hw3_summary() -> None:
    table = catalog().load_table("gold.salary_by_stack")
    df = (
        table.scan(snapshot_id=table.snapshot_by_name("hw3").snapshot_id)
        .to_arrow()
        .to_pandas()
    )
    print(f"таблица: {table.name()}")
    print_gold_counts(df, "hw3")


def print_current_gold_summary() -> None:
    table = catalog().load_table("gold.salary_by_stack")
    df = table.scan().to_arrow().to_pandas()
    print(f"таблица: {table.name()}")
    print_gold_counts(df, "min10")

    print("\nснапшоты:")
    print("snapshot_id | parent_id | операция")
    for snap in table.snapshots():
        parent_id = snap.parent_snapshot_id or "-"
        operation = snap.summary.operation.value
        print(f"{snap.snapshot_id} | {parent_id} | {operation}")
    print("\nссылки:")
    for name, ref in table.refs().items():
        print(f"{name}: {ref.snapshot_id} ({ref.snapshot_ref_type.value})")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Сводка по таблицам Iceberg")
    parser.add_argument(
        "command",
        nargs="?",
        choices=("bronze", "silver", "gold_hw3", "gold_min10"),
        default="gold_min10",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()

    if args.command == "bronze":
        print_bronze_summary()
    elif args.command == "silver":
        print_silver_summary()
    elif args.command == "gold_hw3":
        print_hw3_summary()
    else:
        print_current_gold_summary()


if __name__ == "__main__":
    main()
