from __future__ import annotations

import argparse
from itertools import islice

import pyarrow as pa
from common import (
    BUCKET,
    CSV_COLUMNS,
    RESULTS,
    WAREHOUSE,
    catalog,
    csv_path,
    drop_table_and_files,
    ensure_bucket,
    ensure_namespaces,
    fmt_int,
    spark,
)
from pyiceberg.schema import Schema
from pyiceberg.types import NestedField, StringType

TABLE = "bronze.vacancies"
BATCH = 20_000


def bronze_schema() -> Schema:
    return Schema(
        *[
            NestedField(i, name, StringType(), required=False)
            for i, name in enumerate(CSV_COLUMNS, start=1)
        ]
    )


def reset_table(cat) -> None:
    drop_table_and_files(cat, TABLE)
    cat.create_table(
        TABLE,
        schema=bronze_schema(),
        location=f"{WAREHOUSE}/bronze/vacancies",
    )


def read_csv():
    # в описаниях бывают переводы строк и кавычки внутри поля
    return (
        spark()
        .read.option("header", True)
        .option("inferSchema", False)
        .option("multiLine", True)
        .option("escape", '"')
        .csv(str(csv_path()))
        .select(*CSV_COLUMNS)
    )


def append_batches(table, vacancies) -> None:
    arrow_schema = table.schema().as_arrow()
    written = 0
    rows = vacancies.toLocalIterator()
    while True:
        batch = list(islice(rows, BATCH))
        if not batch:
            break
        arrow = pa.Table.from_pylist([r.asDict() for r in batch], schema=arrow_schema)
        table.append(arrow)
        written += len(batch)
        print(f"записано: {fmt_int(written)}")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--reset", action="store_true", help="пересоздать таблицу")
    return parser.parse_args()


def main() -> None:
    args = parse_args()

    RESULTS.mkdir(parents=True, exist_ok=True)
    ensure_bucket()
    cat = catalog()
    ensure_namespaces(cat)

    if args.reset:
        reset_table(cat)
    table = cat.load_table(TABLE)
    print(f"таблица: {table.name()}, расположение: {table.location()}")

    vacancies = read_csv()
    total = vacancies.count()
    print(f"строк в CSV: {fmt_int(total)}")

    append_batches(table, vacancies)

    table = cat.load_table(TABLE)
    in_table = table.scan().count()
    print(f"строк в bronze.vacancies: {fmt_int(in_table)}")
    print(f"файлов данных: {len(table.scan().plan_files())}")
    print(f"снапшотов: {len(table.snapshots())}")
    print(f"бакет: {BUCKET}")


if __name__ == "__main__":
    main()
