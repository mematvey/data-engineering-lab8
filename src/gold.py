from __future__ import annotations

import argparse
from itertools import combinations

import pandas as pd
from common import (
    RESULTS,
    WAREHOUSE,
    catalog,
    drop_table_and_files,
    ensure_bucket,
    ensure_namespaces,
    fmt_int,
    spark,
)
from pyiceberg.schema import Schema
from pyiceberg.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    ListType,
    LongType,
    NestedField,
)
from pyiceberg.types import (
    StringType as IcebergString,
)
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, StringType

TABLE = "gold.salary_by_stack"
SILVER = "silver.vacancies"
THRESHOLD_HW3 = 30
THRESHOLD_NEW = 10


def gold_schema() -> Schema:
    return Schema(
        NestedField(1, "stack_size", IntegerType(), required=False),
        NestedField(2, "stack_key", IcebergString(), required=False),
        NestedField(
            3,
            "skills",
            ListType(
                element_id=103, element_type=IcebergString(), element_required=False
            ),
            required=False,
        ),
        NestedField(4, "vacancies", LongType(), required=False),
        NestedField(5, "salary_vacancies", LongType(), required=False),
        NestedField(6, "median_salary", DoubleType(), required=False),
        NestedField(7, "threshold", IntegerType(), required=False),
        NestedField(8, "median_available", BooleanType(), required=False),
    )


@F.udf(ArrayType(ArrayType(StringType())))
def combos(skills, k):
    if not skills or len(skills) < k:
        return []
    return [list(c) for c in combinations(skills, k)]


def reset_table(cat) -> None:
    drop_table_and_files(cat, TABLE)
    cat.create_table(
        TABLE,
        schema=gold_schema(),
        location=f"{WAREHOUSE}/gold/salary_by_stack",
    )


def stack_frame(sdf, size: int):
    base = sdf.select("vacancy_id", "salary", "skills").filter(F.size("skills") >= size)
    if size == 1:
        exploded = base.select(
            "vacancy_id", "salary", F.explode("skills").alias("skill")
        ).withColumn("stack", F.array("skill"))
    else:
        exploded = base.select(
            "vacancy_id",
            "salary",
            F.explode(combos("skills", F.lit(size))).alias("stack"),
        )

    return exploded.withColumn("stack_key", F.array_join(F.array_sort("stack"), " | "))


def aggregate_stacks(vacancies):
    # в частоту входят все вакансии, в медиану только вакансии с зарплатой
    frames = []
    for size in (1, 2, 3):
        frames.append(
            stack_frame(vacancies, size)
            .groupBy("stack_key")
            .agg(
                F.count("*").alias("vacancies"),
                F.count("salary").alias("salary_vacancies"),
                F.median("salary").alias("median_salary_raw"),
            )
            .withColumn("stack_size", F.lit(size))
        )

    stacks = frames[0]
    for frame in frames[1:]:
        stacks = stacks.unionByName(frame)

    return stacks


def apply_salary_threshold(stacks, threshold: int):
    return (
        stacks.withColumn(
            "median_available", F.col("salary_vacancies") >= F.lit(threshold)
        )
        .withColumn(
            "median_salary",
            F.when(F.col("median_available"), F.col("median_salary_raw")),
        )
        .withColumn(
            "skills",
            F.transform(F.split("stack_key", "\\|"), lambda x: F.trim(x)),
        )
        .withColumn("threshold", F.lit(threshold))
        .select(
            "stack_size",
            "stack_key",
            "skills",
            "vacancies",
            "salary_vacancies",
            "median_salary",
            "threshold",
            "median_available",
        )
        .orderBy("stack_size", F.col("salary_vacancies").desc(), "stack_key")
    )


def write_version(cat, table, sdf, threshold: int, tag: str | None = None):
    arrow = sdf.toArrow().cast(table.schema().as_arrow())
    table.overwrite(arrow)
    table = cat.load_table(TABLE)
    snapshot = table.current_snapshot()
    print(f"версия с порогом {threshold}: снапшот {snapshot.snapshot_id}")
    if tag:
        # закрепляем снапшот, чтобы прочитать его после перезаписи
        table.manage_snapshots().create_tag(snapshot.snapshot_id, tag).commit()
        print(f"тег {tag} на снапшоте {snapshot.snapshot_id}")
    return table


def print_snapshots(table) -> None:
    print("\nистория снапшотов:")
    print("snapshot_id | parent_id | операция | строки")
    for snap in table.snapshots():
        rows = ""
        if snap.summary:
            rows = snap.summary.get("added-records") or snap.summary.get(
                "total-records", ""
            )
        parent_id = snap.parent_snapshot_id or "-"
        operation = snap.summary.operation.value if snap.summary else "-"
        print(f"{snap.snapshot_id} | {parent_id} | {operation} | {rows}")
    refs = table.refs()
    print("\nссылки:")
    for name, ref in refs.items():
        print(f"{name}: {ref.snapshot_id} ({ref.snapshot_ref_type.value})")


def print_version_counts(stacks, label: str) -> None:
    total = stacks.count()
    available = stacks.filter("median_available").count()
    print(f"стеков в {label}: {fmt_int(total)}, с медианой: {fmt_int(available)}")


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

    source = cat.load_table(SILVER)
    arrow = source.scan(
        selected_fields=("vacancy_id", "skills", "salary", "published_month")
    ).to_arrow()
    rows = arrow.to_pandas()
    rows = rows.astype(object).where(pd.notna(rows), None)
    vacancies = spark().createDataFrame(rows)
    print(f"строк в silver: {fmt_int(vacancies.count())}")

    stacks = aggregate_stacks(vacancies).cache()
    try:
        hw3 = apply_salary_threshold(stacks, THRESHOLD_HW3)
        print_version_counts(hw3, "версии hw3")
        table = write_version(cat, table, hw3, THRESHOLD_HW3, tag="hw3")
        hw3.toPandas().to_csv(RESULTS / "gold_v1_hw3.csv", index=False)

        min10 = apply_salary_threshold(stacks, THRESHOLD_NEW)
        print_version_counts(min10, "новой версии")
        table = write_version(cat, table, min10, THRESHOLD_NEW)
        min10.toPandas().to_csv(RESULTS / "gold_v2_min10.csv", index=False)
    finally:
        stacks.unpersist()

    print_snapshots(table)


if __name__ == "__main__":
    main()
