from __future__ import annotations

import argparse

import pandas as pd
from common import (
    MAX_SALARY,
    MIN_SALARY,
    NET,
    RESULTS,
    WAREHOUSE,
    catalog,
    drop_table_and_files,
    ensure_bucket,
    ensure_namespaces,
    fmt_int,
    skills_expr,
    spark,
    variant_filter,
)
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import IdentityTransform
from pyiceberg.types import (
    BooleanType,
    DateType,
    DoubleType,
    IntegerType,
    ListType,
    NestedField,
    StringType,
)
from pyspark.sql import functions as F

TABLE = "silver.vacancies"
BRONZE = "bronze.vacancies"
READ_FIELDS = (
    "vacancy_id",
    "name",
    "role",
    "area",
    "experience",
    "employer_name",
    "published_at",
    "snapshot_date",
    "salary_from",
    "salary_to",
    "currency",
    "gross",
    "key_skills",
)


OUTPUT_FIELDS = (
    "vacancy_id",
    "name",
    "role",
    "area",
    "experience",
    "employer_name",
    "published_at",
    "snapshot_date",
    "salary_from",
    "salary_to",
    "currency",
    "gross",
    "skills",
    "skills_count",
    "salary",
    "published_month",
    "is_future",
    "salary_reversed",
)


def silver_schema() -> Schema:
    return Schema(
        NestedField(1, "vacancy_id", StringType(), required=False),
        NestedField(2, "name", StringType(), required=False),
        NestedField(3, "role", StringType(), required=False),
        NestedField(4, "area", StringType(), required=False),
        NestedField(5, "experience", StringType(), required=False),
        NestedField(6, "employer_name", StringType(), required=False),
        NestedField(7, "published_at", DateType(), required=False),
        NestedField(8, "snapshot_date", DateType(), required=False),
        NestedField(9, "salary_from", DoubleType(), required=False),
        NestedField(10, "salary_to", DoubleType(), required=False),
        NestedField(11, "currency", StringType(), required=False),
        NestedField(12, "gross", BooleanType(), required=False),
        NestedField(
            13,
            "skills",
            ListType(element_id=113, element_type=StringType(), element_required=False),
            required=False,
        ),
        NestedField(14, "skills_count", IntegerType(), required=False),
        NestedField(15, "salary", DoubleType(), required=False),
        NestedField(16, "published_month", StringType(), required=False),
        NestedField(17, "is_future", BooleanType(), required=False),
        NestedField(18, "salary_reversed", BooleanType(), required=False),
    )


SPEC = PartitionSpec(
    PartitionField(
        source_id=16,
        field_id=1000,
        transform=IdentityTransform(),
        name="published_month",
    )
)


def reset_table(cat) -> None:
    drop_table_and_files(cat, TABLE)
    cat.create_table(
        TABLE,
        schema=silver_schema(),
        partition_spec=SPEC,
        location=f"{WAREHOUSE}/silver/vacancies",
    )


def write_summaries(sdf, checks: dict[str, int]) -> None:
    check_table = pd.DataFrame(checks.items(), columns=["проверка", "значение"])
    check_table.to_csv(RESULTS / "quality_checks.csv", index=False)

    print("\nПроверка")
    print(check_table.rename(columns={"проверка": "показатель"}).to_string(index=False))

    months = (
        sdf.groupBy("published_month")
        .agg({"*": "count", "salary": "count"})
        .orderBy("published_month")
        .toPandas()
    )
    months.columns = ["месяц", "вакансий", "с зарплатой"]
    months.to_csv(RESULTS / "silver_months.csv", index=False)
    print("\nпартиции по месяцам:")
    print(months.to_string(index=False))


def clean_vacancies(sdf, checks: dict[str, int]):
    text_cols = [
        "vacancy_id",
        "name",
        "role",
        "area",
        "experience",
        "employer_name",
        "salary_from",
        "salary_to",
        "currency",
        "gross",
        "key_skills",
    ]
    for col in text_cols:
        sdf = sdf.withColumn(col, F.trim(col))

    sdf = sdf.filter(variant_filter())
    n_variant = sdf.count()
    print(f"вакансий варианта 9: {fmt_int(n_variant)}")
    checks["вакансий варианта 9"] = n_variant

    # без id не найти дубли, без роли и названия не проверить вариант, без даты не выбрать месяц
    required = ["vacancy_id", "name", "role", "published_at"]
    required_bad = None
    for col in required:
        cond = F.col(col).isNull() | (F.col(col) == "")
        required_bad = cond if required_bad is None else required_bad | cond
    checks["без обязательных полей"] = sdf.filter(required_bad).count()
    sdf = sdf.filter(~required_bad)

    # повтор одного id искусственно увеличивает частоты навыков
    duplicate_ids = sdf.groupBy("vacancy_id").count().filter("count > 1")
    checks["дублей vacancy_id"] = duplicate_ids.count()
    sdf = sdf.dropDuplicates(["vacancy_id"])

    # убираем записи с неразобранной датой, иначе не определить месяц публикации
    sdf = sdf.withColumn("published_at", F.col("published_at").try_cast("date"))
    sdf = sdf.withColumn("snapshot_date", F.col("snapshot_date").try_cast("date"))
    checks["неразобранная дата публикации"] = sdf.filter(
        F.col("published_at").isNull()
    ).count()
    sdf = sdf.filter(F.col("published_at").isNotNull())

    sdf = prepare_salary(sdf, checks)

    # считаем списки, которые стали короче после удаления пустых элементов и повторов
    sdf = sdf.withColumn("skills", skills_expr("key_skills"))
    raw_parts = F.split(F.trim("key_skills"), ";")
    shorter_skills = F.size(raw_parts) != F.size("skills")
    checks["навыки изменились при разборе"] = sdf.filter(shorter_skills).count()
    checks["вакансий без навыков"] = sdf.filter(F.size("skills") == 0).count()

    # помечаем публикации позже снимка, чтобы видеть несостыковки в выгрузке
    sdf = sdf.withColumn(
        "is_future",
        F.col("published_at").isNotNull()
        & F.col("snapshot_date").isNotNull()
        & (F.col("published_at") > F.col("snapshot_date")),
    )
    checks["публикация позже снимка"] = sdf.filter(F.col("is_future")).count()

    sdf = sdf.withColumn("skills_count", F.size("skills"))
    sdf = sdf.withColumn("published_month", F.date_format("published_at", "yyyy-MM"))
    sdf = sdf.withColumn("salary_reversed", F.col("salary_from") > F.col("salary_to"))

    return sdf.select(*OUTPUT_FIELDS)


def prepare_salary(sdf, checks: dict[str, int]):
    # помечаем вилки, где нижняя граница выше верхней, середина от этого не меняется
    sdf = sdf.withColumn("salary_from", F.col("salary_from").try_cast("double"))
    sdf = sdf.withColumn("salary_to", F.col("salary_to").try_cast("double"))
    checks["перевёрнутая вилка"] = sdf.filter(
        F.col("salary_from").isNotNull()
        & F.col("salary_to").isNotNull()
        & (F.col("salary_from") > F.col("salary_to"))
    ).count()

    mid = (
        F.when(F.col("salary_from").isNull() & F.col("salary_to").isNull(), F.lit(None))
        .when(F.col("salary_from").isNull(), F.col("salary_to"))
        .when(F.col("salary_to").isNull(), F.col("salary_from"))
        .otherwise((F.col("salary_from") + F.col("salary_to")) / 2)
    )

    gross = F.lower(F.col("gross")) == "true"
    net = mid * F.when(gross, F.lit(NET)).otherwise(F.lit(1.0))
    rur_net = F.when(F.col("currency") == "RUR", net)

    # без курса зарплату в другой валюте нельзя включить в рублёвую медиану
    checks["валюта не RUR"] = sdf.filter(
        net.isNotNull() & (F.col("currency").isNull() | (F.col("currency") != "RUR"))
    ).count()

    # проверяем сумму на руки, чтобы крайние значения не попали в медиану
    below_limit = rur_net.isNotNull() & (rur_net < MIN_SALARY)
    above_limit = rur_net.isNotNull() & (rur_net > MAX_SALARY)
    checks["зарплата ниже 10 000"] = sdf.filter(below_limit).count()
    checks["зарплата выше 2 000 000"] = sdf.filter(above_limit).count()

    salary = F.when(
        (F.col("currency") == "RUR")
        & net.isNotNull()
        & (net >= MIN_SALARY)
        & (net <= MAX_SALARY),
        net,
    )
    return sdf.withColumn("salary", salary)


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
    print(f"партиции: {table.spec()}")

    bronze = cat.load_table(BRONZE)
    arrow = bronze.scan(selected_fields=READ_FIELDS).to_arrow()
    pdf = arrow.to_pandas()
    pdf = pdf.astype(object).where(pd.notna(pdf), None)
    sdf = spark().createDataFrame(pdf)
    n_bronze = sdf.count()
    print(f"строк в bronze: {fmt_int(n_bronze)}")
    checks = {"строк в bronze": n_bronze}

    sdf = clean_vacancies(sdf, checks)

    n_silver = sdf.count()
    n_salary = sdf.filter(F.col("salary").isNotNull()).count()
    print(f"строк в silver: {fmt_int(n_silver)}")
    print(f"из них с зарплатой в рублях: {fmt_int(n_salary)}")
    checks["строк в silver"] = n_silver
    checks["строк с зарплатой"] = n_salary

    arrow_out = sdf.toArrow().cast(table.schema().as_arrow())
    table.append(arrow_out)
    table = cat.load_table(TABLE)
    print(f"строк в silver.vacancies: {fmt_int(table.scan().count())}")
    print(f"файлов данных: {len(list(table.scan().plan_files()))}")
    print(f"снапшотов: {len(table.snapshots())}")

    write_summaries(sdf, checks)


if __name__ == "__main__":
    main()
