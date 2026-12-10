from __future__ import annotations

import os
import shutil
import sys
from pathlib import Path

from pyiceberg.exceptions import NoSuchTableError

# сохраняем короткий путь для Java, а по реальному пути ищем прошлые задания
ROOT = Path(__file__).absolute().parent.parent
REAL_ROOT = Path(__file__).resolve().parent.parent
TASK_ROOT = REAL_ROOT.parent


def load_local_env(path: Path) -> None:
    if not path.exists():
        return

    for line in path.read_text(encoding="utf-8-sig").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue

        name, value = line.split("=", 1)
        os.environ.setdefault(name.strip(), value.strip().strip('"'))


load_local_env(ROOT / ".env")

DEFAULT_CSV = TASK_ROOT / "task2" / "data" / "it_vacancies_2024.csv"
DEFAULT_HW3_RESULTS = TASK_ROOT / "task3" / "results"
WINDOWS_TEMP = Path.home() / "AppData" / "Local" / "Temp"

CSV_SOURCE = Path(os.environ.get("HW8_CSV", str(DEFAULT_CSV)))
HW3_RESULTS = Path(os.environ.get("HW8_HW3_RESULTS", str(DEFAULT_HW3_RESULTS)))
TEMP = Path(os.environ.get("HW8_TEMP", str(WINDOWS_TEMP / "hw8")))
JDK_DEFAULT = Path(os.environ.get("HW8_JDK", str(WINDOWS_TEMP / "jdk17")))

S3_ENDPOINT = os.environ.get("S3_ENDPOINT", "http://localhost:9100")
S3_REGION = os.environ.get("S3_REGION", "us-east-1")
BUCKET = os.environ.get("HW8_BUCKET", "hw8-lake")
WAREHOUSE = f"s3://{BUCKET}/warehouse"

CATALOG_DIR = ROOT / "catalog"
CATALOG_DB = Path(os.environ.get("HW8_CATALOG_DB", str(CATALOG_DIR / "hw8.db")))
RESULTS = ROOT / "results"

ROLES = ("Программист, разработчик", "Руководитель группы разработки")
NAME_REGEX = (
    r"android|андроид|(^|[^a-z])ios([^a-z]|$)|swift|kotlin|flutter|react.native"
    r"|objective-c|xamarin|ionic|mobile|мобильн"
)

CSV_COLUMNS = [
    "source",
    "vacancy_id",
    "status",
    "snapshot_date",
    "published_at",
    "area",
    "employer_id",
    "employer_inn",
    "employer_ogrn",
    "employer_name",
    "name",
    "role",
    "sphere",
    "salary_from",
    "salary_to",
    "currency",
    "gross",
    "experience",
    "schedule",
    "employment",
    "key_skills",
    "description",
    "url",
]

NET = 0.87
MIN_SALARY = 10_000
MAX_SALARY = 2_000_000


def ensure_java() -> str:
    candidates = (
        os.environ.get("HW8_JAVA_HOME"),
        os.environ.get("JAVA_HOME"),
        str(JDK_DEFAULT),
    )

    for candidate in candidates:
        if not candidate:
            continue
        home = Path(candidate)
        java = home / "bin" / "java.exe"
        if java.exists():
            os.environ["JAVA_HOME"] = str(home)
            os.environ["PATH"] = str(home / "bin") + os.pathsep + os.environ.get("PATH", "")
            return str(home)
    raise RuntimeError(f"JDK 17 не найден: нет java.exe в {JDK_DEFAULT}")


def csv_path() -> Path:
    TEMP.mkdir(parents=True, exist_ok=True)
    dst = TEMP / "it_vacancies_2024.csv"
    if not dst.exists():
        try:
            os.link(CSV_SOURCE, dst)
        except OSError:
            shutil.copy2(CSV_SOURCE, dst)
    return dst


def spark():
    ensure_java()
    # без SPARK_HOME Spark на Windows не находит launcher
    import pyspark

    os.environ.setdefault(
        "SPARK_HOME", str(Path(pyspark.__file__).absolute().parent)
    )
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    spark_tmp = TEMP / "spark-tmp"
    warehouse = TEMP / "spark-warehouse"
    spark_tmp.mkdir(parents=True, exist_ok=True)
    warehouse.mkdir(parents=True, exist_ok=True)

    from pyspark.sql import SparkSession

    return (
        SparkSession.builder.master("local[4]")
        .appName("hw8-iceberg")
        .config("spark.driver.memory", "6g")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.local.dir", str(spark_tmp))
        .config("spark.sql.warehouse.dir", str(warehouse))
        .config("spark.sql.parquet.compression.codec", "zstd")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .config("spark.pyspark.python", sys.executable)
        .config("spark.pyspark.driver.python", sys.executable)
        .getOrCreate()
    )


def rustfs_credentials() -> tuple[str, str]:
    keys = ("RUSTFS_ACCESS_KEY", "RUSTFS_SECRET_KEY")
    access_key, secret_key = (os.environ.get(key) for key in keys)
    if not access_key or not secret_key:
        raise RuntimeError(
            "Укажите RUSTFS_ACCESS_KEY и RUSTFS_SECRET_KEY "
            "в .env или переменных окружения"
        )
    return access_key, secret_key


def catalog():
    from pyiceberg.catalog import load_catalog

    CATALOG_DIR.mkdir(parents=True, exist_ok=True)
    access_key, secret_key = rustfs_credentials()

    return load_catalog(
        "hw8",
        **{
            "type": "sql",
            "uri": f"sqlite:///{CATALOG_DB.as_posix()}",
            "warehouse": WAREHOUSE,
            "s3.endpoint": S3_ENDPOINT,
            "s3.access-key-id": access_key,
            "s3.secret-access-key": secret_key,
            "s3.region": S3_REGION,
            "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO",
        },
    )


def s3_client():
    import boto3
    from botocore.config import Config

    access_key, secret_key = rustfs_credentials()
    return boto3.client(
        "s3",
        endpoint_url=S3_ENDPOINT,
        region_name=S3_REGION,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        config=Config(retries={"max_attempts": 5}, connect_timeout=10, read_timeout=120),
    )


def drop_table_and_files(cat, table_name: str) -> None:
    try:
        location = cat.load_table(table_name).location()
    except NoSuchTableError:
        location = None

    try:
        cat.drop_table(table_name)
    except NoSuchTableError:
        pass

    if not location:
        return

    # drop_table убирает запись из каталога, файлы остаются в S3
    prefix = location.removeprefix("s3://").split("/", 1)[1] + "/"
    client = s3_client()
    pages = client.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix)
    keys = [obj["Key"] for page in pages for obj in page.get("Contents", [])]

    for start in range(0, len(keys), 100):
        batch = keys[start : start + 100]
        client.delete_objects(
            Bucket=BUCKET,
            Delete={"Objects": [{"Key": key} for key in batch]},
        )

    print(f"удалил {table_name}, объектов в S3: {len(keys)}")


def ensure_bucket() -> None:
    client = s3_client()
    try:
        client.head_bucket(Bucket=BUCKET)
    except Exception:
        client.create_bucket(Bucket=BUCKET)


def ensure_namespaces(cat) -> None:
    for ns in ("bronze", "silver", "gold"):
        try:
            cat.create_namespace(ns)
        except Exception:
            pass


def skills_expr(column: str = "key_skills"):
    from pyspark.sql import functions as F

    parts = F.split(F.trim(F.col(column)), ";")
    cleaned = F.transform(parts, lambda x: F.lower(F.trim(x)))
    parsed = F.array_sort(F.array_distinct(F.filter(cleaned, lambda x: x != "")))
    return F.coalesce(parsed, F.array().cast("array<string>"))


def variant_filter():
    from pyspark.sql import functions as F

    return F.col("role").isin(*ROLES) & F.lower(F.col("name")).rlike(NAME_REGEX)


def fmt_int(value) -> str:
    return f"{int(value):,}".replace(",", " ")


def fmt_money(value) -> str:
    if value is None:
        return "-"
    return f"{float(value):,.0f}".replace(",", " ")
