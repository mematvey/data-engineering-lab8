from __future__ import annotations

import argparse

import pandas as pd
from common import HW3_RESULTS, RESULTS, catalog, fmt_int

GOLD = "gold.salary_by_stack"
HW3 = HW3_RESULTS
SIZES = {1: "одиночные", 2: "пары", 3: "тройки"}
SALARY_REPORTS = {
    1: ("salary_by_skill.csv", "навык", "медиана"),
    2: ("pairs_salary.csv", "пара", "медиана пары"),
    3: ("triples_salary.csv", "тройка", "медиана тройки"),
}
TOP_COLUMNS = [
    "место",
    "stack_key",
    "vacancies",
    "salary_vacancies",
    "median_salary",
    "hw3_vacancies",
    "hw3_median",
    "mapreduce_vacancies",
]


def canon_pipe(value: str) -> str:
    parts = [x.strip().lower() for x in str(value).split(" | ") if x.strip()]
    return " | ".join(sorted(parts))


def canon_plus(value: str) -> str:
    parts = [x.strip().lower() for x in str(value).split(" + ") if x.strip()]
    return " | ".join(sorted(parts))


def to_num(series: pd.Series) -> pd.Series:
    text = (
        series.astype(str)
        .str.replace(" ", "", regex=False)
        .str.replace("\u00a0", "", regex=False)
        .str.replace(",", ".", regex=False)
    )
    return pd.to_numeric(text, errors="coerce")


def read_hw3_salary(size: int) -> pd.DataFrame:
    filename, stack_column, median_column = SALARY_REPORTS[size]
    df = pd.read_csv(HW3 / "analysis" / filename)
    df = df.rename(
        columns={
            stack_column: "stack",
            "вакансий": "hw3_vacancies",
            median_column: "hw3_median",
        }
    )

    df["stack_key"] = df["stack"].map(
        (lambda x: str(x).strip().lower()) if size == 1 else canon_plus
    )
    df["hw3_vacancies"] = pd.to_numeric(df["hw3_vacancies"], errors="coerce")
    df["hw3_median"] = to_num(df["hw3_median"])
    return df[["stack_key", "hw3_vacancies", "hw3_median"]]


def read_hw3_counts(size: int) -> pd.DataFrame:
    df = pd.read_csv(HW3 / "mapreduce" / f"stack_{size}.csv")
    df["stack_key"] = df["skills"].map(canon_pipe)
    return df.rename(columns={"count": "mapreduce_vacancies"})[
        ["stack_key", "mapreduce_vacancies"]
    ]


def compare_size(gold: pd.DataFrame, size: int) -> pd.DataFrame:
    # берём топ по числу вакансий с зарплатой, как в отчёте ДЗ 3
    stacks = gold[gold["stack_size"] == size].copy()
    top = stacks.sort_values(
        ["salary_vacancies", "stack_key"], ascending=[False, True]
    ).head(10)
    hw3 = read_hw3_salary(size)
    counts = read_hw3_counts(size)
    out = top.merge(hw3, on="stack_key", how="left").merge(
        counts, on="stack_key", how="left"
    )
    out["размер"] = SIZES[size]
    out["место"] = range(1, len(out) + 1)
    return out


def compare_top(hw3: pd.DataFrame) -> None:
    top_by_size = [compare_size(hw3, size) for size in SIZES]
    comparison = pd.concat(top_by_size, ignore_index=True)
    comparison["разница медиан"] = (
        comparison["median_salary"] - comparison["hw3_median"]
    )
    comparison.to_csv(RESULTS / "compare_hw3.csv", index=False)

    print("\nсверка с ДЗ 3, топ-10 по числу вакансий с зарплатой:")
    for size in (1, 2, 3):
        rows = comparison[comparison["stack_size"] == size]
        print(f"\n{SIZES[size]}:")
        print(rows[TOP_COLUMNS].to_string(index=False))
        known_median = rows["hw3_median"].notna()
        different_median = rows["median_salary"] != rows["hw3_median"]
        median_mismatch = (known_median & different_median).sum()
        paid_count_mismatch = (rows["salary_vacancies"] != rows["hw3_vacancies"]).sum()
        total_count_mismatch = (rows["vacancies"] != rows["mapreduce_vacancies"]).sum()

        print(f"расхождений медиан в топ-10: {median_mismatch}")
        print(f"расхождений числа вакансий с ДЗ 3: {paid_count_mismatch}")
        print(f"расхождений общего числа вакансий с MapReduce: {total_count_mismatch}")


def compare_frequencies(hw3: pd.DataFrame) -> None:
    # полная сверка показывает и разные частоты, и стеки, которых нет в одной из работ
    counts_by_size = []
    for size in (1, 2, 3):
        gold_counts = hw3.loc[hw3["stack_size"] == size, ["stack_key", "vacancies"]]
        hw3_counts = read_hw3_counts(size)
        counts = gold_counts.merge(
            hw3_counts, on="stack_key", how="outer", indicator=True
        )
        counts_by_size.append(counts)

    all_counts = pd.concat(counts_by_size, ignore_index=True)
    only_gold = all_counts[all_counts["_merge"] == "left_only"]
    only_hw3 = all_counts[all_counts["_merge"] == "right_only"]
    both_counts = all_counts[all_counts["_merge"] == "both"]
    bad = both_counts[both_counts["vacancies"] != both_counts["mapreduce_vacancies"]]

    print(
        f"\nполная сверка частот: строк {fmt_int(len(all_counts))}, "
        f"только у нас {len(only_gold)}, только в ДЗ 3 {len(only_hw3)}, "
        f"расхождений значений {len(bad)}"
    )
    if len(only_gold) or len(only_hw3) or len(bad):
        all_counts.to_csv(RESULTS / "compare_counts_mismatch.csv", index=False)


def compare_versions(
    hw3: pd.DataFrame,
    current: pd.DataFrame,
    hw3_id: int,
    current_id: int,
) -> None:
    print(f"версия hw3: снапшот {hw3_id}, строк {fmt_int(len(hw3))}")
    print(f"текущая версия: снапшот {current_id}, строк {fmt_int(len(current))}")

    hw3.to_csv(RESULTS / "gold_read_hw3.csv", index=False)
    current.to_csv(RESULTS / "gold_read_current.csv", index=False)

    both = hw3.merge(
        current,
        on=["stack_size", "stack_key"],
        suffixes=("_v1", "_v2"),
    )
    new_median = both[
        both["median_salary_v1"].isna() & both["median_salary_v2"].notna()
    ]
    changed = both[
        both["median_salary_v1"].notna()
        & both["median_salary_v2"].notna()
        & (both["median_salary_v1"] != both["median_salary_v2"])
    ]
    print(
        f"\nсравнение версий: общих строк {fmt_int(len(both))}, "
        f"появилось медиан {fmt_int(len(new_median))}, "
        f"изменилось медиан {fmt_int(len(changed))}"
    )
    print("появившиеся медианы по размерам:")
    print(new_median.groupby("stack_size").size().to_string())

    diff = new_median.groupby("stack_size").size().rename("новых медиан").reset_index()
    diff["версия hw3"] = diff["stack_size"].map(
        lambda x: int((hw3["stack_size"] == x).sum())
    )
    diff["версия min10"] = diff["stack_size"].map(
        lambda x: int((current["stack_size"] == x).sum())
    )
    diff = diff.rename(columns={"stack_size": "размер"})
    diff.to_csv(RESULTS / "gold_versions_diff.csv", index=False)
    print(diff.to_string(index=False))


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--only",
        choices=("all", "versions", "top"),
        default="all",
        help="versions - только версии, top - только сверка с ДЗ 3",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()

    RESULTS.mkdir(parents=True, exist_ok=True)
    table = catalog().load_table(GOLD)
    old_snapshot = table.snapshot_by_name("hw3")
    if old_snapshot is None:
        raise SystemExit("тег hw3 не найден")
    hw3 = table.scan(snapshot_id=old_snapshot.snapshot_id).to_arrow().to_pandas()

    if args.only in ("all", "versions"):
        current = table.scan().to_arrow().to_pandas()
        current_id = table.current_snapshot().snapshot_id
        compare_versions(hw3, current, old_snapshot.snapshot_id, current_id)

    if args.only in ("all", "top"):
        compare_top(hw3)
        compare_frequencies(hw3)


if __name__ == "__main__":
    main()
