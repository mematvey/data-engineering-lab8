# data-engineering-lab8

Домашнее задание 8 по инженерии данных, Data Lakehouse на Apache Iceberg и PySpark, мой вариант 9 (разработчик на мобильных платформах)

Перенос расчёта медианных зарплат по стекам навыков из ДЗ 3 на PySpark: таблицы Iceberg в S3 (RustFS), каталог в SQLite, три слоя bronze / silver / gold, сверка с ДЗ 3, вторая версия витрины с порогом 10 вакансий
Отчёт лежит в `docs/report.pdf`, выводы команд в `outputs`, сводные таблицы в `results`

```bash
docker start rustfs-hw3
uv sync
uv run python src\bronze.py --reset
uv run python src\silver.py --reset
uv run python src\gold.py --reset
uv run python src\compare.py
uv run python src\confirm.py
```

Нужны Docker Desktop, JDK 17, uv, RustFS из ДЗ 3 с бакетом `hw8-lake` (консоль на порту 9101), CSV `it_vacancies_2024.csv` из ДЗ 2 и результаты MapReduce `stack_1..3.csv` из ДЗ 3

Адрес хранилища, ключи и пути к чужим данным задаются переменными окружения, их имена есть в `.env.example`

Spark на Windows путается в кириллице в пути, поэтому код удобнее запускать из короткой ссылки на папку, например `C:\hw8`, а путь к CSV и результатам ДЗ 3 передавать через `HW8_CSV` и `HW8_HW3_RESULTS`
