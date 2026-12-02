# Проект 1 спринта

Добро пожаловать в репозиторий-шаблон Практикума для проекта 1 спринта. Цель проекта — создать базовое решение для предсказания стоимости квартир Яндекс Недвижимости.

Полное описание проекта хранится в уроке «Проект. Разработка пайплайнов подготовки данных и обучения модели» на учебной платформе.

Бакет S3 — `mle-20261201-a1e726495b4d`.

## Этап 1. Объединение данных в Airflow

- Код DAG находится в [part1_airflow/dags/collect_flats_buildings.py](part1_airflow/dags/collect_flats_buildings.py).
- Идентификатор DAG `collect_flats_buildings`. Функция DAG `collect_flats_buildings()`.
- Задачи выполняются последовательно в порядке `create_table → extract → transform → load`.
- Настройте в Airflow подключение PostgreSQL `personal_postgres` к персональной базе из кабинета Практикума. Параметры подключения храните в настройках Airflow.
- По умолчанию исходные таблицы `flats` и `buildings` и итоговая таблица `flats_buildings` находятся в схеме `public`. При необходимости задайте переменные Airflow `mle_source_schema` и `mle_output_schema`.
- В результирующую таблицу попадают все квартиры. Характеристики дома присоединяются по `flats.building_id = buildings.id`. Повторный запуск обновляет таблицу целиком.
- Запустите DAG вручную в Airflow. После успешного запуска проверьте число строк в `flats_buildings` и `flats`.

## Этап 2. Очистка данных в Airflow

- Анализ пропусков, дубликатов, выбросов и результаты очистки находятся в [ноутбуке](part1_airflow/notebooks/clean_flats_buildings.ipynb).
- Общие функции очистки находятся в [part1_airflow/plugins/flats_cleaning.py](part1_airflow/plugins/flats_cleaning.py).
- Код DAG находится в [part1_airflow/dags/clean_flats_buildings.py](part1_airflow/dags/clean_flats_buildings.py). Идентификатор DAG `clean_flats_buildings`. Функция DAG `clean_flats_buildings()`.
- Установите `pandas` и `numpy` версий, указанных в `requirements.txt`. Задайте настройку Airflow `plugins_folder` на абсолютный путь к `part1_airflow/plugins`. Для CLI используйте переменную `AIRFLOW__CORE__PLUGINS_FOLDER`.
- Запустите DAG вручную после первого этапа. Он использует подключение `personal_postgres` и обновляет таблицу `flats_buildings_clean` в схеме из переменной `mle_output_schema` (по умолчанию `public`).

## Этап 3. Базовая модель и DVC

- Исходные данные берутся из очищенной таблицы `flats_buildings_clean` в персональной PostgreSQL. [Скрипт экспорта](part2_dvc/scripts/export_data.py) использует подключение Airflow `personal_postgres` и переменную `mle_output_schema`.
- Скрипты [разбиения](part2_dvc/scripts/split.py), [обучения](part2_dvc/scripts/train.py) и [оценки](part2_dvc/scripts/evaluate.py) находятся в `part2_dvc/scripts`. Конфигурация находится в [dvc.yaml](part2_dvc/dvc.yaml), [params.yaml](part2_dvc/params.yaml) и [dvc.lock](part2_dvc/dvc.lock).
- Выборки разделены по домам. Модель использует градиентный бустинг над деревьями, логарифм цены и one-hot кодирование типа здания. Идентификаторы дома и квартиры исключены из признаков.
- Основная метрика — MAE в рублях. Дополнительно посчитаны RMSE и R². Модель сравнивается с прогнозом медианной цены на обучающей выборке. Результаты сохранены в [metrics.json](part2_dvc/cv_results/metrics.json).
- Снимок таблицы и части выборок хранятся на ВМ. Модель `models/model.joblib` отслеживается DVC.

Для повторного запуска на учебной ВМ выполните из корня репозитория:

```bash
export AIRFLOW_HOME="$HOME/.local/share/mle-sprint1-airflow"
"$HOME/.local/opt/mle-airflow-2.7.3/bin/python" part2_dvc/scripts/export_data.py
source "$HOME/.local/opt/mle-dvc-sprint1/bin/activate"
cd part2_dvc
OMP_NUM_THREADS=2 dvc repro
dvc metrics show
```

Зависимости отдельного окружения DVC установлены по версиям из `requirements.txt` (`dvc`, `dvc-s3`, `numpy`, `pandas`, `scikit-learn`, `joblib`). Для загрузки опубликованной модели используйте `dvc pull models/model.joblib` из `part2_dvc` с настроенными ключами S3.
