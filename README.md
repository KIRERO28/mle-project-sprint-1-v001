# Проект 1 спринта

Добро пожаловать в репозиторий-шаблон Практикума для проекта 1 спринта. Цель проекта — создать базовое решение для предсказания стоимости квартир Яндекс Недвижимости.

Полное описание проекта хранится в уроке «Проект. Разработка пайплайнов подготовки данных и обучения модели» на учебной платформе.

Здесь укажите имя вашего бакета:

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
