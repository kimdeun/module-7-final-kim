# Прогноз стоимости поездки: Airflow и ClearML

Airflow раз в час берёт поездки из S3, очищает их, проверяет Pandera-схемой `taxi_schema` и записывает подготовленный датасет обратно в S3. ClearML запускает три независимых эксперимента на агенте Kubernetes, сравнивает RMSE на одинаковой тестовой выборке и сохраняет лучшую модель в S3.

## Состав проекта

- [`dags/final_task_dag.py`](dags/final_task_dag.py) — DAG `load_data → validate_transform → save_to_s3`, расписание `@hourly`.
- [`src/data_pipeline.py`](src/data_pipeline.py) — очистка, признаки часа, дня недели и расстояния, схема `taxi_schema`.
- [`clearml/pipeline.py`](clearml/pipeline.py) — `load_data → train_models (3 параллельных запуска) → evaluate → save_model`.
- [`deploy/clearml/agent-values.yaml`](deploy/clearml/agent-values.yaml) и [`deploy/clearml/chart`](deploy/clearml/chart) — настройки и зафиксированный чарт ClearML Agent 5.3.3 без секретов. Чарт приспособлен к учебному namespace: использует готовый ServiceAccount `clearml-agent` и запускается без root.
- [`compose.airflow.yaml`](compose.airflow.yaml) и [`deploy/clearml/docker-compose.yml`](deploy/clearml/docker-compose.yml) с [`override`](deploy/clearml/docker-compose.override.yml) — сервисы на ВМ.
- [`scripts/upload_raw.py`](scripts/upload_raw.py) — загрузка `src/uber.csv` в S3.

Обучаются две модели `HistGradientBoostingRegressor` (`max_iter=80, learning_rate=0.05` и `max_iter=160, learning_rate=0.1`) и одна `RandomForestRegressor` (`n_estimators=100, max_depth=16`). Все используют `test_size=0.2`, `random_state=42`. Значения задаются в `candidates` файла `clearml/pipeline.py`. Три шага обучения зависят только от `load_data`, поэтому ClearML выполняет их одновременно в отдельных task pods. `evaluate` выбирает минимальный RMSE. Итоговый артефакт: `s3://<bucket>/taxi/models/best_model.pkl`; рядом лежит `best_model.json` с RMSE и ключом исходного кандидата.

## Запуск

Нужны ВМ с Docker Compose, бакет Object Storage, namespace Kubernetes с `kubectl` и `helm`. Порты ВМ: `8088` для Airflow, `8080` для ClearML Web, `8008` для ClearML API, `8081` для ClearML Files. Секреты не хранятся в Git.

1. На ВМ клонируйте этот репозиторий. Скопируйте `.env.example` в `.env` и задайте `POSTGRES_PASSWORD`, `AIRFLOW_ADMIN_PASSWORD`, `S3_ACCESS_KEY_ID`, `S3_SECRET_ACCESS_KEY`, `S3_BUCKET_NAME`.
2. Подготовьте данные Elasticsearch: `sudo sysctl -w vm.max_map_count=262144; sudo install -d -o 1000 -g 0 /opt/clearml/data/elastic_7; sudo chown -R 1000:0 /opt/clearml/data/elastic_7`. Запустите ClearML Server: `docker compose -f deploy/clearml/docker-compose.yml -f deploy/clearml/docker-compose.override.yml up -d elasticsearch mongo redis apiserver webserver fileserver async_delete`. Override ограничивает heap Elasticsearch до 1 ГБ. Проверьте `http://<VM_PUBLIC_IP>:8080` и `http://<VM_PUBLIC_IP>:8008/debug.ping`.
3. Запустите Airflow: `docker compose --env-file .env -f compose.airflow.yaml up -d --build`. Откройте `http://<VM_PUBLIC_IP>:8088` под пользователем `admin` с паролем из `.env`. Инициализация создаёт соединение `taxi_s3`.
4. На ВМ установите `python3-venv`, создайте окружение `python3 -m venv .venv` и установите зависимости `.venv/bin/pip install -r requirements.txt`. Затем выполните `set -a; . ./.env; set +a; .venv/bin/python scripts/upload_raw.py`. Убедитесь, что есть объект `taxi/raw/uber.csv`.
5. В Airflow включите `final_task_dag` и запустите вручную один раз. Все три задачи должны стать зелёными, а объект `taxi/processed/uber.csv` — появиться в S3. В логах `validate_transform` показано число принятых строк.
6. В ClearML Web создайте API credentials. В namespace создайте три секрета: `clearml-agent-auth` с ключами `agentk8sglue_key`, `agentk8sglue_secret`; `clearml-sdk-conf` с файлом `clearml.conf`, указывающим API/Web/Files URL; `taxi-s3` с ключами `access_key_id`, `secret_access_key`. Значения храните вне Git.
7. Установите агент командой ниже и проверьте `kubectl get pods -n <NAMESPACE>` и наличие агента/очереди `default` в ClearML Web. `agent-values.yaml` передаёт S3 credentials в каждый запускаемый task pod через Kubernetes Secret.

   ```bash
   helm upgrade --install taxi-agent deploy/clearml/chart \
     --namespace <NAMESPACE> -f deploy/clearml/agent-values.yaml \
     --set agentk8sglue.apiServerUrlReference=http://<VM_PUBLIC_IP>:8008 \
     --set agentk8sglue.webServerUrlReference=http://<VM_PUBLIC_IP>:8080 \
     --set agentk8sglue.fileServerUrlReference=http://<VM_PUBLIC_IP>:8081
   ```

8. На ВМ создайте `~/clearml.conf` с теми же ClearML URLs и API credentials; запустите `set -a; . ./.env; set +a; export CLEARML_CONFIG_FILE=~/clearml.conf; .venv/bin/python clearml/pipeline.py`. Контроллер ставит шаги в очередь `default`. По завершении проверьте `taxi/models/best_model.pkl` и `taxi/models/best_model.json` в S3.

## Проверка и результаты

Проверено 17.12.2026: `pytest -q tests/test_data_pipeline.py` — 3 теста прошли. Airflow DAG `final_task_dag` выполнил ручной запуск `manual__2026-12-17T12:25:00Z` со статусом `success`. Из 200 000 исходных строк в подготовленный датасет попали 195 096.

ClearML запустил три эксперимента одновременно в отдельных Kubernetes-подах. RMSE измерен на одной и той же тестовой выборке:

| Эксперимент | RMSE |
| --- | ---: |
| HistGradientBoosting, 80 итераций, 0.05 | 4.5414 |
| HistGradientBoosting, 160 итераций, 0.1 | 4.4307 |
| Random Forest, 100 деревьев | **4.4115** |

Пайплайн [`3af373b7df9f49c69ad1169e2140b5a9`](http://51.250.69.217:8080/pipelines/b631b1526cf848b9961da36f3d741213/experiments/3af373b7df9f49c69ad1169e2140b5a9) завершился со статусом `Completed`. В S3 проверены `taxi/models/best_model.pkl` (145 458 289 байт) и `taxi/models/best_model.json`. Победила модель `random_forest` с RMSE 4.411505800090895; её URI: `s3://mlops-bucket-7-1-4-20261210-c90983cc2d75/taxi/models/best_model.pkl`.

![Успешный запуск DAG в Airflow](docs/screenshots/airflow-dag.png)

![ClearML Agent и выполняемая задача](docs/screenshots/clearml-workers.png)

![Параллельные эксперименты в ClearML Pipeline](docs/screenshots/clearml-parallel.png)

![Завершённый пайплайн ClearML](docs/screenshots/clearml-complete.png)

Исходный сервис FastAPI находится в `src/service`. Модель, выбранная ClearML, публикуется отдельно в S3.
