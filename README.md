# Потоковая обработка вакансий: Kafka, decision model и Iceberg

Домашнее задание №7 по курсу инженерии данных.
Автор: Шайкин Андрей Сергеевич, ИСУ 468044, группа ИИИ-3-ИнжДан-1-3.
Вариант 2 — «Программист, разработчик на Python».

Вакансии варианта из слоя silver ДЗ-6 ([hh-iceberg-lakehouse](https://github.com/Kekendr/hh-iceberg-lakehouse))
по одной идут через Kafka в сервис модели (decision model `d3:4b` в Ollama), который определяет грейд
и формат работы; ответы записываются в таблицу Iceberg в каталоге ДЗ-6. Описание решения и результаты —
в отчёте [`report/Шайкин_дз7.pdf`](report/Шайкин_дз7.pdf). Здесь — как запустить.

## Состав

- `docker-compose.yml` — Kafka (один контейнер, KRaft) и Ollama на видеокарте NVIDIA;
- `schemas/` — JSON Schema сообщений топиков `vacancies` и `answers`;
- `src/` — батч, проверка модели, топики, отправитель, сервис модели, приёмник, монитор, проверка;
- `data/batch_vacancies.jsonl` — 150 вакансий этапа 1;
- `logs/` — журналы всех шагов; `outputs/vacancy_answers.csv` — ответы модели из таблицы Iceberg.

## Запуск

Нужны Docker с поддержкой GPU NVIDIA, Python 3.11 и каталог Iceberg ДЗ-6 с таблицами `silver.vacancies`
и `bronze.vacancies` (по умолчанию `../../zad6/hh-iceberg-lakehouse/lakehouse`, другой путь — переменная
`HH_LAKEHOUSE`).

```powershell
docker compose up -d
docker exec ollama ollama pull d3:4b
python -m venv ..\.venv
..\.venv\Scripts\pip install -r requirements.txt
```

Подготовка, из папки репозитория:

```powershell
..\.venv\Scripts\python src/prepare_batch.py
..\.venv\Scripts\python src/model_check.py --long 20 --model d3:4b
..\.venv\Scripts\python src/topics.py --recreate
```

Поток — каждый сервис в своём окне, в таком порядке:

```powershell
..\.venv\Scripts\python src/sink.py
..\.venv\Scripts\python src/monitor.py --expected 150
..\.venv\Scripts\python src/producer.py
..\.venv\Scripts\python src/decision_service.py
```

Сервис модели и приёмник работают до Ctrl+C; после перезапуска сервис модели продолжает с offset,
сохранённым группой `decision-service`. Лаг группы вручную:

```powershell
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group decision-service
```

Проверка потерь и дублей и выгрузка ответов в `outputs/vacancy_answers.csv`:

```powershell
..\.venv\Scripts\python src/verify.py
```

`src/model_check.py --compare d3:2b d3:4b` сравнивает две модели на батче (требует `ollama pull d3:2b`).
