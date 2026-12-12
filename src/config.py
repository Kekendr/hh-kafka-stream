"""Общие настройки потокового конвейера: Kafka, модель, каталог Iceberg ДЗ-6, схемы сообщений, журналы.

Запуск: импортируется остальными скриптами
"""
import json
import os
import sys
from datetime import datetime
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
LOGS, OUTPUTS, DATA, SCHEMAS = REPO / "logs", REPO / "outputs", REPO / "data", REPO / "schemas"

# Kafka в Docker (docker-compose.yml): брокер доступен с хоста на localhost:9092
KAFKA = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
KAFKA_CONTAINER = "kafka"
TOPIC_VACANCIES, TOPIC_ANSWERS = "vacancies", "answers"
GROUP_DECISION, GROUP_SINK = "decision-service", "iceberg-sink"


def kafka_conf(**extra):
    """Настройки клиента Kafka; v4 — без попыток подключиться по IPv6 к ::1, которые засоряют журнал."""
    return {"bootstrap.servers": KAFKA, "broker.address.family": "v4",
            **{k.replace("_", "."): v for k, v in extra.items()}}      # group_id -> group.id


# Модель: decision model d3 в Ollama (контейнер ollama), вызов через /v1/systemone
OLLAMA = os.environ.get("OLLAMA_URL", "http://localhost:11434")
MODEL = os.environ.get("DECISION_MODEL", "d3:4b")

# Каталог Iceberg ДЗ-6: таблица ответов создаётся рядом с таблицами bronze, silver и gold
LAKEHOUSE = Path(os.environ.get("HH_LAKEHOUSE",
                                REPO.parent.parent / "zad6" / "hh-iceberg-lakehouse" / "lakehouse"))
SILVER, BRONZE = "silver.vacancies", "bronze.vacancies"
ANSWERS_TABLE = "stream.vacancy_answers"

BATCH_FILE = DATA / "batch_vacancies.jsonl"
BATCH_SIZE = 150

GRADES = ["junior", "middle", "senior", "lead"]
FORMATS = ["офис", "гибрид", "удалённо", "не указано"]


class Tee:
    """Пишет вывод одновременно в консоль и в файл журнала."""

    def __init__(self, stream, path, mode):
        self.stream, self.file = stream, open(path, mode, encoding="utf-8")

    def write(self, s):
        self.stream.write(s)
        self.file.write(s)
        self.file.flush()
        return len(s)

    def flush(self):
        self.stream.flush()
        self.file.flush()


def tee_log(name, append=False):
    """Включает сохранение вывода в logs/<name>.txt; append — дописывать при повторном запуске."""
    LOGS.mkdir(exist_ok=True)
    sys.stdout.reconfigure(encoding="utf-8")
    sys.stdout = Tee(sys.stdout, LOGS / f"{name}.txt", "a" if append else "w")


def now_iso():
    """Текущее время в формате ISO 8601 с точностью до миллисекунд."""
    return datetime.now().isoformat(timespec="milliseconds")


def ts():
    """Короткая метка времени для журнала."""
    return datetime.now().strftime("%H:%M:%S")


def load_schema(name):
    """Загружает JSON Schema сообщения топика."""
    return json.loads((SCHEMAS / f"{name}.schema.json").read_text(encoding="utf-8"))


def validator(name):
    """Возвращает функцию проверки сообщения по схеме топика."""
    from jsonschema import Draft202012Validator

    v = Draft202012Validator(load_schema(name))

    def check(msg):
        errors = sorted(v.iter_errors(msg), key=lambda e: e.path)
        if errors:
            raise ValueError(f"сообщение не соответствует схеме {name}: {errors[0].message}")
        return msg
    return check


def catalog():
    """Каталог Iceberg ДЗ-6: метаданные в SQLite, файлы в папке warehouse."""
    from pyiceberg.catalog.sql import SqlCatalog

    # FsspecFileIO: штатный PyArrowFileIO на Windows не понимает пути вида file:///C:/...
    return SqlCatalog("lakehouse", uri=f"sqlite:///{(LAKEHOUSE / 'catalog.db').as_posix()}",
                      warehouse=(LAKEHOUSE / "warehouse").as_uri(),
                      **{"py-io-impl": "pyiceberg.io.fsspec.FsspecFileIO"})
