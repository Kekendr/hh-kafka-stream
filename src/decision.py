"""Вопросы к decision model d3 в Ollama: грейд и формат работы, по целому тексту или по частям.

Модель вызывается через /v1/systemone: в state передаются название и (часть) описания, в questions —
два вопроса с выбором из фиксированных вариантов. Модель возвращает вероятности вариантов.
При нарезке формат объединяется по правилу задания (хоть одна часть сказала «гибрид» или
«удалённо» — итог такой же), грейд — усреднением вероятностей частей.

Запуск: импортируется из model_check.py и decision_service.py
"""
import time

import requests

from config import FORMATS, GRADES, MODEL, OLLAMA

CHUNK_CHARS = 1500       # примерно 500–700 токенов русского текста, с запасом до контекста 4 096
OVERLAP = 150            # перекрытие частей, чтобы фраза на границе не потерялась

QUESTIONS = {
    "grade": {
        "type": "choice",
        "instructions": "Какой грейд (уровень) специалиста нужен работодателю в этой вакансии?",
        "criteria": {
            "junior": "начинающий: без опыта или до 1 года, стажёр, выпускник, младший разработчик",
            "middle": "самостоятельный разработчик с опытом 1–3 года",
            "senior": "опытный разработчик: от 3–5 лет, сложные задачи, архитектура, старший или ведущий разработчик",
            "lead": "руководит командой разработки: тимлид, техлид, руководитель группы",
        },
    },
    "work_format": {
        "type": "choice",
        "instructions": "Какой формат работы предлагает работодатель?",
        "criteria": {
            "офис": "работа в офисе работодателя",
            "гибрид": "гибридный формат: часть дней в офисе, часть дней удалённо",
            "удалённо": "полностью удалённая работа, из дома или из любого города",
            "не указано": "в тексте ничего не сказано о формате или месте работы",
        },
    },
}


def chunks(text, size=CHUNK_CHARS, overlap=OVERLAP):
    """Режет текст на части не длиннее size символов по границам слов, с перекрытием."""
    if len(text) <= size:
        return [text]
    parts, start = [], 0
    while start < len(text):
        end = min(start + size, len(text))
        if end < len(text):
            cut = text.rfind(" ", start + size // 2, end)
            end = cut if cut > 0 else end
        parts.append(text[start:end])
        if end >= len(text):
            break
        start = max(end - overlap, start + 1)
    return parts


def ask(name, text, part=None, model=MODEL, questions=("grade", "work_format")):
    """Один запрос к модели: возвращает ответы по вопросам, число входных токенов и время, мс."""
    state = {"название вакансии": name, "описание вакансии": text}
    if part:
        state["часть описания"] = part
    body = {"model": model, "keep_alive": "60m", "state": state,
            "questions": {q: QUESTIONS[q] for q in questions}}
    t0 = time.perf_counter()
    r = requests.post(f"{OLLAMA}/v1/systemone", json=body, timeout=600)
    r.raise_for_status()
    data = r.json()
    return data["answers"], data.get("usage", {}).get("input_tokens"), (time.perf_counter() - t0) * 1000


def combine_format(answers):
    """Формат по частям: «удалённо» или «гибрид» хотя бы в одной части побеждает, затем «офис»."""
    for wanted in (("удалённо", "гибрид"), ("офис",)):
        hits = [(a["probabilities"][a["choice"]], a["choice"]) for a in answers if a["choice"] in wanted]
        if hits:
            prob, choice = max(hits)
            return choice, prob
    return "не указано", sum(a["probabilities"]["не указано"] for a in answers) / len(answers)


def combine_grade(answers):
    """Грейд по частям: вероятности частей усредняются с весом уверенности, выбирается наибольшая."""
    weights = [max(a.get("confidence", 0.0), 1e-3) for a in answers]
    avg = {g: sum(w * a["probabilities"][g] for w, a in zip(weights, answers)) / sum(weights) for g in GRADES}
    best = max(avg, key=avg.get)
    return best, avg[best]


def decide(name, description, use_chunks=True, model=MODEL):
    """Грейд и формат работы для вакансии; возвращает словарь с ответом и подробностями."""
    parts = chunks(description) if use_chunks else [description]
    answers, tokens, ms = [], [], 0.0
    for i, p in enumerate(parts, 1):
        a, tok, t = ask(name, p, part=f"{i} из {len(parts)}" if len(parts) > 1 else None, model=model)
        answers.append(a)
        tokens.append(tok)
        ms += t
    grade, g_conf = combine_grade([a["grade"] for a in answers])
    fmt, f_conf = combine_format([a["work_format"] for a in answers])
    return {"grade": grade, "grade_confidence": round(g_conf, 4), "work_format": fmt,
            "work_format_confidence": round(f_conf, 4), "chunks": len(parts), "inference_ms": round(ms),
            "input_tokens": tokens, "part_formats": [a["work_format"]["choice"] for a in answers],
            "part_grades": [a["grade"]["choice"] for a in answers]}
