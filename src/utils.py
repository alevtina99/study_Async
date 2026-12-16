"""Логирование и текстовый отчёт."""

import json
import logging
import sys

from crawler import RequestRecord

LOGGER_NAME = "async_crawler"


def setup_logging(level: int = logging.INFO) -> logging.Logger:
    """Подключает вывод лога краулера в консоль. Повторный вызов безопасен."""
    logger = logging.getLogger(LOGGER_NAME)
    logger.setLevel(level)
    if not any(isinstance(handler, logging.StreamHandler) for handler in logger.handlers):
        handler = logging.StreamHandler()
        handler.setFormatter(
            logging.Formatter(
                "%(asctime)s | %(levelname)s | %(message)s",
                datefmt="%H:%M:%S",
            )
        )
        logger.addHandler(handler)
    return logger


def configure_stdio() -> None:
    """Просит консоль Windows печатать русский текст в UTF-8."""
    for stream in (sys.stdout, sys.stderr):
        reconfigure = getattr(stream, "reconfigure", None)
        if reconfigure is not None:
            reconfigure(encoding="utf-8", errors="replace")


def format_report(records: list[RequestRecord], elapsed: float) -> str:
    """Собирает статус каждого запроса и сводку по пакету."""
    lines = [
        f"{'Статус':<4} | {'Время':>8} | Детали",
        "-" * 72,
    ]
    for record in records:
        mark = "OK" if record.ok else "ERR"
        if record.ok:
            detail = f"HTTP {record.status} | {record.size} симв. | {record.url}"
        else:
            detail = f"{record.error_type}: {record.error_message} | {record.url}"
        lines.append(f"{mark:<4} | {record.elapsed:7.2f} с | {detail}")

    succeeded = sum(record.ok for record in records)
    failed = len(records) - succeeded
    lines.append("-" * 72)
    lines.append(
        f"Успешно: {succeeded} | Ошибки: {failed} | "
        f"Всего: {len(records)} | Время: {elapsed:.2f} с"
    )
    if elapsed > 0 and records:
        lines.append(f"Скорость: {len(records) / elapsed:.2f} запр/с")
    return "\n".join(lines)


def format_parsed_page(page: dict) -> str:
    """Короткий итог разобранной страницы: объём текста, ссылки, картинки."""
    links = page.get("links") or []
    images = page.get("images") or []
    headings = page.get("headings") or []
    summary = {
        "url": page.get("url", ""),
        "title": page.get("title", ""),
        "text_length": len(page.get("text") or ""),
        "links_count": len(links),
        "links": links,
        "images_count": len(images),
    }
    lines = [json.dumps(summary, ensure_ascii=False, indent=2)]
    lines.append(
        f"Заголовки: {len(headings)} | "
        f"Таблицы: {len(page.get('tables') or [])} | "
        f"Списки: {len(page.get('lists') or [])}"
    )
    if headings:
        preview = "; ".join(item["text"] for item in headings[:4])
        lines.append(f"Заголовки страницы: {preview}")
    warnings = page.get("warnings") or []
    if warnings:
        lines.append("Предупреждения: " + "; ".join(warnings))
    return "\n".join(lines)
