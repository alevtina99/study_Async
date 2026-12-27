# Parallelism & Async

Учебный асинхронный веб-краулер на Python. К концу курса он должен параллельно забирать сотни страниц, разбирать HTML, ограничивать скорость, повторять сбои, учитывать `robots.txt` и сохранять результат. Сейчас готовы дни 1–3.

## День 1

`AsyncCrawler` загружает страницы через `aiohttp`:

- одна `ClientSession` и пул соединений на весь прогон
- проверка HTTPS по набору сертификатов `certifi`
- потолок одновременных запросов (`max_concurrent`)
- таймауты соединения и чтения
- лимит размера тела ответа (`max_response_bytes`, по умолчанию 5 МБ)
- отказ на явно бинарных ответах (PDF, картинки и т.п.)
- отдельные ветки для сетевой ошибки, таймаута и HTTP-ошибки
- лог старта, успеха и сбоя по каждому URL
- пакетная загрузка не останавливается из-за одного неудачного адреса

`fetch_urls` возвращает словарь: ключ — URL из списка. Если один адрес повторён несколько раз, в словаре останется последнее успешное тело; каждая попытка всё равно попадает в `history`.

## День 2

`HTMLParser` разбирает уже загруженный HTML. `AsyncCrawler.fetch_and_parse` соединяет загрузку и разбор и возвращает словарь: исходный `url`, `final_url` после редиректов, заголовок, текст, абсолютные ссылки, метаданные, а также картинки (`src` / `data-src` / первый URL из `srcset`), заголовки `h1`–`h3`, таблицы и списки. Относительный адрес склеивается с финальным URL страницы (или с `<base href>`). `javascript:`, `mailto:` и голые якоря отбрасываются.

`application/json` не разбирается как HTML: возвращается пустой каркас с предупреждением в `warnings`. lxml обычно восстанавливает кривую разметку, поэтому «битый» HTML часто всё же даёт частичный результат без ошибки. Пустой документ и сбой отдельного extractor попадают в `warnings` явно.

## День 3

В том же `crawler.py`: `CrawlerQueue` (приоритеты, дедуп, глубина в `get_next -> (url, depth)`), `SemaphoreManager` (глобальный лимит и потолок на домен) и `AsyncCrawler.crawl`. Обход кладёт найденные ссылки в очередь, режет по `max_depth`, `same_domain_only`, `include_patterns` / `exclude_patterns`, не обрабатывает дубликаты и пишет прогресс в лог. Результат прогона — `processed_urls` в памяти (запись в файлы позже).

Очередь краулера внутренняя: снаружи статистика через `get_queue_stats()`. Пока идёт `crawl`, публичные `fetch_url` / `fetch_urls` / `fetch_and_parse` бросают `RuntimeError`; повторный параллельный `crawl` на том же объекте — тоже. Пустой или целиком отфильтрованный `start_urls` и битый regex дают `ValueError`. Ключи `visited_urls`, `processed_urls` и `failed_urls` нормализованы (`normalize_url_key`: схема и хост в нижнем регистре, без fragment и default port, один хвостовой `/` кроме корня). `http` и `https` остаются разными ключами. Если `max_per_domain` не передали, он равен `max_concurrent`; явный больший лимит хранится, но на один хост одновременно уходит не больше `min(max_concurrent, max_per_domain)`. Старт обхода имеет глубину 0; `crawl(..., max_depth=...)` может переопределить лимит конструктора. JSON и редирект на чужой домен при `same_domain_only` попадают в `failed_urls`, а не в результат. `history.size` — длина тела в байтах; в начале `crawl` `history` очищается.

Дни 4–7 (лимиты вежливости, повторы, сохранение, `robots.txt`, статистика) ещё впереди. Зависимость `aiofiles` стоит в `requirements.txt` заранее: она понадобится, когда появится запись файлов.

## Структура

```
├── README.md
├── requirements.txt
├── pytest.ini
├── demonstration_notebook.ipynb
├── src/
│   ├── main.py         демонстрация загрузки, парсинга и crawl
│   ├── crawler.py      очередь, семафоры, AsyncCrawler
│   ├── html_parser.py  HTMLParser
│   └── utils.py        лог и текстовые отчёты
└── tests/
    ├── conftest.py     локальный HTTP-сервер
    ├── test_main.py
    ├── test_parser.py
    ├── test_queue.py
    └── test_crawl.py
```

## Запуск

Из этой папки:

```bash
pip install -r requirements.txt
python src/main.py
python -m pytest
```

Тот же сценарий дня 1 — в `demonstration_notebook.ipynb`. Ноутбук общий на весь проект: следующие дни дописываются в него снизу. Запускать из этой папки, ячейки сверху вниз. Нужна сеть.

Скрипт `python src/main.py` показывает дни 1–3 подряд. Тесты наружу не ходят, они поднимают сервер на `127.0.0.1`.

## Пример

```python
import asyncio

from crawler import AsyncCrawler


async def main():
    crawler = AsyncCrawler(max_concurrent=10, max_depth=2)
    results = await crawler.crawl(
        start_urls=["https://example.com"],
        max_pages=50,
        same_domain_only=True,
    )
    await crawler.close()
    print(f"Обработано: {len(results)} страниц")


asyncio.run(main())
```

Запускать из каталога `src` или с `src` в `PYTHONPATH`. `crawl` возвращает словарь успешных разобранных страниц с нормализованными ключами. `get_queue_stats()` отдаёт очередь и текущее число активных загрузок. `get_next` у очереди отдаёт пару `(url, depth)`. Ошибка одного URL при пакетной загрузке попадает в лог и в `history`; при `crawl` — ещё и в `failed_urls`.
