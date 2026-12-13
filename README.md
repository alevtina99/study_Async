# Parallelism & Async

Учебный асинхронный веб-краулер на Python. К концу курса он должен параллельно забирать сотни страниц, разбирать HTML, ограничивать скорость, повторять сбои, учитывать `robots.txt` и сохранять результат. Сейчас готов день 1: HTTP-клиент.

## День 1

`AsyncCrawler` загружает страницы через `aiohttp`:

- одна `ClientSession` и пул соединений на весь прогон
- проверка HTTPS по набору сертификатов `certifi`
- потолок одновременных запросов (`max_concurrent`)
- таймауты соединения и чтения
- отдельные ветки для сетевой ошибки, таймаута и HTTP-ошибки
- лог старта, успеха и сбоя по каждому URL
- пакетная загрузка не останавливается из-за одного неудачного адреса

Дни 2–7 (парсинг, лимиты вежливости, повторы, сохранение, `robots.txt`, статистика) ещё впереди. Зависимость `aiofiles` стоит в `requirements.txt` заранее: она понадобится, когда появится запись файлов.

## Структура

```
├── README.md
├── requirements.txt
├── pytest.ini
├── demonstration_notebook.ipynb
├── src/
│   ├── main.py        демонстрация и сравнение режимов
│   ├── crawler.py     AsyncCrawler, RequestRecord, FetchError
│   └── utils.py       лог и текстовый отчёт
└── tests/
    ├── conftest.py    локальный HTTP-сервер
    └── test_main.py
```

## Запуск

Из этой папки:

```bash
pip install -r requirements.txt
python src/main.py
python -m pytest
```

Тот же сценарий дня 1 — в `demonstration_notebook.ipynb`. Ноутбук общий на весь проект: следующие дни дописываются в него снизу. Запускать из этой папки, ячейки сверху вниз. Нужна сеть.

Скрипт `python src/main.py` ходит на `example.com` и `httpbin.org`: восемь адресов параллельно (включая ответ 404) и затем три адреса с паузой в 1 секунду — сначала по очереди, потом вместе. Тесты наружу не ходят, они поднимают сервер на `127.0.0.1`.

## Пример

```python
import asyncio

from crawler import AsyncCrawler


async def main():
    crawler = AsyncCrawler(max_concurrent=5)
    urls = [
        "https://example.com",
        "https://httpbin.org/delay/1",
        "https://httpbin.org/delay/2",
    ]
    results = await crawler.fetch_urls(urls)
    await crawler.close()
    print(f"Загружено {len(results)} страниц")


asyncio.run(main())
```

Запускать этот фрагмент из каталога `src` или с `src` в `PYTHONPATH`. `fetch_urls` возвращает словарь только успешных страниц. Ошибка одного URL попадает в лог и в `crawler.history`, остальные запросы продолжаются. `fetch_url` в случае сбоя выбрасывает `FetchError`.

Тот же клиент можно открыть как асинхронный контекстный менеджер: сессия закроется при выходе из блока.
