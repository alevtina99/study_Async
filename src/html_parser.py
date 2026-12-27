"""Разбор HTML: ссылки, текст, метаданные и блоки страницы."""

import asyncio
import logging
from urllib.parse import urljoin, urlparse

from bs4 import BeautifulSoup

logger = logging.getLogger("async_crawler.parser")


class HTMLParser:
    """Достаёт структуру страницы из HTML.

    ``same_host_only`` оставляет в ``links`` только адреса того же хоста,
    что и страница. Картинки это ограничение не касается: их часто отдают
    с другого домена.
    """

    def __init__(self, *, same_host_only: bool = False) -> None:
        self.same_host_only = same_host_only

    async def parse_html(self, html: str, url: str) -> dict:
        """Разбирает HTML и возвращает словарь с тем, что удалось достать.

        Кривой документ не роняет вызов: недостающие поля остаются пустыми,
        причина попадает в ``warnings`` и в лог.
        """
        if not isinstance(html, str):
            result = self._blank(url)
            message = f"HTML не строка: {type(html).__name__}"
            self._warn(result, url, "html", message)
            return result
        if not html.strip():
            result = self._blank(url)
            self._warn(result, url, "html", "пустой документ")
            return result
        return await asyncio.to_thread(self._parse, html, url)

    def extract_links(self, soup: BeautifulSoup, base_url: str) -> list[str]:
        """Все годные ``href`` из ``<a>``, абсолютные и без повторов."""
        links: list[str] = []
        seen: set[str] = set()
        for anchor in soup.find_all("a", href=True):
            absolute = self._absolute(base_url, anchor.get("href"), same_host=self.same_host_only)
            if absolute is None or absolute in seen:
                continue
            seen.add(absolute)
            links.append(absolute)
        return links

    def extract_text(self, soup: BeautifulSoup, selector: str | None = None) -> str:
        """Текст страницы или текст элементов по CSS-селектору.

        Содержимое ``script`` и ``style`` в общий текст не входит.
        Неверный селектор даёт пустую строку и предупреждение в логе.
        """
        if selector:
            try:
                nodes = soup.select(selector)
            except Exception as exc:
                logger.warning("Селектор %r не разобран: %s", selector, exc)
                return ""
            return _clean(" ".join(node.get_text(" ", strip=True) for node in nodes))
        return _visible_text(soup.body or soup)

    def extract_metadata(self, soup: BeautifulSoup) -> dict:
        """``title``, ``description`` и ``keywords`` из ``head``."""
        title = _clean(soup.title.get_text(" ", strip=True)) if soup.title else ""
        return {
            "title": title,
            "description": _meta(soup, "description") or _meta(soup, "og:description", attr="property"),
            "keywords": _meta(soup, "keywords"),
        }

    def extract_images(self, soup: BeautifulSoup, base_url: str) -> list[dict]:
        """Картинки: ``src``, иначе ``data-src``, иначе первый URL из ``srcset``."""
        images: list[dict] = []
        seen: set[str] = set()
        for image in soup.find_all("img"):
            raw = _image_source(image)
            src = self._absolute(base_url, raw, same_host=False)
            if src is None or src in seen:
                continue
            seen.add(src)
            images.append({"src": src, "alt": (image.get("alt") or "").strip()})
        return images

    def extract_headings(self, soup: BeautifulSoup) -> list[dict]:
        """Заголовки ``h1``–``h3`` в порядке документа."""
        headings: list[dict] = []
        for tag in soup.find_all(["h1", "h2", "h3"]):
            text = _clean(tag.get_text(" ", strip=True))
            if text:
                headings.append({"level": tag.name, "text": text})
        return headings

    def extract_tables(self, soup: BeautifulSoup) -> list[dict]:
        """Таблицы: строка заголовков отдельно, остальные строки — данные."""
        tables: list[dict] = []
        for table in soup.find_all("table"):
            if table.find_parent("table") is not None:
                continue
            headers: list[str] = []
            rows: list[list[str]] = []
            for tr in table.find_all("tr"):
                if tr.find_parent("table") is not table:
                    continue
                header_cells = tr.find_all("th", recursive=False)
                data_cells = tr.find_all("td", recursive=False)
                if header_cells and not data_cells and not headers:
                    headers = [_clean(cell.get_text(" ", strip=True)) for cell in header_cells]
                    continue
                cells = header_cells + data_cells
                if cells:
                    rows.append([_clean(cell.get_text(" ", strip=True)) for cell in cells])
            if headers or rows:
                tables.append({"headers": headers, "rows": rows})
        return tables

    def extract_lists(self, soup: BeautifulSoup) -> list[dict]:
        """Списки ``ul`` и ``ol``. Вложенный список идёт отдельным элементом."""
        lists: list[dict] = []
        for node in soup.find_all(["ul", "ol"]):
            items = [_list_item_text(item) for item in node.find_all("li", recursive=False)]
            items = [item for item in items if item]
            if items:
                lists.append({"type": node.name, "items": items})
        return lists

    def _parse(self, html: str, url: str) -> dict:
        result = self._blank(url)
        try:
            soup = _build_soup(html)
        except Exception as exc:
            self._warn(result, url, "html", str(exc) or exc.__class__.__name__)
            return result

        base_url = _document_base(soup, url)
        extractors = (
            ("metadata", lambda: self.extract_metadata(soup)),
            ("links", lambda: self.extract_links(soup, base_url)),
            ("text", lambda: self.extract_text(soup)),
            ("images", lambda: self.extract_images(soup, base_url)),
            ("headings", lambda: self.extract_headings(soup)),
            ("tables", lambda: self.extract_tables(soup)),
            ("lists", lambda: self.extract_lists(soup)),
        )
        for field, extract in extractors:
            try:
                result[field] = extract()
            except Exception as exc:
                self._warn(result, url, field, str(exc) or exc.__class__.__name__)
        title = result["metadata"].get("title", "") if isinstance(result["metadata"], dict) else ""
        result["title"] = title
        return result

    def _blank(self, url: str) -> dict:
        return {
            "url": url,
            "title": "",
            "text": "",
            "links": [],
            "metadata": {"title": "", "description": "", "keywords": ""},
            "images": [],
            "headings": [],
            "tables": [],
            "lists": [],
            "warnings": [],
        }

    def _warn(self, result: dict, url: str, field: str, message: str) -> None:
        logger.warning("Парсинг %s | %s | %s", url, field, message)
        result["warnings"].append(f"{field}: {message}")

    def _absolute(self, base_url: str, raw: str | None, *, same_host: bool) -> str | None:
        if raw is None:
            return None
        value = raw.strip()
        if not value or value.startswith("#"):
            return None
        absolute = urljoin(base_url, value)
        parsed = urlparse(absolute)
        if parsed.scheme not in {"http", "https"} or not parsed.netloc:
            return None
        if same_host and parsed.netloc.lower() != urlparse(base_url).netloc.lower():
            return None
        return parsed._replace(fragment="").geturl()


def _build_soup(html: str) -> BeautifulSoup:
    try:
        return BeautifulSoup(html, "lxml")
    except Exception as exc:
        logger.warning("lxml не разобрал документ, повтор через html.parser: %s", exc)
        return BeautifulSoup(html, "html.parser")


def _document_base(soup: BeautifulSoup, url: str) -> str:
    tag = soup.find("base", href=True)
    if tag is None:
        return url
    href = (tag.get("href") or "").strip()
    if not href:
        return url
    absolute = urljoin(url, href)
    parsed = urlparse(absolute)
    if parsed.scheme in {"http", "https"} and parsed.netloc:
        return absolute
    return url


def _meta(soup: BeautifulSoup, name: str, attr: str = "name") -> str:
    for tag in soup.find_all("meta"):
        key = tag.get(attr) or ""
        if key.lower() == name.lower() and tag.get("content"):
            return _clean(tag["content"])
    return ""


def _visible_text(node) -> str:
    parts: list[str] = []
    for child in node.descendants:
        if not isinstance(child, str):
            continue
        parent = child.parent
        if parent is not None and parent.name in {"script", "style", "noscript"}:
            continue
        parts.append(child)
    return _clean(" ".join(parts))


def _list_item_text(item) -> str:
    parts: list[str] = []
    for child in item.children:
        if getattr(child, "name", None) in {"ul", "ol"}:
            continue
        if hasattr(child, "get_text"):
            text = child.get_text(" ", strip=True)
        else:
            text = str(child).strip()
        if text:
            parts.append(text)
    return _clean(" ".join(parts))


def _image_source(image) -> str | None:
    for attr in ("src", "data-src"):
        value = image.get(attr)
        if value and str(value).strip():
            return str(value).strip()
    srcset = image.get("srcset")
    if not srcset:
        return None
    first = str(srcset).split(",", 1)[0].strip()
    if not first:
        return None
    return first.split(None, 1)[0]


def _clean(text: str) -> str:
    return " ".join(text.split())
