"""SEO — адаптеры источников данных (2026-12-01).

Выдачу берём только через официальные/легальные API (HTML поисковиков не парсим):
  * YandexCloudSearch — Yandex Search API v2 (Yandex Cloud): отложенные запросы (searchAsync,
    принимаются 00:00–06:00 МСК, результат через Operation) и синхронные (search).
  * XmlRiverSerp — провайдер XML-выдачи (Яндекс и Google), запасной вариант.
  * ImportedSerp — снимки, импортированные из файла (без API).
Новый провайдер = класс с интерфейсом SerpProvider; бизнес-логика (seo.py) его не знает.

Здесь же чистые функции: разбор XML-выдачи Яндекса, позиции доменов из снимка, CTR-кривая и видимость.
"""
from __future__ import annotations

import base64
import xml.etree.ElementTree as ET
from dataclasses import dataclass, field
from typing import Any, Protocol
from urllib.parse import urlsplit

import httpx

YC_SEARCH_URL = "https://searchapi.api.cloud.yandex.net/v2/web/search"
YC_SEARCH_ASYNC_URL = "https://searchapi.api.cloud.yandex.net/v2/web/searchAsync"
YC_OPERATION_URL = "https://operation.api.cloud.yandex.net/operations/{id}"
XMLRIVER_YANDEX_URL = "https://xmlriver.com/search_yandex/xml"
XMLRIVER_GOOGLE_URL = "https://xmlriver.com/search/xml"

# Цена за 1 000 запросов, ₽ с НДС (по умолчанию; меняется в настройках проекта).
# Yandex Search API v2: синхронные 480 ₽, отложенные 25 ₽ — https://yandex.cloud/ru/docs/search-api/pricing (декабрь 2025)
# XMLRiver: ≈300 ₽ (тариф 100 000 запросов за 30 000 ₽, toolfox.ru/services/s/xmlriver, январь 2026) — сверить на xmlriver.com
DEFAULT_PRICES = {"yandex_deferred": 25.0, "yandex_sync": 480.0, "xmlriver": 300.0, "import": 0.0}
# мобильная выдача Яндекса — поисковик «yandex_mobile»: тот же Search API с userAgent телефона
MOBILE_UA = ("Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) "
             "Version/17.0 Mobile/15E148 Safari/604.1")
ENGINE_NAMES = {"yandex": "Яндекс", "yandex_mobile": "Яндекс, телефон", "google": "Google"}

# Доля кликов по позиции в органике Яндекса (усреднённая кривая; используется для взвешенной видимости).
CTR_CURVE = {1: 0.28, 2: 0.15, 3: 0.11, 4: 0.08, 5: 0.065, 6: 0.05, 7: 0.04, 8: 0.035, 9: 0.03, 10: 0.025}


def ctr(pos: int | None) -> float:
    if not pos or pos < 1:
        return 0.0
    if pos <= 10:
        return CTR_CURVE[pos]
    if pos <= 20:
        return 0.01
    if pos <= 50:
        return 0.003
    return 0.0


@dataclass
class SerpItem:
    position: int
    url: str
    domain: str
    title: str = ""
    kind: str = "organic"      # organic / wizard / ad


@dataclass
class SerpResult:
    items: list[SerpItem] = field(default_factory=list)
    raw: str = ""               # сырой ответ (XML) — хранится в снимке
    found: int | None = None


class SerpError(RuntimeError):
    pass


class SerpProvider(Protocol):
    """Источник выдачи. submit — поставить запрос (вернуть ticket или сразу результат), fetch — забрать по ticket."""
    name: str
    deferred: bool

    async def submit(self, query: str, region: int, depth: int, device: str) -> tuple[str | None, SerpResult | None]: ...

    async def fetch(self, ticket: str) -> SerpResult | None: ...


class FrequencyProvider(Protocol):
    """Частоты (широкая / фразовая «…» / точная «!…»). Этап 2: Wordstat API; сейчас — импорт из файла."""
    name: str

    async def frequencies(self, phrases: list[str], region: int) -> dict[str, tuple[int | None, int | None, int | None]]: ...


class BacklinkProvider(Protocol):
    """Ссылки (этап 3): Вебмастер, платный API, Common Crawl."""
    name: str


def norm_host(url_or_host: str) -> str:
    s = (url_or_host or "").strip().lower()
    if "//" not in s:
        s = "//" + s
    host = (urlsplit(s).hostname or "").rstrip(".")
    return host[4:] if host.startswith("www.") else host


def url_key(url: str) -> str:
    """Ключ сравнения страниц: без схемы, www, query/якоря и завершающего «/» (для смены релевантной страницы)."""
    if not url:
        return ""
    s = url.strip() if "//" in url else "//" + url.strip()
    u = urlsplit(s)
    return norm_host(u.hostname or "") + (u.path.rstrip("/") or "")


def domain_match(host: str, domain: str) -> bool:
    h, d = norm_host(host), norm_host(domain)
    return bool(d) and (h == d or h.endswith("." + d))


def _text(el: ET.Element | None) -> str:
    return " ".join("".join(el.itertext()).split()) if el is not None else ""


def parse_yandex_xml(xml_text: str, page_offset: int = 0) -> SerpResult:
    """XML-выдача Яндекса (формат Search API / XMLRiver): позиции по порядку групп."""
    try:
        root = ET.fromstring(xml_text.encode("utf-8") if isinstance(xml_text, str) else xml_text)
    except ET.ParseError as exc:
        raise SerpError(f"Не разобрать XML выдачи: {exc}") from exc
    err = root.find(".//response/error")
    if err is not None:
        code = err.get("code") or ""
        if code == "15":   # «нет результатов» — пустая выдача, а не ошибка
            return SerpResult(items=[], raw=xml_text, found=0)
        raise SerpError(f"Ошибка выдачи {code}: {_text(err)}")
    items: list[SerpItem] = []
    pos = page_offset
    for group in root.iterfind(".//results/grouping/group"):
        doc = group.find("doc")
        if doc is None:
            continue
        url = _text(doc.find("url"))
        if not url:
            continue
        pos += 1
        dom = _text(doc.find("domain")) or norm_host(url)
        items.append(SerpItem(position=pos, url=url, domain=norm_host(dom), title=_text(doc.find("title"))))
    found = None
    f = root.find(".//response/found[@priority='all']")
    if f is None:
        f = root.find(".//response/found")
    if f is not None and (f.text or "").strip().isdigit():
        found = int(f.text.strip())
    return SerpResult(items=items, raw=xml_text, found=found)


def positions_for(result_items: list[dict[str, Any]] | list[SerpItem], domains: list[str]) -> dict[str, tuple[int | None, str]]:
    """Из ОДНОГО снимка — позиции всех доменов проекта (первое вхождение домена или его поддомена)."""
    out: dict[str, tuple[int | None, str]] = {d: (None, "") for d in domains}
    for it in result_items:
        if isinstance(it, SerpItem):
            pos, url, dom, kind = it.position, it.url, it.domain, it.kind
        else:
            pos, url, dom, kind = it["position"], it["url"], it["domain"], it.get("kind") or "organic"
        if kind != "organic":
            continue
        for d in domains:
            if out[d][0] is None and domain_match(dom or url, d):
                out[d] = (int(pos), url)
    return out


def visibility(rows: list[tuple[int | None, int]]) -> dict[str, float]:
    """rows: (позиция, точная частота). Доли ТОП-3/ТОП-10 и взвешенная видимость, %."""
    n = len(rows)
    if not n:
        return {"top3": 0.0, "top10": 0.0, "weighted": 0.0, "keywords": 0}
    top3 = sum(1 for p, _ in rows if p and p <= 3)
    top10 = sum(1 for p, _ in rows if p and p <= 10)
    weights = [max(int(f or 0), 1) for _, f in rows]       # ключ без частоты весит как 1 запрос
    best = sum(ctr(1) * w for w in weights)
    got = sum(ctr(p) * w for (p, _), w in zip(rows, weights))
    return {"top3": round(100 * top3 / n, 1), "top10": round(100 * top10 / n, 1),
            "weighted": round(100 * got / best, 2) if best else 0.0, "keywords": n}


# ---------- провайдеры ----------
class YandexCloudSearch:
    """Yandex Search API v2. deferred=True — searchAsync (25 ₽/1000, только 00:00–06:00 МСК), иначе search (480 ₽/1000)."""

    def __init__(self, folder_id: str, api_key: str, deferred: bool = True, http: httpx.AsyncClient | None = None):
        if not folder_id or not api_key:
            raise SerpError("Не заданы folder_id и API-ключ Yandex Cloud (Настройки SEO)")
        self.folder_id, self.api_key, self.deferred = folder_id, api_key, deferred
        self.name = "yandex_deferred" if deferred else "yandex_sync"
        self._http = http

    def _headers(self) -> dict[str, str]:
        key = self.api_key.strip()
        if key.lower().startswith(("bearer ", "api-key ")):
            return {"Authorization": key}
        return {"Authorization": f"Api-Key {key}"}

    def body(self, query: str, region: int, depth: int, device: str = "desktop") -> dict[str, Any]:
        b = {"query": {"searchType": "SEARCH_TYPE_RU", "queryText": query[:400], "familyMode": "FAMILY_MODE_NONE",
                       "page": "0", "fixTypoMode": "FIX_TYPO_MODE_OFF"},
             "sortSpec": {"sortMode": "SORT_MODE_BY_RELEVANCE", "sortOrder": "SORT_ORDER_DESC"},
             "groupSpec": {"groupMode": "GROUP_MODE_DEEP", "groupsOnPage": str(max(1, min(int(depth), 100))), "docsInGroup": "1"},
             "maxPassages": "1", "region": str(region), "l10n": "LOCALIZATION_RU", "folderId": self.folder_id,
             "responseFormat": "FORMAT_XML"}
        if device == "mobile":   # мобильная выдача: поле userAgent (проверено 02.12 — выдача отличается от десктопной)
            b["userAgent"] = MOBILE_UA
        return b

    async def _post(self, url: str, json_body: dict) -> dict:
        cl = self._http or httpx.AsyncClient(timeout=60)
        try:
            r = await cl.post(url, json=json_body, headers=self._headers())
        finally:
            if self._http is None:
                await cl.aclose()
        if r.status_code >= 400:
            raise SerpError(f"Yandex Search API HTTP {r.status_code}: {r.text[:300]}")
        return r.json()

    @staticmethod
    def decode(raw: str) -> str:
        try:
            return base64.b64decode(raw).decode("utf-8", "replace")
        except (ValueError, TypeError):
            return raw

    async def submit(self, query: str, region: int, depth: int, device: str = "desktop"):
        if self.deferred:
            op = await self._post(YC_SEARCH_ASYNC_URL, self.body(query, region, depth, device))
            if not op.get("id"):
                raise SerpError(f"Search API не вернул id операции: {str(op)[:200]}")
            return op["id"], None
        data = await self._post(YC_SEARCH_URL, self.body(query, region, depth, device))
        return None, parse_yandex_xml(self.decode(data.get("rawData") or ""))

    async def fetch(self, ticket: str) -> SerpResult | None:
        cl = self._http or httpx.AsyncClient(timeout=60)
        try:
            r = await cl.get(YC_OPERATION_URL.format(id=ticket), headers=self._headers())
        finally:
            if self._http is None:
                await cl.aclose()
        if r.status_code >= 400:
            raise SerpError(f"Operation API HTTP {r.status_code}: {r.text[:300]}")
        op = r.json()
        if not op.get("done"):
            return None
        if op.get("error"):
            raise SerpError(f"Операция Search API с ошибкой: {op['error'].get('message') or op['error']}")
        return parse_yandex_xml(self.decode((op.get("response") or {}).get("rawData") or ""))


class XmlRiverSerp:
    """XMLRiver: Яндекс (lr = регион) и Google (loc — код локации XMLRiver). Синхронно."""
    deferred = False

    def __init__(self, user: str, key: str, engine: str = "yandex", google_loc: str = "", http: httpx.AsyncClient | None = None):
        if not user or not key:
            raise SerpError("Не заданы user и key XMLRiver (Настройки SEO)")
        self.user, self.key, self.engine, self.google_loc, self._http = user, key, engine, google_loc, http
        self.name = "xmlriver"

    async def submit(self, query: str, region: int, depth: int, device: str = "desktop"):
        params: dict[str, Any] = {"user": self.user, "key": self.key, "query": query, "groupby": max(10, min(int(depth), 100))}
        if self.engine == "google":
            url = XMLRIVER_GOOGLE_URL
            if self.google_loc:
                params["loc"] = self.google_loc
        else:
            url, params["lr"] = XMLRIVER_YANDEX_URL, region
        if device == "mobile":
            params["device"] = "mobile"
        cl = self._http or httpx.AsyncClient(timeout=90)
        try:
            r = await cl.get(url, params=params)
        finally:
            if self._http is None:
                await cl.aclose()
        if r.status_code >= 400:
            raise SerpError(f"XMLRiver HTTP {r.status_code}: {r.text[:200]}")
        return None, parse_yandex_xml(r.text)

    async def fetch(self, ticket: str) -> SerpResult | None:  # pragma: no cover - синхронный провайдер
        return None
