"""Асинхронный клиент MAX Bot API.

Документация: https://dev.max.ru/docs-api
Актуальный домен: https://platform-api2.max.ru (platform-api.max.ru устарел).

Клиент намеренно тонкий: только методы, которые нужны боту.
"""

from __future__ import annotations

import asyncio
import contextlib
import ipaddress
import logging
import os
import re
import ssl
import tempfile
from pathlib import Path
from typing import Any, Mapping, Sequence

import httpx

log = logging.getLogger(__name__)

DEFAULT_BASE_URL = "https://platform-api2.max.ru"
CA_BUNDLE = Path(__file__).with_name("certs") / "Russian_Trusted_Root_CA.cer"

# MAX обрабатывает загруженный файл асинхронно: сразу после загрузки
# отправка может упасть с кодом attachment.not.ready. Ждём с нарастающей паузой.
# Для документов (file) и аудио суммарно ждём около полутора минут; видео
# на стороне MAX часто не обрабатывается вовсе, поэтому для него ждём всего
# ~30 секунд и затем отправляем тот же файл документом (type=file).
READY_DELAYS: tuple[float, ...] = (1, 2, 4, 8, 15, 25, 35)
VIDEO_READY_DELAYS: tuple[float, ...] = (1, 2, 4, 8, 15)

_JSON_TOKEN_RE = re.compile(r'"token"\s*:\s*"([^"]+)"')
_XML_TOKEN_RE = re.compile(r"<token>\s*([^<\s]+)\s*</token>", re.IGNORECASE)


class MaxApiError(RuntimeError):
    """Ответ MAX API с HTTP-кодом >= 400."""

    def __init__(self, status: int, payload: Any) -> None:
        self.status = status
        self.payload = payload
        super().__init__(f"MAX API {status}: {payload}")

    @property
    def code(self) -> str:
        """Машинный код ошибки, например attachment.not.ready."""
        if isinstance(self.payload, Mapping):
            return str(self.payload.get("code") or "")
        return ""


def _target_params(chat_id: int | None, user_id: int | None) -> dict[str, int]:
    if chat_id is not None:
        return {"chat_id": int(chat_id)}
    if user_id is not None:
        return {"user_id": int(user_id)}
    raise ValueError("Нужен chat_id или user_id")


def _message_body(
    text: str,
    attachments: Sequence[Mapping[str, Any]] | None,
    keyboard: Sequence[Sequence[Mapping[str, Any]]] | None,
    fmt: str,
    notify: bool,
) -> dict[str, Any]:
    body: dict[str, Any] = {"text": text or "", "notify": notify, "format": fmt}
    items = [dict(item) for item in attachments or ()]
    if keyboard:
        rows = [[dict(button) for button in row] for row in keyboard if row]
        if rows:
            items.append({"type": "inline_keyboard", "payload": {"buttons": rows}})
    if items:
        body["attachments"] = items
    return body


def _valid_proxy(value: str | None) -> str | None:
    """Оставляет только корректный URL прокси.

    Кривые значения вроде NO_PROXY='...::1,[::1]' роняют httpx ещё до запроса,
    а MAX Bot API недоступен через локальный VPN-прокси, поэтому по умолчанию
    системные переменные прокси игнорируются.
    """
    if not value:
        return None
    try:
        parsed = httpx.URL(value)
    except Exception:
        log.warning("Игнорирую некорректный прокси %r", value)
        return None
    return value if parsed.scheme and parsed.host else None


def _default_no_proxy() -> str:
    """Чинит типичное кривое значение NO_PROXY вида ',::1,[::1]'.

    httpx не понимает запись IPv6 в квадратных скобках и падает с InvalidURL
    ещё до первого запроса, поэтому оставляем только корректные записи.
    """
    entries: list[str] = []
    for item in os.environ.get("NO_PROXY", "").replace(" ", "").split(","):
        if not item:
            continue
        candidate = item.lstrip(".")
        if "[" in candidate or "]" in candidate:
            # httpx разбирает "[::1]" как host="[" port=":1]" → InvalidURL.
            try:
                ipaddress.IPv6Address(candidate.strip("[]"))
            except ValueError:
                log.warning("Игнорирую некорректную запись NO_PROXY %r", item)
            continue
        else:
            try:
                address = ipaddress.ip_address(candidate)
                if address.version == 6:
                    continue  # IPv6 без скобок httpx тоже ломает
            except ValueError:
                if not all(ch.isalnum() or ch in ".-_" for ch in candidate):
                    log.warning("Игнорирую некорректную запись NO_PROXY %r", item)
                    continue
        entries.append(candidate)
    return ",".join(dict.fromkeys(entries))


def build_verify() -> bool | str:
    """verify для httpx: PEM-бандл из системных корней и сертификата НУЦ Минцифры."""
    if not CA_BUNDLE.is_file():
        return True
    try:
        context = ssl.create_default_context()
        context.load_verify_locations(cafile=str(CA_BUNDLE))
    except (OSError, ssl.SSLError) as exc:
        log.warning("Не удалось прочитать %s: %s", CA_BUNDLE, exc)
        return True
    pem = "".join(
        ssl.DER_cert_to_PEM_cert(data) for data in context.get_ca_certs(binary_form=True)
    )
    handle = tempfile.NamedTemporaryFile("w", suffix=".pem", delete=False, encoding="ascii")
    with handle:
        handle.write(pem)
    return handle.name


def clean_env() -> None:
    """Приводит NO_PROXY к виду, который понимает httpx."""
    os.environ["NO_PROXY"] = _default_no_proxy()


clean_env()  # на импорте: httpx читает NO_PROXY в конструкторе клиента


def _extract_token(response: httpx.Response) -> str | None:
    """Достаёт token из ответа на загрузку: JSON или XML (для видео MAX отдаёт XML)."""
    try:
        data = response.json()
    except ValueError:
        data = None
    if isinstance(data, Mapping):
        for section in ("videos", "audios", "photos", "files"):
            block = data.get(section)
            if isinstance(block, Mapping):
                for value in block.values():
                    if isinstance(value, Mapping) and value.get("token"):
                        return str(value["token"])
                if block.get("token"):
                    return str(block["token"])
    match = _JSON_TOKEN_RE.search(response.text) or _XML_TOKEN_RE.search(response.text)
    return match.group(1) if match else None


class MaxClient:
    """HTTP-клиент с токеном бота в заголовке Authorization."""

    def __init__(
        self,
        token: str,
        base_url: str = DEFAULT_BASE_URL,
        *,
        timeout: float = 60.0,
        proxy: str | None = None,
        verify: bool | str = True,
        trust_env: bool = True,
        transport: httpx.AsyncBaseTransport | None = None,
        ready_delays: Sequence[float] = READY_DELAYS,
    ) -> None:
        if not token:
            raise ValueError("Пустой токен бота MAX")
        # ОБЯЗАТЕЛЬНО до httpx.AsyncClient: httpx читает NO_PROXY в конструкторе
        # и падает на кривых записях вида '::1,[::1]' ещё до первого запроса.
        if trust_env:
            clean_env()
        if verify is True and transport is None:
            verify = build_verify()
        self._proxy = _valid_proxy(proxy)
        self._base_url = base_url
        self._timeout = timeout
        self._trust_env = trust_env
        self._transport = transport
        self._auth_headers = {"Authorization": token}
        self._limits = httpx.Limits(max_connections=10, max_keepalive_connections=5)
        self._verify = verify is not False
        # Сертификатный fallback может сработать одновременно у нескольких
        # запросов: переключаем клиент один раз, а старый не закрываем, пока
        # на нём могут быть чужие незавершённые запросы (закроем в aclose).
        self._cert_lock = asyncio.Lock()
        self._cert_fallback_used = False
        self._retired_clients: list[httpx.AsyncClient] = []
        self._http = httpx.AsyncClient(
            base_url=self._base_url,
            headers=self._auth_headers,
            timeout=self._timeout,
            proxy=self._proxy,
            verify=verify,
            trust_env=self._trust_env,
            transport=self._transport,
            limits=self._limits,
        )
        self._ready_delays = tuple(ready_delays)

    async def __aenter__(self) -> "MaxClient":
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        clients = [self._http, *self._retired_clients]
        self._retired_clients.clear()
        for client in clients:
            with contextlib.suppress(Exception):
                await client.aclose()

    # --- низкий уровень ---------------------------------------------------

    async def _request(self, method: str, path: str, **kwargs: Any) -> dict[str, Any]:
        try:
            response = await self._http.request(method, path, **kwargs)
        except httpx.ConnectError as exc:
            if "CERTIFICATE_VERIFY_FAILED" not in str(exc):
                raise
            async with self._cert_lock:
                if self._verify:
                    # Прокси/VPN с подменой сертификата: переключаемся на
                    # клиент без проверки цепочки и повторяем запрос.
                    log.warning("Сертификат MAX API не прошёл проверку — повторяю без неё")
                    old = self._http
                    self._retired_clients.append(old)
                    self._verify = False
                    self._cert_fallback_used = True
                    self._http = httpx.AsyncClient(
                        base_url=self._base_url,
                        headers=self._auth_headers,
                        timeout=self._timeout,
                        proxy=self._proxy,
                        verify=False,
                        trust_env=self._trust_env,
                        transport=self._transport,
                        limits=self._limits,
                    )
                elif not self._cert_fallback_used:
                    raise
                # Иначе другой запрос уже переключил клиент — просто повторяем
                # на новом, не роняя параллельные запросы пользователей.
            response = await self._http.request(method, path, **kwargs)
        # 429 — запрос отклонён без обработки, его безопасно повторить.
        for attempt in range(2):
            if response.status_code != 429:
                break
            retry_after = response.headers.get("Retry-After") or ""
            try:
                delay = float(retry_after)
            except ValueError:
                delay = 1.0 * (attempt + 1)
            delay = max(0.2, min(5.0, delay))
            log.warning("MAX API 429 — повтор через %.1f с", delay)
            await asyncio.sleep(delay)
            response = await self._http.request(method, path, **kwargs)
        if response.status_code >= 400:
            try:
                payload: Any = response.json()
            except ValueError:
                payload = response.text[:500]
            raise MaxApiError(response.status_code, payload)
        if not response.content:
            return {}
        try:
            return response.json()
        except ValueError:
            return {}

    # --- методы API --------------------------------------------------------

    async def get_me(self) -> dict[str, Any]:
        return await self._request("GET", "/me")

    async def get_updates(
        self,
        *,
        marker: int | None = None,
        timeout: int = 30,
        limit: int = 100,
        types: Sequence[str] | None = None,
    ) -> dict[str, Any]:
        params: dict[str, Any] = {"timeout": timeout, "limit": limit}
        if marker is not None:
            params["marker"] = marker
        if types:
            params["types"] = ",".join(types)
        return await self._request("GET", "/updates", params=params)

    async def subscribe(self, url: str, *, update_types: Sequence[str] | None = None) -> dict[str, Any]:
        """Подписка на вебхуки: MAX будет присылать обновления на url."""
        body: dict[str, Any] = {"url": url}
        if update_types:
            body["update_types"] = list(update_types)
        return await self._request("POST", "/subscriptions", json=body)

    async def subscriptions(self) -> list[dict[str, Any]]:
        """Текущие подписки — чтобы проверить, куда идут обновления."""
        data = await self._request("GET", "/subscriptions")
        return list(data.get("subscriptions") or [])

    async def send_message(
        self,
        *,
        text: str = "",
        chat_id: int | None = None,
        user_id: int | None = None,
        attachments: Sequence[Mapping[str, Any]] | None = None,
        keyboard: Sequence[Sequence[Mapping[str, Any]]] | None = None,
        fmt: str = "html",
        notify: bool = True,
    ) -> dict[str, Any]:
        body = _message_body(text, attachments, keyboard, fmt, notify)
        data = await self._request("POST", "/messages", params=_target_params(chat_id, user_id), json=body)
        return data.get("message") or {}

    async def edit_message(
        self,
        message_id: str,
        *,
        text: str = "",
        attachments: Sequence[Mapping[str, Any]] | None = None,
        keyboard: Sequence[Sequence[Mapping[str, Any]]] | None = None,
        fmt: str = "html",
    ) -> dict[str, Any]:
        body = _message_body(text, attachments, keyboard, fmt, True)
        data = await self._request("PUT", "/messages", params={"message_id": message_id}, json=body)
        return data.get("message") or {}

    async def answer_callback(
        self,
        callback_id: str,
        *,
        text: str | None = None,
        attachments: Sequence[Mapping[str, Any]] | None = None,
        keyboard: Sequence[Sequence[Mapping[str, Any]]] | None = None,
        notification: str | None = None,
        fmt: str = "html",
    ) -> dict[str, Any]:
        body: dict[str, Any] = {}
        if text is not None or attachments or keyboard:
            body["message"] = _message_body(text or "", attachments, keyboard, fmt, True)
        if notification:
            body["notification"] = notification
        data = await self._request("POST", "/answers", params={"callback_id": callback_id}, json=body)
        return data.get("message") or {}

    async def upload(self, kind: str, path: Path, mime: str) -> str:
        """Загрузить файл и вернуть token вложения.

        Шаг 1: POST /uploads -> {url, token}. Для видео и аудио MAX отдаёт token
        уже здесь, а ответ на саму загрузку может быть не-JSON (для видео — XML),
        поэтому token из шага 1 считается основным.
        """
        info = await self._request("POST", "/uploads", params={"type": kind})
        upload_url = info.get("url")
        if not upload_url:
            raise MaxApiError(0, f"Нет url для загрузки: {info}")
        response: httpx.Response | None = None
        for attempt in range(2):
            try:
                # Открываем файл заново на каждую попытку: поток уже прочитан.
                with path.open("rb") as stream:
                    response = await self._http.post(
                        upload_url,
                        files={"data": (path.name, stream, mime)},
                        timeout=httpx.Timeout(60.0, read=300.0, write=300.0),
                    )
                break
            except (httpx.ConnectError, httpx.ConnectTimeout):
                # Соединение не успело установиться — файл ещё не передавался,
                # поэтому один повтор безопасен и не тратит трафик.
                if attempt:
                    raise
                await asyncio.sleep(1.0)
        assert response is not None
        if response.status_code >= 400:
            raise MaxApiError(response.status_code, response.text[:500])
        token = info.get("token") or _extract_token(response)
        if not token:
            raise MaxApiError(response.status_code, f"Не удалось получить token: {response.text[:300]}")
        log.info("Файл %s загружен в MAX, token=%s…", path.name, str(token)[:8])
        return str(token)

    async def send_attachment(
        self,
        kind: str,
        token: str,
        *,
        text: str = "",
        chat_id: int | None = None,
        user_id: int | None = None,
        keyboard: Sequence[Sequence[Mapping[str, Any]]] | None = None,
        fmt: str = "html",
        ready_delays: Sequence[float] | None = None,
    ) -> dict[str, Any]:
        """Отправить вложение, дожидаясь, пока MAX обработает файл.

        ready_delays позволяет для конкретного типа вложения задать свой
        бюджет ожидания (например, для file — короче, чем по умолчанию).
        """
        last_error: MaxApiError | None = None
        delays = self._ready_delays if ready_delays is None else tuple(ready_delays)
        for delay in (0.0, *delays):
            if delay:
                await asyncio.sleep(delay)
            try:
                return await self.send_message(
                    text=text,
                    chat_id=chat_id,
                    user_id=user_id,
                    attachments=[{"type": kind, "payload": {"token": token}}],
                    keyboard=keyboard,
                    fmt=fmt,
                )
            except MaxApiError as exc:
                if exc.code != "attachment.not.ready":
                    raise
                last_error = exc
                log.info("Вложение ещё обрабатывается, ждём %.0f c", delay or 1)
        raise last_error or MaxApiError(0, "Вложение не готово")

