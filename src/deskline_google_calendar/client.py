"""Sync Deskline Google Calendar client.

Zero runtime dependencies: the client uses ``urllib.request`` from
the standard library.

A transport is any callable with this shape::

    transport(method, url, headers, body_bytes, timeout_seconds)
        -> (status, response_headers, response_body_bytes)

Response header names may use any case. A transport raises an
exception for network-level failures; HTTP error statuses are
returned, not raised.
"""

from __future__ import annotations

import json
import os
import random
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from email.utils import parsedate_to_datetime
from typing import Any, Callable, Dict, List, Mapping, Optional, Tuple

from .errors import APIConnectionError, APIConnectionTimeoutError, DesklineError

__version__ = "0.1.0"

SERVICE_ID = "google-calendar"
CATEGORY = "scheduling"

RESOURCES = [
    {
        "resource": "calendars",
        "operations": [
            "list",
            "get",
            "create",
            "update",
            "void",
            "delete",
            "batch"
        ]
    },
    {
        "resource": "calendar-list",
        "operations": [
            "list",
            "get",
            "create",
            "update",
            "void",
            "delete",
            "batch"
        ]
    },
    {
        "resource": "events",
        "operations": [
            "list",
            "get",
            "create",
            "update",
            "void",
            "delete",
            "batch"
        ]
    },
    {
        "resource": "free-busy",
        "operations": [
            "list",
            "get",
            "create",
            "update",
            "void",
            "delete",
            "batch"
        ]
    }
]

_RETRYABLE_STATUSES = (429, 502, 503, 504)
_DEFAULT_BASE_URL = "https://deskline.dev"

Transport = Callable[
    [str, str, Dict[str, str], Optional[bytes], float],
    Tuple[int, Mapping[str, str], bytes],
]


def _urllib_transport(method, url, headers, body, timeout):
    request = urllib.request.Request(url, data=body, method=method)
    for key, value in headers.items():
        request.add_header(key, value)
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return response.status, dict(response.headers.items()), response.read()
    except urllib.error.HTTPError as err:
        return err.code, dict(err.headers.items()) if err.headers else {}, err.read()


def _header(headers: Mapping[str, str], name: str) -> Optional[str]:
    for key, value in headers.items():
        if key.lower() == name.lower():
            return value
    return None


def _parse(status, headers, raw):
    parsed: Any = {}
    if raw:
        try:
            parsed = json.loads(raw.decode("utf-8"))
        except (ValueError, UnicodeDecodeError):
            parsed = {}
    if 200 <= status < 300:
        return parsed
    raise DesklineError(status, parsed, _header(headers, "x-request-id"))


class _Base:
    def __init__(self, api_key=None, base_url=None, timeout_seconds=60.0,
                 max_retries=2, retry_base_seconds=0.25, transport=None,
                 sleep=time.sleep):
        self.api_key = api_key if api_key is not None else os.environ.get("DESKLINE_API_KEY")
        if not self.api_key:
            raise ValueError(
                "A Deskline API key is required: pass api_key or set DESKLINE_API_KEY.")
        self.base_url = (base_url or os.environ.get("DESKLINE_BASE_URL")
                         or _DEFAULT_BASE_URL).rstrip("/")
        self.timeout_seconds = float(timeout_seconds)
        self.max_retries = int(max_retries)
        self.retry_base_seconds = float(retry_base_seconds)
        self.transport = transport or _urllib_transport
        self.sleep = sleep

    def _headers(self, extra=None):
        headers = {
            "authorization": "Bearer " + self.api_key,
            "content-type": "application/json",
            "accept": "application/json",
            "user-agent": "deskline-google-calendar-python/" + __version__,
        }
        if extra:
            headers.update(extra)
        return headers

    def _backoff(self, attempt, headers):
        retry_after = _header(headers, "retry-after") if headers else None
        if retry_after:
            try:
                return min(max(float(retry_after), 0.0), 30.0)
            except ValueError:
                try:
                    when = parsedate_to_datetime(retry_after)
                    return min(max(when.timestamp() - time.time(), 0.0), 30.0)
                except (TypeError, ValueError):
                    pass
        return self.retry_base_seconds * (2 ** attempt) + random.random() * self.retry_base_seconds

    def _dispatch_body(self, resource, operation, consumer_id=None,
                       company_id=None, record=None, record_id=None,
                       limit=None, cursor=None, scopes=None, extra=None):
        body: Dict[str, Any] = {
            "serviceId": SERVICE_ID,
            "category": CATEGORY,
            "resource": resource,
            "operation": operation,
            "scopes": scopes or [
                resource + ":read", resource + ":write", resource + ":delete"],
        }
        if consumer_id:
            body["consumerId"] = consumer_id
        if company_id:
            body["companyId"] = company_id
        if record is not None:
            body["record"] = record
        if record_id is not None:
            body["id"] = record_id
        if limit is not None:
            body["limit"] = limit
        if cursor is not None:
            body["cursor"] = cursor
        if extra:
            body.update(extra)
        return body

    def _dispatch_headers(self, consumer_id=None):
        headers = {"x-deskline-service-id": SERVICE_ID}
        if consumer_id:
            headers["x-deskline-consumer-id"] = consumer_id
        return headers


class DesklineGoogleCalendarClient(_Base):
    """Deskline client for Google Calendar. Server-side only: the API key
    is a secret, so never ship it in a browser or a mobile app."""

    def _client_call(self, _kind, body, consumer_id=None):
        return self.dispatch_raw(body, consumer_id=consumer_id)

    def request(self, method, path, body=None, extra_headers=None,
                idempotency_key=None):
        """Generic request helper for any documented operation."""
        headers = self._headers(extra_headers)
        safe = method.upper() == "GET"
        if method.upper() != "GET":
            if isinstance(idempotency_key, str) and idempotency_key:
                headers["idempotency-key"] = idempotency_key
                safe = True
            elif idempotency_key is not False:
                headers["idempotency-key"] = str(uuid.uuid4())
                safe = True
        payload = None if body is None else json.dumps(body).encode("utf-8")
        last_error: Optional[Exception] = None
        for attempt in range(self.max_retries + 1):
            try:
                status, resp_headers, raw = self.transport(
                    method.upper(), self.base_url + path, headers, payload,
                    self.timeout_seconds)
            except Exception as err:  # network-level failure
                last_error = APIConnectionError("Deskline request did not complete.")
                last_error.__cause__ = err
                if not safe or attempt == self.max_retries:
                    raise last_error
                self.sleep(self._backoff(attempt, None))
                continue
            try:
                return _parse(status, resp_headers, raw)
            except DesklineError as err:
                last_error = err
                if not safe or status not in _RETRYABLE_STATUSES or attempt == self.max_retries:
                    raise
                self.sleep(self._backoff(attempt, resp_headers))
        raise last_error if last_error else RuntimeError("Request failed.")

    def health(self):
        """Service health."""
        return self.request("GET", "/health")

    def dispatch(self, resource, operation, consumer_id=None, **fields):
        """One unified dispatch call for Google Calendar."""
        body = self._dispatch_body(resource, operation, consumer_id=consumer_id,
                                   **fields)
        return self.dispatch_raw(body, consumer_id=consumer_id)

    def dispatch_raw(self, body, consumer_id=None):
        return self.request("POST", "/v1/platform/dispatch", body,
                            extra_headers=self._dispatch_headers(consumer_id))

    def for_consumer(self, consumer_id):
        """Bind the client to one end user so calls stay scoped."""
        return BoundGoogleCalendarConsumer(self, consumer_id)

    # Hosted connect and webhooks, shared by every Deskline connector.

    def list_end_users(self):
        return self.request("GET", "/v1/end-users")

    def create_end_user(self, input_data):
        return self.request("POST", "/v1/end-users", dict(input_data))

    def get_end_user(self, end_user_id):
        return self.request("GET", "/v1/end-users/" + urllib.parse.quote(str(end_user_id), safe=""))

    def create_auth_session(self, input_data):
        return self.request("POST", "/v1/auth-sessions", dict(input_data))

    def list_webhook_endpoints(self):
        return self.request("GET", "/v1/webhook-endpoints")

    def create_webhook_endpoint(self, input_data):
        return self.request("POST", "/v1/webhook-endpoints", dict(input_data))

    def list_calendars(self, consumer_id=None, limit=None, cursor=None):
        """List one page of calendars records."""
        return self._client_call("dispatch", self._dispatch_body(
            "calendars", "list", consumer_id=consumer_id, limit=limit, cursor=cursor),
            consumer_id=consumer_id)

    def list_all_calendars(self, consumer_id=None, limit=None):
        """Fetch every calendars record, following cursors."""
        return list(self.iterate_calendars(consumer_id=consumer_id, limit=limit))

    def iterate_calendars(self, consumer_id=None, limit=None):
        """Yield every calendars record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_calendars(consumer_id=consumer_id, limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_calendars(self, record_id, consumer_id=None):
        """Get one calendars record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "calendars", "get", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def create_calendars(self, record, consumer_id=None):
        """Create a calendars record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._dispatch_body(
            "calendars", "create", consumer_id=consumer_id, record=record),
            consumer_id=consumer_id)

    def update_calendars(self, record_id, record, consumer_id=None):
        """Update a calendars record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "calendars", "update", consumer_id=consumer_id, record=record,
            record_id=record_id), consumer_id=consumer_id)

    def void_calendars(self, record_id, consumer_id=None):
        """Void a calendars record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "calendars", "void", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def delete_calendars(self, record_id, consumer_id=None):
        """Delete a calendars record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._dispatch_body(
            "calendars", "delete", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def batch_calendars(self, records, item_operation="create", consumer_id=None):
        """Run one operation over many calendars records in a single dispatch."""
        return self._client_call("dispatch", self._dispatch_body(
            "calendars", "batch", consumer_id=consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=consumer_id)

    def list_calendar_list(self, consumer_id=None, limit=None, cursor=None):
        """List one page of calendar-list records."""
        return self._client_call("dispatch", self._dispatch_body(
            "calendar-list", "list", consumer_id=consumer_id, limit=limit, cursor=cursor),
            consumer_id=consumer_id)

    def list_all_calendar_list(self, consumer_id=None, limit=None):
        """Fetch every calendar-list record, following cursors."""
        return list(self.iterate_calendar_list(consumer_id=consumer_id, limit=limit))

    def iterate_calendar_list(self, consumer_id=None, limit=None):
        """Yield every calendar-list record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_calendar_list(consumer_id=consumer_id, limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_calendar_list(self, record_id, consumer_id=None):
        """Get one calendar-list record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "calendar-list", "get", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def create_calendar_list(self, record, consumer_id=None):
        """Create a calendar-list record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._dispatch_body(
            "calendar-list", "create", consumer_id=consumer_id, record=record),
            consumer_id=consumer_id)

    def update_calendar_list(self, record_id, record, consumer_id=None):
        """Update a calendar-list record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "calendar-list", "update", consumer_id=consumer_id, record=record,
            record_id=record_id), consumer_id=consumer_id)

    def void_calendar_list(self, record_id, consumer_id=None):
        """Void a calendar-list record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "calendar-list", "void", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def delete_calendar_list(self, record_id, consumer_id=None):
        """Delete a calendar-list record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._dispatch_body(
            "calendar-list", "delete", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def batch_calendar_list(self, records, item_operation="create", consumer_id=None):
        """Run one operation over many calendar-list records in a single dispatch."""
        return self._client_call("dispatch", self._dispatch_body(
            "calendar-list", "batch", consumer_id=consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=consumer_id)

    def list_events(self, consumer_id=None, limit=None, cursor=None):
        """List one page of events records."""
        return self._client_call("dispatch", self._dispatch_body(
            "events", "list", consumer_id=consumer_id, limit=limit, cursor=cursor),
            consumer_id=consumer_id)

    def list_all_events(self, consumer_id=None, limit=None):
        """Fetch every events record, following cursors."""
        return list(self.iterate_events(consumer_id=consumer_id, limit=limit))

    def iterate_events(self, consumer_id=None, limit=None):
        """Yield every events record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_events(consumer_id=consumer_id, limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_events(self, record_id, consumer_id=None):
        """Get one events record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "events", "get", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def create_events(self, record, consumer_id=None):
        """Create a events record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._dispatch_body(
            "events", "create", consumer_id=consumer_id, record=record),
            consumer_id=consumer_id)

    def update_events(self, record_id, record, consumer_id=None):
        """Update a events record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "events", "update", consumer_id=consumer_id, record=record,
            record_id=record_id), consumer_id=consumer_id)

    def void_events(self, record_id, consumer_id=None):
        """Void a events record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "events", "void", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def delete_events(self, record_id, consumer_id=None):
        """Delete a events record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._dispatch_body(
            "events", "delete", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def batch_events(self, records, item_operation="create", consumer_id=None):
        """Run one operation over many events records in a single dispatch."""
        return self._client_call("dispatch", self._dispatch_body(
            "events", "batch", consumer_id=consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=consumer_id)

    def list_free_busy(self, consumer_id=None, limit=None, cursor=None):
        """List one page of free-busy records."""
        return self._client_call("dispatch", self._dispatch_body(
            "free-busy", "list", consumer_id=consumer_id, limit=limit, cursor=cursor),
            consumer_id=consumer_id)

    def list_all_free_busy(self, consumer_id=None, limit=None):
        """Fetch every free-busy record, following cursors."""
        return list(self.iterate_free_busy(consumer_id=consumer_id, limit=limit))

    def iterate_free_busy(self, consumer_id=None, limit=None):
        """Yield every free-busy record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_free_busy(consumer_id=consumer_id, limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_free_busy(self, record_id, consumer_id=None):
        """Get one free-busy record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "free-busy", "get", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def create_free_busy(self, record, consumer_id=None):
        """Create a free-busy record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._dispatch_body(
            "free-busy", "create", consumer_id=consumer_id, record=record),
            consumer_id=consumer_id)

    def update_free_busy(self, record_id, record, consumer_id=None):
        """Update a free-busy record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "free-busy", "update", consumer_id=consumer_id, record=record,
            record_id=record_id), consumer_id=consumer_id)

    def void_free_busy(self, record_id, consumer_id=None):
        """Void a free-busy record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "free-busy", "void", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def delete_free_busy(self, record_id, consumer_id=None):
        """Delete a free-busy record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._dispatch_body(
            "free-busy", "delete", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def batch_free_busy(self, records, item_operation="create", consumer_id=None):
        """Run one operation over many free-busy records in a single dispatch."""
        return self._client_call("dispatch", self._dispatch_body(
            "free-busy", "batch", consumer_id=consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=consumer_id)


class BoundGoogleCalendarConsumer:
    """A Google Calendar client bound to one end user (consumer)."""

    def __init__(self, client, consumer_id):
        self._client = client
        self._consumer_id = consumer_id

    def _client_call(self, _kind, body, consumer_id=None):
        return self._client.dispatch_raw(body, consumer_id=self._consumer_id)

    def dispatch(self, resource, operation, **fields):
        return self._client.dispatch(resource, operation,
                                     consumer_id=self._consumer_id, **fields)

    def list_calendars(self, limit=None, cursor=None):
        """List one page of calendars records."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "calendars", "list", consumer_id=self._consumer_id, limit=limit, cursor=cursor),
            consumer_id=self._consumer_id)

    def list_all_calendars(self, limit=None):
        """Fetch every calendars record, following cursors."""
        return list(self.iterate_calendars(limit=limit))

    def iterate_calendars(self, limit=None):
        """Yield every calendars record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_calendars(limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_calendars(self, record_id):
        """Get one calendars record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "calendars", "get", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def create_calendars(self, record):
        """Create a calendars record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "calendars", "create", consumer_id=self._consumer_id, record=record),
            consumer_id=self._consumer_id)

    def update_calendars(self, record_id, record):
        """Update a calendars record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "calendars", "update", consumer_id=self._consumer_id, record=record,
            record_id=record_id), consumer_id=self._consumer_id)

    def void_calendars(self, record_id):
        """Void a calendars record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "calendars", "void", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def delete_calendars(self, record_id):
        """Delete a calendars record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "calendars", "delete", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def batch_calendars(self, records, item_operation="create"):
        """Run one operation over many calendars records in a single dispatch."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "calendars", "batch", consumer_id=self._consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=self._consumer_id)

    def list_calendar_list(self, limit=None, cursor=None):
        """List one page of calendar-list records."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "calendar-list", "list", consumer_id=self._consumer_id, limit=limit, cursor=cursor),
            consumer_id=self._consumer_id)

    def list_all_calendar_list(self, limit=None):
        """Fetch every calendar-list record, following cursors."""
        return list(self.iterate_calendar_list(limit=limit))

    def iterate_calendar_list(self, limit=None):
        """Yield every calendar-list record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_calendar_list(limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_calendar_list(self, record_id):
        """Get one calendar-list record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "calendar-list", "get", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def create_calendar_list(self, record):
        """Create a calendar-list record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "calendar-list", "create", consumer_id=self._consumer_id, record=record),
            consumer_id=self._consumer_id)

    def update_calendar_list(self, record_id, record):
        """Update a calendar-list record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "calendar-list", "update", consumer_id=self._consumer_id, record=record,
            record_id=record_id), consumer_id=self._consumer_id)

    def void_calendar_list(self, record_id):
        """Void a calendar-list record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "calendar-list", "void", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def delete_calendar_list(self, record_id):
        """Delete a calendar-list record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "calendar-list", "delete", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def batch_calendar_list(self, records, item_operation="create"):
        """Run one operation over many calendar-list records in a single dispatch."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "calendar-list", "batch", consumer_id=self._consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=self._consumer_id)

    def list_events(self, limit=None, cursor=None):
        """List one page of events records."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "events", "list", consumer_id=self._consumer_id, limit=limit, cursor=cursor),
            consumer_id=self._consumer_id)

    def list_all_events(self, limit=None):
        """Fetch every events record, following cursors."""
        return list(self.iterate_events(limit=limit))

    def iterate_events(self, limit=None):
        """Yield every events record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_events(limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_events(self, record_id):
        """Get one events record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "events", "get", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def create_events(self, record):
        """Create a events record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "events", "create", consumer_id=self._consumer_id, record=record),
            consumer_id=self._consumer_id)

    def update_events(self, record_id, record):
        """Update a events record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "events", "update", consumer_id=self._consumer_id, record=record,
            record_id=record_id), consumer_id=self._consumer_id)

    def void_events(self, record_id):
        """Void a events record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "events", "void", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def delete_events(self, record_id):
        """Delete a events record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "events", "delete", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def batch_events(self, records, item_operation="create"):
        """Run one operation over many events records in a single dispatch."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "events", "batch", consumer_id=self._consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=self._consumer_id)

    def list_free_busy(self, limit=None, cursor=None):
        """List one page of free-busy records."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "free-busy", "list", consumer_id=self._consumer_id, limit=limit, cursor=cursor),
            consumer_id=self._consumer_id)

    def list_all_free_busy(self, limit=None):
        """Fetch every free-busy record, following cursors."""
        return list(self.iterate_free_busy(limit=limit))

    def iterate_free_busy(self, limit=None):
        """Yield every free-busy record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_free_busy(limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_free_busy(self, record_id):
        """Get one free-busy record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "free-busy", "get", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def create_free_busy(self, record):
        """Create a free-busy record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "free-busy", "create", consumer_id=self._consumer_id, record=record),
            consumer_id=self._consumer_id)

    def update_free_busy(self, record_id, record):
        """Update a free-busy record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "free-busy", "update", consumer_id=self._consumer_id, record=record,
            record_id=record_id), consumer_id=self._consumer_id)

    def void_free_busy(self, record_id):
        """Void a free-busy record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "free-busy", "void", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def delete_free_busy(self, record_id):
        """Delete a free-busy record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "free-busy", "delete", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def batch_free_busy(self, records, item_operation="create"):
        """Run one operation over many free-busy records in a single dispatch."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "free-busy", "batch", consumer_id=self._consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=self._consumer_id)

