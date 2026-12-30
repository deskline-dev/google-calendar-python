# Google Calendar API reference

All Google Calendar calls go through Deskline unified dispatch:

```
POST /v1/platform/dispatch
{ "serviceId": "google-calendar", "category": "scheduling",
  "resource": "<resource>", "operation": "<operation>",
  "consumerId": "<end user id>", "record": { }, "id": "<record id>",
  "limit": 25, "cursor": "<cursor>", "scopes": ["<resource>:read"] }
```

List responses carry `data` plus a `pagination` block with
`nextCursor` and `hasMore`. Errors use the shared Deskline
envelope: `code`, `message`, `fix`, `guideUrl`, and `details`
with a `requestId`.

## Resources

### calendars

Operations: list, get, create, update, void, delete and batch.
Custom fields: lossless.

| Operation | Client method |
| --- | --- |
| list | `list_calendars(limit=, cursor=), list_all_calendars(), iterate_calendars()` |
| get | `get_calendars(record_id)` |
| create | `create_calendars(record)` |
| update | `update_calendars(record_id, record)` |
| void | `void_calendars(record_id)` |
| delete | `delete_calendars(record_id)` |
| batch | `batch_calendars(records, item_operation=)` |

### calendar-list

Operations: list, get, create, update, void, delete and batch.
Custom fields: lossless.

| Operation | Client method |
| --- | --- |
| list | `list_calendar_list(limit=, cursor=), list_all_calendar_list(), iterate_calendar_list()` |
| get | `get_calendar_list(record_id)` |
| create | `create_calendar_list(record)` |
| update | `update_calendar_list(record_id, record)` |
| void | `void_calendar_list(record_id)` |
| delete | `delete_calendar_list(record_id)` |
| batch | `batch_calendar_list(records, item_operation=)` |

### events

Operations: list, get, create, update, void, delete and batch.
Custom fields: lossless.

| Operation | Client method |
| --- | --- |
| list | `list_events(limit=, cursor=), list_all_events(), iterate_events()` |
| get | `get_events(record_id)` |
| create | `create_events(record)` |
| update | `update_events(record_id, record)` |
| void | `void_events(record_id)` |
| delete | `delete_events(record_id)` |
| batch | `batch_events(records, item_operation=)` |

### free-busy

Operations: list, get, create, update, void, delete and batch.
Custom fields: lossless.

| Operation | Client method |
| --- | --- |
| list | `list_free_busy(limit=, cursor=), list_all_free_busy(), iterate_free_busy()` |
| get | `get_free_busy(record_id)` |
| create | `create_free_busy(record)` |
| update | `update_free_busy(record_id, record)` |
| void | `void_free_busy(record_id)` |
| delete | `delete_free_busy(record_id)` |
| batch | `batch_free_busy(records, item_operation=)` |

## Platform endpoints this client also uses

| Endpoint | Purpose |
| --- | --- |
| POST /v1/platform/dispatch | Every resource operation above |
| GET /v1/platform/coverage | Live coverage list for all connectors |
| GET /v1/end-users, POST /v1/end-users | End users for hosted connect |
| POST /v1/auth-sessions | Hosted connect sessions |
| GET /v1/webhook-endpoints, POST /v1/webhook-endpoints | Webhook endpoints |
| GET /health | Service health |
