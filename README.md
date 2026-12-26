# backenly (Python SDK)

Python client SDK for [Backenly](https://backenly.com) — database, auth, storage, realtime SSE, presence, broadcast, and RPC.

- **Zero dependencies** for the synchronous client (`BackenlyClient`).
- **Optional async client** (`AsyncBackenlyClient`) via `aiohttp`.
- **Full parity** with [`@backenly/sdk`](https://github.com/backenly/backenly/tree/main/packages/sdk).

## Installation

```bash
pip install backenly
```

With optional async support (`AsyncBackenlyClient`):

```bash
pip install "backenly[async]"
```

Or install directly from GitHub:

```bash
pip install git+https://github.com/backenly/Backenly-python.git
# With async support:
pip install "backenly[async] @ git+https://github.com/backenly/Backenly-python.git"
```

## Quickstart (Sync)

```python
import os
from backenly import create_client

backend = create_client(
    project_id=os.environ["BACKENLY_PROJECT_ID"],
    api_key=os.environ["BACKENLY_CLIENT_KEY"],
)

# Simple table API
posts = backend.posts.list(where={"published": True}, order_by="createdAt", order="desc", limit=20)
created = backend.posts.create({"title": "Hello from Python", "published": True})
one = backend.posts.get(created["id"])

# Fluent query builder (use from_ or table().query() since `from` is a Python keyword)
result = (
    backend.from_("posts")
    .select("id, title")
    .eq("published", True)
    .gte("views", 100)
    .order("createdAt", ascending=False)
    .limit(10)
    .execute()
)
```

## Async Client

```python
import asyncio
from backenly import create_async_client

async def main() -> None:
    async with create_async_client(project_id="...", api_key="...") as backend:
        await backend.auth.sign_in("user@example.com", "secret123")
        posts = await backend.posts.list(limit=10)
        print(posts)

asyncio.run(main())
```

## Authentication

```python
# Sign up & sign in (JWT is stored automatically in memory, or pass FileTokenStorage)
res = backend.auth.sign_up("user@example.com", "secret123", name="Ada")
res = backend.auth.sign_in("user@example.com", "secret123")
me = backend.auth.get_user()

# Email OTP
backend.auth.request_email_code("user@example.com")
backend.auth.verify_email_code("user@example.com", "123456")

# Sessions & logout
sessions = backend.auth.list_sessions()
backend.auth.logout(scope="local")  # or "others", "global"
```

### Server-side Admin Auth (Service-Role Key)

```python
admin = create_client(project_id="...", api_key=os.environ["BACKENLY_SERVICE_ROLE_KEY"])
user = admin.auth.admin.create_user("staff@example.com", password="...", role="staff", email_verified=True)
page = admin.auth.admin.list_users(page=1, per_page=50)
admin.auth.admin.update_user(user["id"], blocked=True)
admin.auth.admin.delete_user(user["id"])
```

## Storage

```python
uploaded = backend.storage.upload(b"hello world", "notes/hello.txt", bucket="default")
signed = backend.storage.create_signed_url(uploaded["id"], expires_in=60)
backend.storage.delete(uploaded["id"])
```

## Realtime, Presence & Broadcast

```python
unsub = backend.messages.subscribe(lambda evt: print("DB event:", evt))

backend.presence.join(me["id"], {"name": "Ada"})
online = backend.presence.list()

unsub_typing = backend.on_broadcast("typing", lambda payload, _evt: print("typing:", payload))
backend.broadcast("typing", {"userId": me["id"]})

# Cleanup
unsub()
unsub_typing()
backend.close()
```

## RPC

```python
slot = backend.rpc("reserve_slot", {"p_slot_id": "slot_1"})
open_slots = backend.rpc("open_slots", {"day": "2026-12-07"}, get=True)
```

## Contributing

Fork this repository, make your change on a branch, and open a pull request against `main`.

## License

[MIT](./LICENSE)
