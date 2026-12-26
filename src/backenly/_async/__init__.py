"""Optional asynchronous client package (`pip install 'backenly[async]'`)."""

from .auth import AsyncAuthModule
from .auth_admin import AsyncAdminAuthModule
from .client import AsyncBackenlyClient, create_async_client
from .database import AsyncQueryBuilder, AsyncTableClient
from .presence import AsyncPresenceModule
from .realtime import AsyncRealtimeModule
from .storage import AsyncStorageModule

__all__ = [
    "AsyncAdminAuthModule",
    "AsyncAuthModule",
    "AsyncBackenlyClient",
    "AsyncPresenceModule",
    "AsyncQueryBuilder",
    "AsyncRealtimeModule",
    "AsyncStorageModule",
    "AsyncTableClient",
    "create_async_client",
]
