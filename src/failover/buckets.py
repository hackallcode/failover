import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from nats.js import JetStreamContext
from nats.js.api import KeyValueConfig
from nats.js.errors import NotFoundError
from nats.js.kv import KeyValue

# The error codes of a write that compared a revision and found another.
WRONG_LAST_SEQUENCE = (10071, 10164)


def stream(bucket_name: str) -> str:
    return f"KV_{bucket_name}"


async def bucket(js: JetStreamContext, config: KeyValueConfig) -> KeyValue:
    """Direct reads on, whoever created the bucket: the nearest replica answers, not the stream leader on another
    server."""
    try:
        info = await js.stream_info(stream(config.bucket))
    except NotFoundError:
        return await js.create_key_value(config=config)
    if bool(info.config.allow_direct) != bool(config.direct):
        info.config.allow_direct = bool(config.direct)
        await js.update_stream(info.config)
    return await js.key_value(config.bucket)


async def exact(js: JetStreamContext, bucket_name: str, key: str) -> tuple[bytes | None, int]:
    """Value and revision from the stream leader: a direct get may come from a lagging replica."""
    try:
        msg = await js.get_msg(stream(bucket_name), subject=f"$KV.{bucket_name}.{key}", direct=False)
    except NotFoundError:
        return None, 0
    return msg.data or None, msg.seq


@asynccontextmanager
async def watching(kv: KeyValue, keys: str) -> AsyncIterator[KeyValue.KeyWatcher]:
    """nats-py keeps the subscription of a watch cancelled while it opens, and buffers what nobody reads: such a watch
    is left to open, then stopped."""
    opening = asyncio.ensure_future(kv.watch(keys))
    try:
        watcher = await asyncio.shield(opening)
    except asyncio.CancelledError:
        await asyncio.wait([opening])
        if opening.exception() is None:
            await opening.result().stop()
        raise
    try:
        yield watcher
    finally:
        await watcher.stop()
