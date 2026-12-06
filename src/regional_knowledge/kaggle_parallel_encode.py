"""Bounded BGE compute; the caller keeps all database ownership."""
import asyncio

from .bge_contract import validate_vector


async def encode_missing(inputs, encoders):
    """Each ready encoder pulls one input at a time; return in input order.

    Callers supply only missing inputs and their owned local/remote encoders.
    TaskGroup drains all calls on failure or cancellation before returning.
    No retry, SQL, persistent queue or model loading belongs to this function.
    """
    if not encoders:
        raise ValueError('at least one owned encoder required')
    work = iter(enumerate(inputs))
    results = [None] * len(inputs)

    async def consume(encode):
        for index, (key, text) in work:
            results[index] = (key, validate_vector(await encode(text)))

    async with asyncio.TaskGroup() as tasks:
        for encode in encoders:
            tasks.create_task(consume(encode))
    return dict(results)
