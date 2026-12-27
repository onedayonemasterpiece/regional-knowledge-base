import asyncio
from types import SimpleNamespace

import pytest

from regional_knowledge.kaggle_importer import _await_original_page_read
from regional_knowledge.original_intake import OriginalIntakeError


@pytest.mark.asyncio
async def test_cancelled_internal_read_future_becomes_resumeable_intake_error():
    future = asyncio.get_running_loop().create_future()
    future.cancel()

    with pytest.raises(OriginalIntakeError, match="original_native_receipt_unavailable"):
        await _await_original_page_read(SimpleNamespace(result=future))


@pytest.mark.asyncio
async def test_cancellation_of_book_pages_task_is_not_masked():
    future = asyncio.get_running_loop().create_future()
    ticket = SimpleNamespace(result=future)

    async def invoke():
        return await _await_original_page_read(ticket)

    task = asyncio.create_task(invoke())
    await asyncio.sleep(0)
    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task
