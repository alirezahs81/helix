"""Serve the Bank Account example API locally (uvicorn entry point)."""

from __future__ import annotations

import asyncio

import uvicorn

from bank_account.app import build_bank_app
from helix.config import Settings


async def main() -> None:
    """Build the bank app and serve it."""
    app = await build_bank_app(Settings())
    config = uvicorn.Config(app, host="0.0.0.0", port=8000, log_level="info")
    server = uvicorn.Server(config)
    await server.serve()


if __name__ == "__main__":
    asyncio.run(main())
