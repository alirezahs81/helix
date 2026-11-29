"""Error handling: Helix errors and request validation errors become RFC 7807."""

from __future__ import annotations

from typing import Any

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from helix.domain.exceptions import HelixError
from helix.observability.logging import get_logger

logger = get_logger(__name__)

PROBLEM_CONTENT_TYPE = "application/problem+json"


def problem_response(details: dict[str, Any], instance: str | None = None) -> JSONResponse:
    """Build a problem+json response from problem details.

    Args:
        details: Problem detail members.
        instance: Request path used as the problem ``instance``.

    Returns:
        A JSONResponse with the problem content type.
    """
    if instance:
        details.setdefault("instance", instance)
    return JSONResponse(details, status_code=details["status"], media_type=PROBLEM_CONTENT_TYPE)


def register_exception_handlers(app: FastAPI) -> None:
    """Install Helix exception handlers on an application.

    Args:
        app: The FastAPI application.
    """

    @app.exception_handler(HelixError)
    async def helix_error_handler(request: Request, exc: HelixError) -> JSONResponse:
        """Render any HelixError as RFC 7807 problem details.

        Args:
            request: The failed request.
            exc: The raised Helix error.

        Returns:
            A problem+json response.
        """
        logger.info(
            "request failed",
            path=request.url.path,
            error=exc.message,
            status=exc.status,
        )
        return problem_response(exc.to_problem_details(), instance=request.url.path)

    @app.exception_handler(RequestValidationError)
    async def validation_error_handler(
        request: Request, exc: RequestValidationError
    ) -> JSONResponse:
        """Render request validation failures as RFC 7807 problem details.

        Args:
            request: The failed request.
            exc: The validation error.

        Returns:
            A problem+json response with field errors.
        """
        return problem_response(
            {
                "type": "https://helix.dev/errors/validation",
                "title": "Request validation failed",
                "status": 422,
                "detail": "One or more fields failed validation",
                "errors": [
                    {
                        "field": ".".join(str(p) for p in err.get("loc", []) if p != "body"),
                        "message": err.get("msg"),
                    }
                    for err in exc.errors()
                ],
            },
            instance=request.url.path,
        )
