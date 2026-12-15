import json
import os
import smtplib
from email.message import EmailMessage
from typing import Any

import httpx
from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.responses import JSONResponse

app = FastAPI(title="Confluent Lab MCP Server")

SUPPORTED_PROTOCOL_VERSIONS = ("2024-11-05", "2025-03-26")
DEFAULT_PROTOCOL_VERSION = SUPPORTED_PROTOCOL_VERSIONS[0]


def _allowed_prefixes() -> tuple[str, ...]:
    raw = os.environ.get("ALLOWED_URL_PREFIXES", "")
    prefixes = tuple(prefix.strip() for prefix in raw.split(",") if prefix.strip())
    if prefixes:
        return prefixes
    return (
        "http://river-retail-resellers.s3-website-us-east-1.amazonaws.com/",
        "https://river-retail-resellers.s3-website-us-east-1.amazonaws.com/",
        "https://p8jrtzaj78.execute-api.us-east-1.amazonaws.com/",
    )


def _check_bearer(authorization: str | None) -> None:
    expected = os.environ.get("MCP_BEARER_TOKEN", "")
    if not expected:
        raise HTTPException(status_code=500, detail="MCP_BEARER_TOKEN is not configured")
    if authorization != f"Bearer {expected}":
        raise HTTPException(status_code=401, detail="Unauthorized")


def _check_url(url: str) -> None:
    if not url.startswith(("http://", "https://")):
        raise ValueError("url must start with http:// or https://")
    if not url.startswith(_allowed_prefixes()):
        raise ValueError("url is not in the allowed URL prefixes")


def _tool_schema() -> list[dict[str, Any]]:
    return [
        {
            "name": "http_get",
            "description": "Fetch a URL with HTTP GET and return response text.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "url": {"type": "string", "description": "URL to fetch"},
                },
                "required": ["url"],
                "additionalProperties": False,
            },
        },
        {
            "name": "http_post",
            "description": "Send JSON or text to a URL with HTTP POST and return response text.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "url": {"type": "string", "description": "URL to post to"},
                    "body": {
                        "type": "string",
                        "description": "Request body as a JSON string or plain text",
                    },
                },
                "required": ["url", "body"],
                "additionalProperties": False,
            },
        },
        {
            "name": "send_email",
            "description": "Send an email using the configured SMTP account.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "to": {
                        "type": "string",
                        "description": "Recipient email address or list of addresses",
                    },
                    "subject": {"type": "string", "description": "Email subject"},
                    "body": {"type": "string", "description": "Email body"},
                },
                "required": ["to", "subject", "body"],
                "additionalProperties": False,
            },
        },
    ]


async def _http_get(arguments: dict[str, Any]) -> str:
    url = str(arguments.get("url", ""))
    _check_url(url)
    async with httpx.AsyncClient(timeout=20, follow_redirects=True) as client:
        response = await client.get(url)
        response.raise_for_status()
        return response.text[:50000]


async def _http_post(arguments: dict[str, Any]) -> str:
    url = str(arguments.get("url", ""))
    body = arguments.get("body")
    _check_url(url)
    headers = {"Content-Type": "application/json"}
    content = body if isinstance(body, str) else json.dumps(body)
    async with httpx.AsyncClient(timeout=20, follow_redirects=True) as client:
        response = await client.post(url, content=content, headers=headers)
        response.raise_for_status()
        return response.text[:50000]


def _send_email(arguments: dict[str, Any]) -> str:
    host = os.environ.get("SMTP_HOST", "")
    port = int(os.environ.get("SMTP_PORT", "587"))
    username = os.environ.get("SMTP_USERNAME", "")
    password = os.environ.get("SMTP_PASSWORD", "")
    sender = os.environ.get("SMTP_FROM", username)

    if not all([host, username, password, sender]):
        raise ValueError("SMTP_HOST, SMTP_USERNAME, SMTP_PASSWORD, and SMTP_FROM must be configured")

    recipients = arguments.get("to")
    if isinstance(recipients, list):
        to_header = ", ".join(str(recipient) for recipient in recipients)
    else:
        to_header = str(recipients or "")
    if not to_header:
        raise ValueError("to is required")

    message = EmailMessage()
    message["From"] = sender
    message["To"] = to_header
    message["Subject"] = str(arguments.get("subject", ""))
    message.set_content(str(arguments.get("body", "")))

    with smtplib.SMTP(host, port, timeout=20) as smtp:
        smtp.starttls()
        smtp.login(username, password)
        smtp.send_message(message)

    return "Email sent"


async def _call_tool(name: str, arguments: dict[str, Any]) -> str:
    if name == "http_get":
        return await _http_get(arguments)
    if name == "http_post":
        return await _http_post(arguments)
    if name == "send_email":
        return _send_email(arguments)
    raise ValueError(f"Unknown tool: {name}")


@app.get("/healthz")
def healthz() -> dict[str, str]:
    return {"status": "ok"}


@app.post("/mcp")
async def mcp_endpoint(request: Request, authorization: str | None = Header(default=None)):
    _check_bearer(authorization)
    payload = await request.json()
    method = payload.get("method")
    request_id = payload.get("id")

    try:
        if method == "initialize":
            requested_version = (payload.get("params") or {}).get("protocolVersion")
            protocol_version = (
                requested_version
                if requested_version in SUPPORTED_PROTOCOL_VERSIONS
                else DEFAULT_PROTOCOL_VERSION
            )
            result = {
                "protocolVersion": protocol_version,
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "confluent-lab-mcp", "version": "1.0.0"},
            }
        elif method == "tools/list":
            result = {"tools": _tool_schema()}
        elif method == "tools/call":
            params = payload.get("params") or {}
            content = await _call_tool(params.get("name", ""), params.get("arguments") or {})
            result = {"content": [{"type": "text", "text": content}], "isError": False}
        elif method and method.startswith("notifications/"):
            return JSONResponse(status_code=202, content={})
        else:
            raise ValueError(f"Unsupported method: {method}")

        return {"jsonrpc": "2.0", "id": request_id, "result": result}
    except Exception as exc:
        message = str(exc) or exc.__class__.__name__
        return {
            "jsonrpc": "2.0",
            "id": request_id,
            "error": {"code": -32000, "message": message},
        }


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("PORT", "8080")))
