"""Expose a small read-only MCP surface; no arbitrary SQL or ingestion endpoints."""

import logging
import time
import uuid

import boto3
import httpx
from botocore.config import Config
from botocore.exceptions import ClientError
from fastmcp import FastMCP
from fastmcp.exceptions import ToolError
from fastmcp.server.dependencies import get_access_token
from starlette.responses import JSONResponse

from mcp_app.analytics import AnalysisRequest
from mcp_app.auth import build_auth
from mcp_app.config import Settings
from mcp_app.service import RetailService

LOG = logging.getLogger(__name__)


def create_server(settings, service=None, auth=None):
    if service is None:
        aws_config = Config(connect_timeout=5, read_timeout=15, retries={"max_attempts": 2})
        service = RetailService(
            settings,
            boto3.client("s3", region_name=settings.region, config=aws_config),
            boto3.client("bedrock-runtime", region_name=settings.region, config=aws_config),
            httpx.Client(),
        )
    mcp = FastMCP(
        "Retail Conversation",
        auth=auth or build_auth(settings),
        instructions=(
            "Use get_analytics_catalog to inspect metrics, permissions and historical dates. "
            "Resolve follow-ups into explicit analyze_sales fields. "
            "If a period or metric is ambiguous, ask. "
            "Always report units, periods, filters and source_through. Explain recorded "
            "cancellations, never claim original-order refund attribution or causal explanations. "
            "Use only returned values; an empty result is not evidence of zero sales."
        ),
    )

    def subject():
        token = get_access_token()
        if token is None or not token.claims.get("sub"):
            raise ToolError("Authentication is required")
        return token.claims["sub"]

    def run(action):
        request_id, started = str(uuid.uuid4()), time.monotonic()
        try:
            return action()
        except (ValueError, PermissionError) as error:
            # Validation messages are deliberately written for callers and contain no secrets.
            raise ToolError(str(error)) from None
        except httpx.HTTPStatusError as error:
            LOG.error(
                "dependency_failed request_id=%s host=%s status=%s",
                request_id,
                error.request.url.host,
                error.response.status_code,
            )
            raise ToolError(
                "A dependent API rejected the request; check application logs."
            ) from None
        except ClientError as error:
            LOG.error(
                "aws_request_failed request_id=%s operation=%s code=%s",
                request_id,
                error.operation_name,
                error.response["Error"]["Code"],
            )
            raise ToolError(
                "An AWS operation failed; check application permissions and logs."
            ) from None
        except Exception as error:
            LOG.error("tool_failed error_type=%s", type(error).__name__)
            raise ToolError(
                "Analytics is temporarily unavailable. "
                "Check publication and service logs, then retry."
            ) from None
        finally:
            LOG.info(
                "tool_finished request_id=%s duration_ms=%s",
                request_id,
                round((time.monotonic() - started) * 1000),
            )

    metadata = {"securitySchemes": [{"type": "oauth2", "scopes": ["openid"]}]}
    annotations = {"readOnlyHint": True, "destructiveHint": False, "openWorldHint": False}

    @mcp.tool(annotations=annotations, meta=metadata)
    def get_analytics_catalog() -> dict:
        """List metrics, the authenticated user's countries and available business dates."""
        return run(lambda: service.catalog(subject()))

    @mcp.tool(annotations=annotations, meta=metadata)
    def analyze_sales(request: AnalysisRequest) -> dict:
        """Analyze aggregate retail metrics. Pass the question and explicit resolved fields.

        Jev chooses the workflow. For comparisons, supply both periods and group_by='total'.
        Definitions need a metric but no dates. Each call independently enforces country access.
        """
        return run(lambda: service.analyze(request, subject()))

    @mcp.custom_route("/health", methods=["GET"])
    async def health(request):
        # Liveness only. Authenticated calls check credentials, permissions and dependent APIs.
        return JSONResponse({"status": "running"})

    return mcp


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    # HTTP library INFO logs can contain OAuth URLs; keep them out of application logs.
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)
    # Only Caddy reaches this unpublished Docker port. Trust its forwarded HTTPS
    # scheme so redirects remain public HTTPS after CloudFront terminates TLS.
    create_server(Settings.from_env()).run(
        transport="http",
        host="0.0.0.0",
        port=8000,
        uvicorn_config={
            "proxy_headers": True,
            "forwarded_allow_ips": "*",
            # Request URLs can contain OAuth codes; retain the structured tool logs instead.
            "access_log": False,
        },
    )
