"""Read deployment settings once; credentials never appear in source code or tool responses."""

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    region: str
    bucket: str
    cube_url: str
    cube_secret: str
    typesafe_key: str
    jev_model: str
    guardrail_id: str
    guardrail_version: str
    public_url: str
    cognito_issuer: str
    cognito_client_id: str
    cognito_client_secret: str
    oauth_signing_key: str
    access_file: str
    route_threshold: float = 0.55

    @classmethod
    def from_env(cls):
        # A missing required setting stops startup rather than silently disabling a protection.
        def required(name):
            value = os.environ.get(name, "").strip()
            if not value or value.startswith("REPLACE_"):
                raise ValueError(f"Configure {name} before starting the application")
            return value

        settings = cls(
            region=required("AWS_REGION"),
            bucket=required("DATA_BUCKET"),
            cube_url=os.environ.get("CUBE_URL", "http://cube:4000"),
            cube_secret=required("CUBEJS_API_SECRET"),
            typesafe_key=required("TYPESAFE_API_KEY"),
            jev_model=os.environ.get("JEV_MODEL", "jev-1.13.0"),
            guardrail_id=required("BEDROCK_GUARDRAIL_ID"),
            guardrail_version=required("BEDROCK_GUARDRAIL_VERSION"),
            public_url=required("MCP_PUBLIC_URL").rstrip("/"),
            cognito_issuer=required("COGNITO_ISSUER").rstrip("/"),
            cognito_client_id=required("COGNITO_CLIENT_ID"),
            cognito_client_secret=required("COGNITO_CLIENT_SECRET"),
            oauth_signing_key=required("OAUTH_SIGNING_KEY"),
            access_file=os.environ.get("ACCESS_FILE", "/app/access.json"),
            route_threshold=float(os.environ.get("JEV_CONFIDENCE_THRESHOLD", "0.55")),
        )
        if not settings.public_url.startswith("https://"):
            raise ValueError("MCP_PUBLIC_URL must be a public HTTPS origin")
        if not settings.guardrail_version.isdigit() or int(settings.guardrail_version) < 1:
            raise ValueError("Use a published Bedrock guardrail version, not DRAFT")
        if min(len(settings.cube_secret), len(settings.oauth_signing_key)) < 32:
            raise ValueError("Use independently generated secrets of at least 32 characters")
        if not 0 <= settings.route_threshold <= 1:
            raise ValueError("JEV_CONFIDENCE_THRESHOLD must be between 0 and 1")
        return settings
