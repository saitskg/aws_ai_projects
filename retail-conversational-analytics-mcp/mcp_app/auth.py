"""Cognito authentication with FastMCP's OAuth bridge for remote MCP clients."""

from fastmcp.server.auth.oidc_proxy import OIDCProxy
from fastmcp.server.auth.providers.jwt import JWTVerifier


class CognitoVerifier(JWTVerifier):
    def __init__(self, issuer, client_id, **kwargs):
        self.expected_client_id = client_id
        super().__init__(issuer=issuer, algorithm="RS256", required_scopes=["openid"], **kwargs)

    async def verify_token(self, token):
        verified = await super().verify_token(token)
        # Cognito access tokens identify the app with client_id; ID tokens use aud and must
        # never be accepted as API access tokens. Signature, issuer and expiry are checked first.
        if not verified:
            return None
        claims = verified.claims
        if (
            claims.get("token_use") != "access"
            or claims.get("client_id") != self.expected_client_id
        ):
            return None
        if not claims.get("sub") or not verified.expires_at:
            return None
        return verified


def build_auth(settings):
    verifier = CognitoVerifier(
        settings.cognito_issuer,
        settings.cognito_client_id,
        jwks_uri=f"{settings.cognito_issuer}/.well-known/jwks.json",
    )
    # The bridge handles client registration, PKCE, consent and token refresh. It keeps encrypted
    # OAuth state in FASTMCP_HOME, which is persisted as a private volume in compose.yaml.
    # public_url is the CloudFront HTTPS origin; the EC2 HTTP address is never an issuer
    # or callback URL. The Cognito app client must allow public_url + /auth/callback.
    return OIDCProxy(
        config_url=f"{settings.cognito_issuer}/.well-known/openid-configuration",
        client_id=settings.cognito_client_id,
        client_secret=settings.cognito_client_secret,
        token_verifier=verifier,
        base_url=settings.public_url,
        jwt_signing_key=settings.oauth_signing_key,
        require_authorization_consent=True,
    )
