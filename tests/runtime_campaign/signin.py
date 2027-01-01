"""The sign-in of a campaign that runs longer than one access token.

The Databricks CLI writes the expiry of a token with its UTC offset. The SDK (0.180.0) drops the
offset and takes the rest as local time. That works by chance as long as both use the same time
zone. The campaign needs TZ=UTC0, which the CLI ignores on Windows: in Tashkent the SDK believed
in 360 minutes instead of 60, never renewed the token, and was refused after one hour (campaign
996c5c24, step 9). Everything else in the SDK handles an expiry with an offset correctly.
Databricks Connect uses the same class for every single call.
"""
from datetime import datetime, timezone

from tests.runtime_campaign.driver import CampaignRefused

TOLERANCE_SECONDS = 600  # a wrong clock is allowed; time zones differ by 15 minutes or more


def parse_expiry(value):
    """An offset or a Z is kept. A time without one stays local, as the SDK means it."""
    return datetime.fromisoformat(value.strip())


def keep_offsets():
    """Replace the one function that drops the offset. Refuses when the SDK no longer has it."""
    from databricks.sdk import credentials_provider
    source = getattr(credentials_provider, "CliTokenSource", None)
    if not callable(getattr(source, "_parse_expiry", None)):
        raise CampaignRefused("this version of the Databricks SDK reads the token expiry in another way; check signin.py")
    source._parse_expiry = staticmethod(parse_expiry)


def check(config):
    """Refuse to start when the client would not notice that its token has expired.

    The token itself says when it ends (claim ``exp``, seconds since 1970). That does not depend
    on any time zone. Other ways to sign in have no expiry that could be misread here.
    """
    if config.auth_type != "databricks-cli":
        return None
    token = config.oauth_token()
    try:
        believed = token.expiry.timestamp()
        ends = float(token.jwt_claims()["exp"])
    except (AttributeError, KeyError, TypeError, ValueError):
        raise CampaignRefused("the expiry of the sign-in token cannot be checked") from None
    if abs(believed - ends) > TOLERANCE_SECONDS:
        raise CampaignRefused(f"the client misreads the expiry of its sign-in token by {round((believed - ends) / 60)} minutes; "
                              "the time zone or the clock of this computer does not fit")
    return round((ends - datetime.now(timezone.utc).timestamp()) / 60)
