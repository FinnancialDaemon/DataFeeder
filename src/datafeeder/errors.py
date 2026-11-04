"""Errors of the data feeder. The message is always safe to show to the user (never a secret)."""


class DataFeederError(Exception):
    """Base class: a condition the feeder knows how to report."""


class ConfigError(DataFeederError):
    """Bad or missing configuration, or an unsafe environment."""


class AuthError(DataFeederError):
    """Token problem; the message is safe to show (never contains a secret)."""


class FeedError(DataFeederError):
    """A provider could not be fetched or parsed."""
