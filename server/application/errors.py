class InvalidCredentials(Exception):
    """The supplied identity could not be verified."""


class AccessDenied(Exception):
    """The verified identity cannot access this resource."""


class InvalidInput(Exception):
    """A request violates a business rule."""


class ServiceUnavailable(Exception):
    """An external operation could not be confirmed."""
