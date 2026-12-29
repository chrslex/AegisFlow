class EvaluationError(Exception):
    """Base error. `retryable=False` sends the message straight to the DLQ."""

    retryable: bool = True


class NonRetryableError(EvaluationError):
    retryable = False


class UnsupportedCurrencyError(NonRetryableError):
    pass
