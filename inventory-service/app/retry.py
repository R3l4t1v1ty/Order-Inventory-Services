import random
from dataclasses import dataclass


@dataclass(frozen=True)
class RetryPolicy:
    """
    Retry policy class for Kafka Consumer
    """
    max_attempts: int = 3
    base_delay: float = 0.5
    factor: float = 1.5 # base factor
    max_delay: float = 10.0
    jitter: bool = True # asyncs retries

    def compute_delay(self, attempt: int) -> float:
        """
        Calculates delay for given attempt.
        """
        raw = self.base_delay * (self.factor ** (attempt - 1))
        capped = min(raw, self.max_delay)
        if self.jitter:
            return random.uniform(0, capped)
        return capped
