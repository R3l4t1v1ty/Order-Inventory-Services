
class PoisonMessageError(Exception):
    """Non-retriable error, goes to dead-letter"""
