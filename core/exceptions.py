"""Custom exceptions for event bus"""

class EventBusError(Exception):
    """Base exception for event bus"""
    pass

class TimeoutError(EventBusError):
    """Operation timeout"""
    pass

class HandlerNotFoundError(EventBusError):
    """No handler found for message"""
    pass

class InvalidMessageError(EventBusError):
    """Invalid message format"""
    pass

class SubscriptionError(EventBusError):
    """Subscription related error"""
    pass

class BrokerError(EventBusError):
    """Broker operation error"""
    pass