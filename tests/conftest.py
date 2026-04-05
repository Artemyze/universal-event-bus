"""Pytest fixtures for event bus tests"""

from bus import EventBus
from core.models import DeliveryMode, Message
from factory import EventBusFactory
from handlers.base import MessageHandler
import pytest
import asyncio
from typing import Dict, List, Any



@pytest.fixture
def event_bus():
    """Create a fresh event bus for each test"""
    bus = EventBus()
    return bus


@pytest.fixture
def event_bus_with_logging():
    """Create event bus with logging plugin"""
    return EventBusFactory.create_production()


@pytest.fixture
def sample_message():
    """Create a sample message"""
    return Message(
        topic="test.topic",
        payload={"data": "test_value"},
        mode=DeliveryMode.PUB_SUB
    )


class CollectingHandler(MessageHandler):
    """Handler that collects results for testing"""
    
    def __init__(self, name: str = "collector"):
        super().__init__(name)
        self.received_messages: List[Message] = []
        self.results: List[Any] = []
    
    async def handle(self, message: Message) -> Any:
        self.received_messages.append(message)
        result = {"processed": True, "payload": message.payload}
        self.results.append(result)
        return result


@pytest.fixture
def collecting_handler():
    """Create a collecting handler for testing"""
    return CollectingHandler()


class ErrorHandler(MessageHandler):
    """Handler that raises an error"""
    
    async def handle(self, message: Message) -> Any:
        raise ValueError("Test error")


@pytest.fixture
def error_handler():
    """Create an error handler"""
    return ErrorHandler("error_handler")


@pytest.fixture
def async_sleep_handler():
    """Handler that simulates async work"""
    class SleepHandler(MessageHandler):
        async def handle(self, message: Message) -> Any:
            await asyncio.sleep(0.1)
            return {"slept": True, "payload": message.payload}
    
    return SleepHandler("sleep_handler")