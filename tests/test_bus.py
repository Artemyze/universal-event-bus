"""Basic tests for event bus"""

import pytest
import asyncio
from bus import EventBus
from tests.conftest import CollectingHandler


@pytest.mark.asyncio
async def test_event_bus_creation():
    """Test event bus creation"""
    bus = EventBus()
    assert bus is not None
    assert bus._handlers == {}
    assert bus._filters == []
    assert bus._plugins == []
    assert not bus._is_running


@pytest.mark.asyncio
async def test_start_stop(event_bus):
    """Test starting and stopping the bus"""
    assert not event_bus._is_running
    
    await event_bus.start()
    assert event_bus._is_running
    
    await event_bus.stop()
    assert not event_bus._is_running


@pytest.mark.asyncio
async def test_context_manager(event_bus):
    """Test async context manager"""
    async with event_bus:
        assert event_bus._is_running
    
    assert not event_bus._is_running


@pytest.mark.asyncio
async def test_register_handler(event_bus, collecting_handler):
    """Test handler registration"""
    event_bus.register_handler("test.topic", collecting_handler)
    
    assert "test.topic" in event_bus._handlers
    assert len(event_bus._handlers["test.topic"]) == 1
    assert event_bus._handlers["test.topic"][0] == collecting_handler


@pytest.mark.asyncio
async def test_on_decorator(event_bus):
    """Test @on decorator"""
    results = []
    
    @event_bus.on("decorated.topic")
    async def handler(message):
        results.append(message.payload)
        return {"status": "ok"}
    
    assert "decorated.topic" in event_bus._handlers
    assert len(event_bus._handlers["decorated.topic"]) == 1


@pytest.mark.asyncio
async def test_pub_sub(event_bus, collecting_handler):
    """Test pub/sub pattern"""
    event_bus.register_handler("test.topic", collecting_handler)
    
    async with event_bus:
        await event_bus.subscribe("test_consumer", ["test.topic"])
        await asyncio.sleep(0.1)  # Give time for consumer to start
        
        await event_bus.emit("test.topic", {"message": "hello"})
        await asyncio.sleep(0.1)
        
        assert len(collecting_handler.received_messages) == 1
        assert collecting_handler.received_messages[0].payload["message"] == "hello"


@pytest.mark.asyncio
async def test_multiple_handlers(event_bus):
    """Test multiple handlers for same topic"""
    handler1_results = []
    handler2_results = []
    
    @event_bus.on("multi.topic")
    async def handler1(message):
        handler1_results.append(message.payload)
        return {"handler": 1}
    
    @event_bus.on("multi.topic")
    async def handler2(message):
        handler2_results.append(message.payload)
        return {"handler": 2}
    
    async with event_bus:
        await event_bus.subscribe("multi_consumer", ["multi.topic"])
        await asyncio.sleep(0.1)
        
        await event_bus.emit("multi.topic", {"data": "test"})
        await asyncio.sleep(0.1)
        
        assert len(handler1_results) == 1
        assert len(handler2_results) == 1
        assert handler1_results[0]["data"] == "test"
        assert handler2_results[0]["data"] == "test"


@pytest.mark.asyncio
async def test_multiple_subscribers(event_bus):
    """Test multiple subscribers to same topic"""
    results = []
    
    @event_bus.on("shared.topic")
    async def handler(message):
        results.append(message.payload)
    
    async with event_bus:
        # Два разных consumer'а подписываются на один топик
        await event_bus.subscribe("consumer1", ["shared.topic"])
        await event_bus.subscribe("consumer2", ["shared.topic"])
        await asyncio.sleep(0.1)
        
        await event_bus.emit("shared.topic", {"data": "broadcast"})
        await asyncio.sleep(0.2)
        
        # Оба consumer'а должны получить сообщение, но обработчик один
        # Поэтому results должен содержать 2 сообщения (по одному от каждого consumer)
        assert len(results) == 2


@pytest.mark.asyncio
async def test_different_topics(event_bus, collecting_handler):
    """Test handlers for different topics"""
    event_bus.register_handler("topic1", collecting_handler)
    
    async with event_bus:
        await event_bus.subscribe("consumer", ["topic1", "topic2"])
        await asyncio.sleep(0.1)
        
        await event_bus.emit("topic1", {"data": "first"})
        await event_bus.emit("topic2", {"data": "second"})
        await asyncio.sleep(0.1)
        
        # Only topic1 has handler
        assert len(collecting_handler.received_messages) == 1
        assert collecting_handler.received_messages[0].payload["data"] == "first"