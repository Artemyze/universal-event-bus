"""Plugin tests"""

import asyncio

import pytest

from core.interfaces import IPlugin
from core.models import Message


class RecordingPlugin(IPlugin):
    """Plugin that records calls for testing"""
    
    def __init__(self):
        self.sent_messages = []
        self.received_messages = []
        self.errors = []
    
    async def on_message_sent(self, message: Message) -> None:
        self.sent_messages.append(message)
    
    async def on_message_received(self, message: Message, handler_name: str) -> None:
        self.received_messages.append((message, handler_name))
    
    async def on_error(self, message: Message, error: Exception) -> None:
        self.errors.append((message, error))


@pytest.mark.asyncio
async def test_plugin_on_message_sent(event_bus):
    """Test plugin on_message_sent hook"""
    plugin = RecordingPlugin()
    event_bus.add_plugin(plugin)
    
    @event_bus.on("plugin.test")
    async def handler(msg):
        return {"ok": True}
    
    async with event_bus:
        await event_bus.subscribe("test_consumer", ["plugin.test"])
        await asyncio.sleep(0.1)
        
        await event_bus.emit("plugin.test", {"data": "test"})
        await asyncio.sleep(0.1)
        
        assert len(plugin.sent_messages) == 1
        assert plugin.sent_messages[0].topic == "plugin.test"


@pytest.mark.asyncio
async def test_plugin_on_message_received(event_bus):
    """Test plugin on_message_received hook"""
    plugin = RecordingPlugin()
    event_bus.add_plugin(plugin)
    
    @event_bus.on("plugin.test")
    async def handler(msg):
        return {"ok": True}
    
    async with event_bus:
        await event_bus.subscribe("test_consumer", ["plugin.test"])
        await asyncio.sleep(0.1)
        
        await event_bus.emit("plugin.test", {"data": "test"})
        await asyncio.sleep(0.1)
        
        assert len(plugin.received_messages) == 1
        assert plugin.received_messages[0][0].topic == "plugin.test"
        assert plugin.received_messages[0][1] == "handler"


@pytest.mark.asyncio
async def test_plugin_on_error(event_bus):
    """Test plugin on_error hook"""
    plugin = RecordingPlugin()
    event_bus.add_plugin(plugin)
    
    call_count = 0
    
    @event_bus.on("plugin.error")
    async def error_handler(msg):
        nonlocal call_count
        call_count += 1
        raise ValueError("Test error")
    
    async with event_bus:
        await event_bus.subscribe("test_consumer", ["plugin.error"])
        await asyncio.sleep(0.1)
        
        # Отключаем retry для этого теста, создавая сообщение с max_retries=0
        from core.models import Message, MessageMetadata
        
        # Отправляем через прямой вызов с метаданными
        msg = Message(
            topic="plugin.error",
            payload={"data": "test"},
            metadata=MessageMetadata(max_retries=0)  # Без retry
        )
        
        await event_bus._broker.produce("plugin.error", msg)
        await asyncio.sleep(0.2)
        
        # Должна быть хотя бы одна ошибка
        assert len(plugin.errors) >= 1
        assert plugin.errors[0][0].topic == "plugin.error"
        assert isinstance(plugin.errors[0][1], ValueError)