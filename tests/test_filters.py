"""Filter tests"""

import asyncio

import pytest

from core.models import Message
from filters.validation import ValidationFilter


@pytest.mark.asyncio
async def test_validation_filter():
    """Test validation filter"""
    schema = {
        "user.created": ["email", "name"]
    }
    
    filter_obj = ValidationFilter(schema)
    
    # Valid message
    valid_msg = Message("user.created", {"email": "test@example.com", "name": "Test"})
    result = await filter_obj.apply(valid_msg)
    assert result is not None
    
    # Invalid message (missing email)
    invalid_msg = Message("user.created", {"name": "Test"})
    result = await filter_obj.apply(invalid_msg)
    assert result is None


@pytest.mark.asyncio
async def test_filter_integration(event_bus, collecting_handler):
    """Test filter integration with event bus"""
    schema = {"filter.test": ["required_field"]}
    event_bus.add_filter(ValidationFilter(schema))
    event_bus.register_handler("filter.test", collecting_handler)
    
    async with event_bus:
        await event_bus.subscribe("test_consumer", ["filter.test"])
        await asyncio.sleep(0.1)
        
        # Valid message
        await event_bus.emit("filter.test", {"required_field": "value", "extra": "data"})
        await asyncio.sleep(0.1)
        
        # Invalid message (should be filtered)
        await event_bus.emit("filter.test", {"extra": "data"})
        await asyncio.sleep(0.1)
        
        # Only valid message should be processed
        assert len(collecting_handler.received_messages) == 1


@pytest.mark.asyncio
async def test_multiple_filters(event_bus):
    """Test multiple filters in chain"""
    results = []
    
    class AppendFilter:
        async def apply(self, message):
            results.append("filter1")
            return message
    
    class AnotherFilter:
        async def apply(self, message):
            results.append("filter2")
            return message
    
    event_bus.add_filter(AppendFilter())
    event_bus.add_filter(AnotherFilter())
    
    @event_bus.on("filter.test")
    async def handler(msg):
        results.append("handler")
        return {"ok": True}
    
    async with event_bus:
        await event_bus.subscribe("test_consumer", ["filter.test"])
        await asyncio.sleep(0.1)
        
        await event_bus.emit("filter.test", {"data": "test"})
        await asyncio.sleep(0.1)
        
        # Filters should be applied in order, then handler
        assert results == ["filter1", "filter2", "handler"]