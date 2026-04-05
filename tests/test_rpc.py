"""RPC pattern tests"""

import pytest
import asyncio

from bus import EventBus
from core.models import DeliveryMode
from core.exceptions import TimeoutError


@pytest.mark.asyncio
async def test_rpc_basic(event_bus):
    """Test basic RPC functionality"""
    
    @event_bus.on("rpc.test")
    async def handler(message):
        return {"result": message.payload["value"] * 2}
    
    async with event_bus:
        await event_bus.subscribe("rpc_consumer", ["rpc.test"])
        await asyncio.sleep(0.1)
        
        result = await event_bus.emit(
            "rpc.test",
            {"value": 21},
            mode=DeliveryMode.RPC,
            timeout=2.0
        )
        
        assert result["result"] == 42


@pytest.mark.asyncio
async def test_rpc_complex_response(event_bus):
    """Test RPC with complex response"""
    
    @event_bus.on("rpc.complex")
    async def handler(message):
        return {
            "status": "success",
            "data": message.payload,
            "processed": True,
            "code": 200
        }
    
    async with event_bus:
        await event_bus.subscribe("rpc_consumer", ["rpc.complex"])
        await asyncio.sleep(0.1)
        
        result = await event_bus.emit(
            "rpc.complex",
            {"user": "alice", "action": "login"},
            mode=DeliveryMode.RPC,
            timeout=2.0
        )
        
        assert result["status"] == "success"
        assert result["processed"] is True
        assert result["code"] == 200
        assert result["data"]["user"] == "alice"


@pytest.mark.asyncio
async def test_rpc_timeout():
    """Test RPC timeout"""
    bus = EventBus()
    
    @bus.on("rpc.slow")
    async def slow_handler(message):
        await asyncio.sleep(2.0)  # Увеличили до 2 секунды
        return {"done": True}
    
    async with bus:
        await bus.subscribe("rpc_consumer", ["rpc.slow"])
        await asyncio.sleep(0.2)  # Даем время на подписку
        
        start_time = asyncio.get_event_loop().time()
        
        with pytest.raises(TimeoutError) as exc_info:
            await bus.emit(
                "rpc.slow",
                {"data": "test"},
                mode=DeliveryMode.RPC,
                timeout=0.1  # Очень маленький таймаут
            )
        
        elapsed = asyncio.get_event_loop().time() - start_time
        # Проверяем что таймаут сработал быстро
        assert elapsed < 0.5


@pytest.mark.asyncio
async def test_rpc_concurrent(event_bus):
    """Test concurrent RPC calls"""
    
    @event_bus.on("rpc.concurrent")
    async def handler(message):
        await asyncio.sleep(0.1)
        return {"id": message.payload["id"]}
    
    async with event_bus:
        await event_bus.subscribe("rpc_consumer", ["rpc.concurrent"])
        await asyncio.sleep(0.1)
        
        # Make multiple concurrent RPC calls
        tasks = [
            event_bus.emit(
                "rpc.concurrent",
                {"id": i},
                mode=DeliveryMode.RPC,
                timeout=2.0
            )
            for i in range(5)
        ]
        
        results = await asyncio.gather(*tasks)
        
        assert len(results) == 5
        for i, result in enumerate(results):
            assert result["id"] == i


@pytest.mark.asyncio
async def test_rpc_with_error():
    """Test RPC with handler error"""
    bus = EventBus()
    
    @bus.on("rpc.error")
    async def error_handler(message):
        raise ValueError("Handler failed")
    
    async with bus:
        await bus.subscribe("rpc_consumer", ["rpc.error"])
        await asyncio.sleep(0.2)
        
        # Ожидаем что ошибка пробросится
        with pytest.raises(ValueError, match="Handler failed"):
            await bus.emit(
                "rpc.error",
                {"data": "test"},
                mode=DeliveryMode.RPC,
                timeout=2.0
            )

@pytest.mark.asyncio
async def test_rpc_multiple_handlers(event_bus):
    """Test RPC with multiple handlers - only first response used"""
    results = []
    
    @event_bus.on("rpc.multi")
    async def handler1(message):
        await asyncio.sleep(0.05)
        results.append(1)
        return {"from": "handler1"}
    
    @event_bus.on("rpc.multi")
    async def handler2(message):
        results.append(2)
        return {"from": "handler2"}
    
    async with event_bus:
        await event_bus.subscribe("rpc_consumer", ["rpc.multi"])
        await asyncio.sleep(0.1)
        
        result = await event_bus.emit(
            "rpc.multi",
            {"data": "test"},
            mode=DeliveryMode.RPC,
            timeout=2.0
        )
        
        # Both handlers should be called
        assert len(results) == 2
        # But only one response is returned (the faster one)
        assert result in [{"from": "handler1"}, {"from": "handler2"}]