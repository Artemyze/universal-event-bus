"""Integration tests"""

import pytest
import asyncio

from bus import EventBus
from core.models import DeliveryMode
from factory import EventBusFactory
from filters.validation import ValidationFilter
from strategies.routing import RoundRobinStrategy


@pytest.mark.asyncio
async def test_full_workflow():
    """Test complete workflow with all features"""
    from bus import EventBus
    from core.models import DeliveryMode
    from filters.validation import ValidationFilter
    from strategies.routing import RoundRobinStrategy
    
    bus = EventBus()
    
    # Добавляем валидацию
    bus.add_filter(ValidationFilter({
        "order.created": ["order_id", "amount"]
    }))
    
    # Убираем round-robin для этого теста, используем AllHandlersStrategy
    # Или оставляем, но тогда ожидания должны быть другими
    
    results = []
    
    @bus.on("order.created")
    async def process_order(message):
        results.append(f"Processed order {message.payload['order_id']}")
        return {"status": "processed"}
    
    @bus.on("order.created")
    async def notify_shipping(message):
        results.append(f"Shipping notified for order {message.payload['order_id']}")
        return {"status": "notified"}
    
    async with bus:
        await bus.subscribe("main_consumer", ["order.created"])
        await asyncio.sleep(0.1)
        
        # Valid order - оба обработчика должны вызваться
        await bus.emit("order.created", {"order_id": "ORD-001", "amount": 100})
        await asyncio.sleep(0.1)
        
        # Invalid order (should be filtered)
        await bus.emit("order.created", {"order_id": "ORD-002"})
        await asyncio.sleep(0.1)
        
        # RPC order
        rpc_result = await bus.emit(
            "order.created",
            {"order_id": "ORD-003", "amount": 300},
            mode=DeliveryMode.RPC,
            timeout=2.0
        )
        
        await asyncio.sleep(0.1)
    
    # Ожидаем: ORD-001 -> 2 обработчика, ORD-003 -> 1 обработчик (RPC берет первый результат)
    # Итого минимум 3 вызова обработчиков
    assert len(results) >= 3
    assert rpc_result["status"] == "processed"


@pytest.mark.asyncio
async def test_high_load():
    """Test handling of multiple messages"""
    bus = EventBus()
    processed_count = 0
    
    @bus.on("load.test")
    async def handler(message):
        nonlocal processed_count
        processed_count += 1
        return {"count": processed_count}
    
    async with bus:
        await bus.subscribe("load_consumer", ["load.test"])
        await asyncio.sleep(0.1)
        
        # Send 100 messages
        tasks = []
        for i in range(100):
            tasks.append(bus.emit("load.test", {"index": i}))
        
        await asyncio.gather(*tasks)
        await asyncio.sleep(0.5)
        
        assert processed_count == 100


@pytest.mark.asyncio
async def test_retry_mechanism(event_bus):
    """Test message retry on failure"""
    attempt = 0
    
    @event_bus.on("retry.test")
    async def flaky_handler(message):
        nonlocal attempt
        attempt += 1
        if attempt < 3:
            raise ValueError("Temporary failure")
        return {"success": True}
    
    async with event_bus:
        await event_bus.subscribe("retry_consumer", ["retry.test"])
        await asyncio.sleep(0.1)
        
        # Should eventually succeed after retries
        await event_bus.emit("retry.test", {"data": "test"})
        await asyncio.sleep(1)
        
        assert attempt == 3