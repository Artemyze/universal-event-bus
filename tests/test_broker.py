"""Broker tests"""

import pytest
import asyncio

from broker.in_memory import InMemoryBroker
from core.models import DeliveryMode, Message



@pytest.mark.asyncio
async def test_broker_produce_consume():
    """Test basic produce and consume"""
    broker = InMemoryBroker()
    subscriber_id = "test_subscriber"
    
    await broker.subscribe("test.topic", subscriber_id)
    
    message = Message("test.topic", {"data": "hello"}, DeliveryMode.PUB_SUB)
    await broker.produce("test.topic", message)
    
    consumed = await broker.consume(subscriber_id, timeout=1.0)
    
    assert consumed is not None
    assert consumed.id == message.id
    assert consumed.payload["data"] == "hello"


@pytest.mark.asyncio
async def test_broker_pub_sub():
    """Test pub/sub routing"""
    broker = InMemoryBroker()
    
    await broker.subscribe("topic1", "sub1")
    await broker.subscribe("topic1", "sub2")
    
    message = Message("topic1", {"data": "broadcast"}, DeliveryMode.PUB_SUB)
    await broker.produce("topic1", message)
    
    msg1 = await broker.consume("sub1", timeout=1.0)
    msg2 = await broker.consume("sub2", timeout=1.0)
    
    assert msg1 is not None
    assert msg2 is not None
    assert msg1.id == message.id
    assert msg2.id == message.id


@pytest.mark.asyncio
async def test_broker_point_to_point():
    """Test point-to-point routing"""
    broker = InMemoryBroker()
    
    await broker.subscribe("task.queue", "worker1", group="workers")
    await broker.subscribe("task.queue", "worker2", group="workers")
    
    # Send multiple messages - they should be distributed
    for i in range(4):
        message = Message("task.queue", {"task_id": i}, DeliveryMode.POINT_TO_POINT)
        await broker.produce("task.queue", message)
    
    # Consume messages
    received_by_worker1 = 0
    received_by_worker2 = 0
    
    for _ in range(4):
        msg1 = await broker.consume("worker1", timeout=0.5)
        msg2 = await broker.consume("worker2", timeout=0.5)
        
        if msg1:
            received_by_worker1 += 1
        if msg2:
            received_by_worker2 += 1
    
    # Both workers should get some messages
    assert received_by_worker1 > 0
    assert received_by_worker2 > 0
    assert received_by_worker1 + received_by_worker2 == 4


@pytest.mark.asyncio
async def test_broker_commit():
    """Test message commit"""
    broker = InMemoryBroker()
    subscriber_id = "test_subscriber"
    
    await broker.subscribe("test.topic", subscriber_id)
    
    message = Message("test.topic", {"data": "test"}, DeliveryMode.PUB_SUB)
    await broker.produce("test.topic", message)
    
    # Consume message
    consumed = await broker.consume(subscriber_id, timeout=1.0)
    assert consumed is not None
    
    # Commit the message
    await broker.commit(subscriber_id, message.id)
    
    # Message should be removed from pending
    assert message.id not in broker._pending.get(subscriber_id, {})


@pytest.mark.asyncio
async def test_broker_unsubscribe():
    """Test unsubscribe"""
    broker = InMemoryBroker()
    subscriber_id = "test_subscriber"
    
    await broker.subscribe("test.topic", subscriber_id)
    await broker.produce("test.topic", Message("test.topic", {}, DeliveryMode.PUB_SUB))
    
    # Unsubscribe
    await broker.unsubscribe("test.topic", subscriber_id)
    
    # Produce another message
    await broker.produce("test.topic", Message("test.topic", {}, DeliveryMode.PUB_SUB))
    
    # Should not receive any messages
    consumed = await broker.consume(subscriber_id, timeout=0.5)
    assert consumed is None


@pytest.mark.asyncio
async def test_broker_no_subscriber():
    """Test produce with no subscribers"""
    broker = InMemoryBroker()
    
    # Should not error
    message = Message("no_subscribers.topic", {}, DeliveryMode.PUB_SUB)
    await broker.produce("no_subscribers.topic", message)
    
    # No subscribers to consume
    assert True