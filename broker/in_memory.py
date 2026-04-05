"""In-memory broker implementation"""

import asyncio
import time
from typing import Optional, Dict

from broker.base import BaseBroker
from core.models import Message, DeliveryMode

class InMemoryBroker(BaseBroker):
    """Thread-safe in-memory broker implementation"""
    
    def __init__(self):
        super().__init__()
        self._queues: Dict[str, asyncio.Queue] = {}
    
    async def produce(self, topic: str, message: Message) -> None:
        """Produce message to topic"""
        async with self._lock:
            if topic not in self._queues:
                self._queues[topic] = asyncio.Queue()
            
            await self._queues[topic].put(message)
            await self._route_message(topic, message)
    
    async def _route_message(self, topic: str, message: Message) -> None:
        """Route message to subscribers based on delivery mode"""
        if topic not in self._subscriptions:
            return
        
        for group_name, subscribers in self._subscriptions[topic].items():
            if not subscribers:
                continue
            
            # Point-to-Point: отправляем только одному подписчику в группе
            if message.mode == DeliveryMode.POINT_TO_POINT:
                # Выбираем подписчика round-robin
                subscriber_list = list(subscribers)
                # Используем счетчик для round-robin
                if not hasattr(self, '_p2p_counter'):
                    self._p2p_counter = {}
                
                counter_key = f"{topic}:{group_name}"
                if counter_key not in self._p2p_counter:
                    self._p2p_counter[counter_key] = 0
                
                index = self._p2p_counter[counter_key] % len(subscriber_list)
                selected = subscriber_list[index]
                self._p2p_counter[counter_key] += 1
                
                self._add_to_pending(selected, message)
                self._logger.debug(f"P2P routed {message.id} to {selected} (group={group_name})")
            
            # Pub/Sub и RPC: отправляем всем подписчикам
            else:
                for subscriber_id in subscribers:
                    self._add_to_pending(subscriber_id, message)
                    self._logger.debug(f"Broadcast {message.mode.value} to {subscriber_id}")
    
    async def consume(self, subscriber_id: str, timeout: float = 1.0) -> Optional[Message]:
        """Consume one message for subscriber"""
        start_time = time.time()
        
        while True:
            async with self._lock:
                pending = self._pending.get(subscriber_id, {})
                processing = self._processing.get(subscriber_id, set())
                
                available = {
                    msg_id: msg for msg_id, msg in pending.items()
                    if msg_id not in processing
                }
                
                if available:
                    msg_id, message = next(iter(available.items()))
                    
                    if subscriber_id not in self._processing:
                        self._processing[subscriber_id] = set()
                    self._processing[subscriber_id].add(msg_id)
                    
                    return message
            
            if time.time() - start_time >= timeout:
                return None
            
            await asyncio.sleep(0.01)
    
    async def get_queue_size(self, topic: str) -> int:
        """Get queue size for monitoring"""
        async with self._lock:
            if topic in self._queues:
                return self._queues[topic].qsize()
            return 0