"""Base broker abstract class"""

from abc import ABC, abstractmethod
from typing import Optional, Dict, Set
import asyncio
import logging

from core.interfaces import IMessageBroker
from core.models import Message

class BaseBroker(IMessageBroker, ABC):
    """Base abstract broker with common functionality"""
    
    def __init__(self):
        self._lock = asyncio.Lock()
        self._logger = logging.getLogger(self.__class__.__name__)
        self._subscriptions: Dict[str, Dict[str, Set[str]]] = {}
        self._pending: Dict[str, Dict[str, Message]] = {}
        self._processing: Dict[str, Set[str]] = {}
    
    async def subscribe(self, topic: str, subscriber_id: str, group: str = 'default') -> None:
        """Subscribe to topic"""
        async with self._lock:
            if topic not in self._subscriptions:
                self._subscriptions[topic] = {}
            if group not in self._subscriptions[topic]:
                self._subscriptions[topic][group] = set()
            self._subscriptions[topic][group].add(subscriber_id)
            self._logger.info(f"Subscribed {subscriber_id} to {topic} (group={group})")
    
    async def unsubscribe(self, topic: str, subscriber_id: str) -> None:
        """Unsubscribe from topic"""
        async with self._lock:
            if topic in self._subscriptions:
                for group in self._subscriptions[topic].values():
                    group.discard(subscriber_id)
            self._pending.pop(subscriber_id, None)
            self._processing.pop(subscriber_id, None)
            self._logger.info(f"Unsubscribed {subscriber_id} from {topic}")
    
    async def commit(self, subscriber_id: str, message_id: str) -> None:
        """Commit message as processed"""
        async with self._lock:
            if subscriber_id in self._pending:
                self._pending[subscriber_id].pop(message_id, None)
            if subscriber_id in self._processing:
                self._processing[subscriber_id].discard(message_id)
    
    def _add_to_pending(self, subscriber_id: str, message: Message) -> None:
        """Add message to subscriber's pending queue"""
        if subscriber_id not in self._pending:
            self._pending[subscriber_id] = {}
        self._pending[subscriber_id][message.id] = message
    
    async def _route_message(self, topic: str, message: Message) -> None:
        """Route message to subscribers based on delivery mode"""
        if topic not in self._subscriptions:
            return
        
        for group_name, subscribers in self._subscriptions[topic].items():
            if not subscribers:
                continue
            
            if message.mode.value == "pubsub":
                for subscriber_id in subscribers:
                    self._add_to_pending(subscriber_id, message)
            
            elif message.mode.value == "p2p":
                subscriber_list = list(subscribers)
                index = hash(message.id) % len(subscriber_list)
                selected = subscriber_list[index]
                self._add_to_pending(selected, message)