"""Routing strategies implementation"""

from typing import Dict, List


from core.interfaces import IRoutingStrategy
from core.models import Message
from handlers.base import MessageHandler

class AllHandlersStrategy(IRoutingStrategy):
    """Send to all handlers"""
    
    async def route(self, message: Message, handlers: List[MessageHandler]) -> List[MessageHandler]:
        """Return all handlers"""
        return handlers

class RoundRobinStrategy(IRoutingStrategy):
    """Send to one handler in round-robin fashion"""
    
    def __init__(self):
        self._counter: Dict[str, int] = {}
    
    async def route(self, message: Message, handlers: List[MessageHandler]) -> List[MessageHandler]:
        """Return single handler in round-robin order"""
        if not handlers:
            return []
        
        key = message.topic
        if key not in self._counter:
            self._counter[key] = 0
        
        index = self._counter[key] % len(handlers)
        self._counter[key] += 1
        
        return [handlers[index]]