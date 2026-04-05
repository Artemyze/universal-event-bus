"""Callback-based handler"""

from typing import Callable, Awaitable, Any


from core.models import Message
from handlers.base import MessageHandler

class CallbackHandler(MessageHandler):
    """Handler that wraps a callback function"""
    
    def __init__(self, name: str, callback: Callable[[Message], Awaitable[Any]]):
        super().__init__(name)
        self._callback = callback
    
    async def handle(self, message: Message) -> Any:
        return await self._callback(message)