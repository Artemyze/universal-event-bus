"""Logging plugin"""

import logging
from typing import Optional

from core.interfaces import IPlugin
from core.models import Message

class LoggingPlugin(IPlugin):
    """Logging plugin"""
    
    def __init__(self, logger: Optional[logging.Logger] = None):
        self._logger = logger or logging.getLogger(__name__)
    
    async def on_message_sent(self, message: Message) -> None:
        """Log sent message"""
        self._logger.info(f"Sent: {message}")
    
    async def on_message_received(self, message: Message, handler_name: str) -> None:
        """Log received message"""
        self._logger.debug(f"Received by {handler_name}: {message}")
    
    async def on_error(self, message: Message, error: Exception) -> None:
        """Log error"""
        self._logger.error(f"Error processing {message}: {error}")