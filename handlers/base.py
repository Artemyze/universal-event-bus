"""Base message handler"""

from abc import ABC, abstractmethod
from typing import Any
import logging

from core.models import Message

class MessageHandler(ABC):
    """Base message handler"""
    
    def __init__(self, name: str):
        self._name = name
        self._logger = logging.getLogger(f"handler.{name}")
    
    @property
    def name(self) -> str:
        return self._name
    
    @abstractmethod
    async def handle(self, message: Message) -> Any:
        """Handle message"""
        pass
    
    async def on_error(self, message: Message, error: Exception) -> None:
        """Handle error (can be overridden)"""
        self._logger.error(f"Error processing {message}: {error}")
    
    async def on_success(self, message: Message, result: Any) -> None:
        """Handle success (can be overridden)"""
        self._logger.debug(f"Successfully processed {message}")