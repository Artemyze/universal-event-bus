"""Abstract interfaces for event bus components"""

from abc import ABC, abstractmethod
from typing import List, Optional, Any

from core.models import Message

class IProducer(ABC):
    """Producer interface - only sending"""
    
    @abstractmethod
    async def produce(self, topic: str, message: Message) -> None:
        """Produce message to topic"""
        pass

class IConsumer(ABC):
    """Consumer interface - only receiving"""
    
    @abstractmethod
    async def consume(self, subscriber_id: str, timeout: float = 1.0) -> Optional[Message]:
        """Consume one message"""
        pass
    
    @abstractmethod
    async def subscribe(self, topic: str, subscriber_id: str, group: str = 'default') -> None:
        """Subscribe to topic"""
        pass
    
    @abstractmethod
    async def unsubscribe(self, topic: str, subscriber_id: str) -> None:
        """Unsubscribe from topic"""
        pass
    
    @abstractmethod
    async def commit(self, subscriber_id: str, message_id: str) -> None:
        """Commit message processing"""
        pass

class IMessageBroker(IProducer, IConsumer):
    """Full broker interface - composition of smaller interfaces"""
    pass

class IFilter(ABC):
    """Message filter interface"""
    
    @abstractmethod
    async def apply(self, message: Message) -> Optional[Message]:
        """Apply filter, return None to drop message"""
        pass

class IPlugin(ABC):
    """Plugin interface for hooks"""
    
    @abstractmethod
    async def on_message_sent(self, message: Message) -> None:
        """Called after message is sent"""
        pass
    
    @abstractmethod
    async def on_message_received(self, message: Message, handler_name: str) -> None:
        """Called when message is received by handler"""
        pass
    
    @abstractmethod
    async def on_error(self, message: Message, error: Exception) -> None:
        """Called on error"""
        pass

class IRoutingStrategy(ABC):
    """Routing strategy interface"""
    
    @abstractmethod
    async def route(self, message: Message, handlers: List) -> List:
        """Select handlers for message"""
        pass