"""Domain models for event bus"""

import uuid
import time
from typing import Dict, List, Optional, Any
from enum import Enum
from dataclasses import dataclass, field

class DeliveryMode(Enum):
    """Message delivery mode"""
    PUB_SUB = "pubsub"
    POINT_TO_POINT = "p2p"
    RPC = "rpc"

class MessagePriority(Enum):
    """Message priority levels"""
    LOW = 0
    NORMAL = 1
    HIGH = 2
    CRITICAL = 3

class MessageStatus(Enum):
    """Message processing status"""
    PENDING = "pending"
    PROCESSING = "processing"
    COMPLETED = "completed"
    FAILED = "failed"
    DEAD_LETTER = "dead_letter"

@dataclass
class MessageMetadata:
    """Metadata container for message"""
    created_at: float = field(default_factory=time.time)
    retry_count: int = 0
    max_retries: int = 3
    ttl: Optional[float] = None
    source: Optional[str] = None
    
    def is_expired(self) -> bool:
        """Check if message has expired"""
        if self.ttl is None:
            return False
        return (time.time() - self.created_at) > self.ttl
    
    def can_retry(self) -> bool:
        """Check if message can be retried"""
        return self.retry_count < self.max_retries
    
    def increment_retry(self) -> 'MessageMetadata':
        """Create new metadata with incremented retry count"""
        self.retry_count += 1
        return self

class Message:
    """Immutable message object"""
    
    def __init__(
        self,
        topic: str,
        payload: Any,
        mode: DeliveryMode = DeliveryMode.PUB_SUB,
        priority: MessagePriority = MessagePriority.NORMAL,
        correlation_id: Optional[str] = None,
        reply_to: Optional[str] = None,
        headers: Optional[Dict[str, str]] = None,
        metadata: Optional[MessageMetadata] = None
    ):
        self._id = str(uuid.uuid4())
        self._topic = topic
        self._payload = payload
        self._mode = mode
        self._priority = priority
        self._correlation_id = correlation_id or str(uuid.uuid4())
        self._reply_to = reply_to
        self._headers = headers or {}
        self._metadata = metadata or MessageMetadata()
        self._status = MessageStatus.PENDING
    
    @property
    def id(self) -> str:
        return self._id
    
    @property
    def topic(self) -> str:
        return self._topic
    
    @property
    def payload(self) -> Any:
        return self._payload
    
    @property
    def mode(self) -> DeliveryMode:
        return self._mode
    
    @property
    def priority(self) -> MessagePriority:
        return self._priority
    
    @property
    def correlation_id(self) -> str:
        return self._correlation_id
    
    @property
    def reply_to(self) -> Optional[str]:
        return self._reply_to
    
    @property
    def headers(self) -> Dict[str, str]:
        return self._headers.copy()
    
    @property
    def metadata(self) -> MessageMetadata:
        return self._metadata
    
    @property
    def status(self) -> MessageStatus:
        return self._status
    
    def with_status(self, status: MessageStatus) -> 'Message':
        """Create new message with updated status"""
        msg = Message(
            topic=self._topic,
            payload=self._payload,
            mode=self._mode,
            priority=self._priority,
            correlation_id=self._correlation_id,
            reply_to=self._reply_to,
            headers=self._headers,
            metadata=self._metadata
        )
        msg._id = self._id
        msg._status = status
        return msg
    
    def for_retry(self) -> 'Message':
        """Create new message for retry"""
        return Message(
            topic=self._topic,
            payload=self._payload,
            mode=self._mode,
            priority=self._priority,
            correlation_id=self._correlation_id,
            reply_to=self._reply_to,
            headers=self._headers,
            metadata=self._metadata.increment_retry()
        )
    
    def to_dict(self) -> dict:
        """Serialize to dictionary"""
        return {
            'id': self._id,
            'topic': self._topic,
            'payload': self._payload,
            'mode': self._mode.value,
            'priority': self._priority.value,
            'correlation_id': self._correlation_id,
            'reply_to': self._reply_to,
            'headers': self._headers,
            'metadata': {
                'created_at': self._metadata.created_at,
                'retry_count': self._metadata.retry_count,
                'max_retries': self._metadata.max_retries,
                'ttl': self._metadata.ttl
            }
        }
    
    @classmethod
    def from_dict(cls, data: dict) -> 'Message':
        """Deserialize from dictionary"""
        metadata = MessageMetadata(
            created_at=data['metadata']['created_at'],
            retry_count=data['metadata']['retry_count'],
            max_retries=data['metadata']['max_retries'],
            ttl=data['metadata']['ttl']
        )
        return cls(
            topic=data['topic'],
            payload=data['payload'],
            mode=DeliveryMode(data['mode']),
            priority=MessagePriority(data['priority']),
            correlation_id=data['correlation_id'],
            reply_to=data['reply_to'],
            headers=data['headers'],
            metadata=metadata
        )
    
    def __repr__(self) -> str:
        return f"Message(id={self._id[:8]}, topic={self._topic}, mode={self._mode.value})"