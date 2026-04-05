"""Validation filter"""

from typing import Dict, List, Optional

from core.interfaces import IFilter
from core.models import Message

class ValidationFilter(IFilter):
    """Validate message payload against schema"""
    
    def __init__(self, schema: Dict[str, List[str]]):
        self._schema = schema
    
    async def apply(self, message: Message) -> Optional[Message]:
        """Apply validation, return None if invalid"""
        if message.topic in self._schema:
            required_fields = self._schema[message.topic]
            for field in required_fields:
                if field not in message.payload:
                    return None
        return message