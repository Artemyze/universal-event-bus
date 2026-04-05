"""Factory for creating configured event bus instances"""

import logging
from typing import Dict, List, Optional

from bus import EventBus
from filters.validation import ValidationFilter
from plugins.logging import LoggingPlugin



class EventBusFactory:
    """Factory for creating configured event bus instances"""
    
    @staticmethod
    def create_default() -> EventBus:
        """Create default event bus"""
        return EventBus()
    
    @staticmethod
    def create_with_logging(level: int = logging.INFO) -> EventBus:
        """Create event bus with logging"""
        logging.basicConfig(level=level)
        bus = EventBus()
        bus.add_plugin(LoggingPlugin())
        return bus
    
    @staticmethod
    def create_with_validation(schema: Dict[str, List[str]]) -> EventBus:
        """Create event bus with validation filter"""
        bus = EventBus()
        bus.add_filter(ValidationFilter(schema))
        return bus
    
    @staticmethod
    def create_production() -> EventBus:
        """Create production-ready event bus with all features"""
        logging.basicConfig(level=logging.INFO)
        bus = EventBus()
        bus.add_plugin(LoggingPlugin())
        return bus