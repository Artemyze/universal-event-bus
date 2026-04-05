"""Main event bus implementation"""

import asyncio
from typing import Dict, List, Optional, Any, Callable, Awaitable
import logging

from core.models import Message, DeliveryMode
from core.exceptions import TimeoutError
from core.interfaces import IMessageBroker, IFilter, IPlugin, IRoutingStrategy
from broker.in_memory import InMemoryBroker
from handlers.base import MessageHandler
from handlers.callback import CallbackHandler
from strategies.routing import AllHandlersStrategy

class EventBus:
    """Main event bus - facade for all components"""
    
    def __init__(
        self,
        broker: Optional[IMessageBroker] = None,
        routing_strategy: Optional[IRoutingStrategy] = None
    ):
        self._broker = broker or InMemoryBroker()
        self._routing_strategy = routing_strategy or AllHandlersStrategy()
        self._handlers: Dict[str, List[MessageHandler]] = {}
        self._filters: List[IFilter] = []
        self._plugins: List[IPlugin] = []
        self._consumer_tasks: Dict[str, asyncio.Task] = {}
        self._rpc_futures: Dict[str, asyncio.Future] = {}
        self._is_running = False
        self._logger = logging.getLogger(__name__)
    
    def add_filter(self, filter_obj: IFilter) -> 'EventBus':
        """Add message filter"""
        self._filters.append(filter_obj)
        return self
    
    def add_plugin(self, plugin_obj: IPlugin) -> 'EventBus':
        """Add plugin"""
        self._plugins.append(plugin_obj)
        return self
    
    def set_routing_strategy(self, strategy: IRoutingStrategy) -> 'EventBus':
        """Set routing strategy"""
        self._routing_strategy = strategy
        return self
    
    def register_handler(self, topic: str, handler: MessageHandler) -> 'EventBus':
        """Register message handler"""
        if topic not in self._handlers:
            self._handlers[topic] = []
        self._handlers[topic].append(handler)
        self._logger.info(f"Registered handler {handler.name} for topic {topic}")
        return self
    
    def on(self, topic: str):
        """Decorator for handler registration"""
        def decorator(func: Callable[[Message], Awaitable[Any]]):
            handler = CallbackHandler(func.__name__, func)
            self.register_handler(topic, handler)
            return func
        return decorator
    
    async def emit(
        self,
        topic: str,
        payload: Any,
        mode: DeliveryMode = DeliveryMode.PUB_SUB,
        timeout: float = 30.0
    ) -> Optional[Any]:
        """Emit message to bus"""
        
        message = Message(topic, payload, mode)
        
        for filter_obj in self._filters:
            message = await filter_obj.apply(message)
            if message is None:
                self._logger.debug(f"Message filtered out: {topic}")
                return None
        
        if mode == DeliveryMode.RPC:
            future = asyncio.Future()
            self._rpc_futures[message.correlation_id] = future
            
            try:
                await self._broker.produce(topic, message)
                result = await asyncio.wait_for(future, timeout=timeout)
                return result
            except asyncio.TimeoutError:
                raise TimeoutError(f"RPC timeout for {topic}")
            finally:
                self._rpc_futures.pop(message.correlation_id, None)
        
        await self._broker.produce(topic, message)
        
        for plugin in self._plugins:
            await plugin.on_message_sent(message)
        
        return None
    
    async def subscribe(self, subscriber_id: str, topics: List[str]) -> None:
        """Subscribe to topics"""
        for topic in topics:
            await self._broker.subscribe(topic, subscriber_id)
        
        if subscriber_id not in self._consumer_tasks and self._is_running:
            self._consumer_tasks[subscriber_id] = asyncio.create_task(
                self._consume_loop(subscriber_id)
            )
    
    async def _consume_loop(self, subscriber_id: str) -> None:
        """Main consume loop"""
        self._logger.info(f"Consumer loop started for {subscriber_id}")
        
        while self._is_running:
            try:
                message = await self._broker.consume(subscriber_id, timeout=1.0)
                
                if message is None:
                    continue
                
                self._logger.debug(f"Processing message: {message}")
                
                handlers = self._handlers.get(message.topic, [])
                
                if not handlers:
                    self._logger.warning(f"No handlers for topic: {message.topic}")
                    await self._broker.commit(subscriber_id, message.id)
                    continue
                
                selected_handlers = await self._routing_strategy.route(message, handlers)
                
                for handler in selected_handlers:
                    try:
                        for plugin in self._plugins:
                            await plugin.on_message_received(message, handler.name)
                        
                        result = await handler.handle(message)
                        await handler.on_success(message, result)
                        
                        # ИСПРАВЛЕННАЯ RPC ЛОГИКА
                        if message.mode == DeliveryMode.RPC:
                            if message.correlation_id and message.correlation_id in self._rpc_futures:
                                future = self._rpc_futures[message.correlation_id]
                                if not future.done():
                                    future.set_result(result)
                                    self._logger.info(f"✅ RPC response sent for {message.correlation_id}")
                        
                    except Exception as e:
                        self._logger.error(f"Handler error: {e}", exc_info=True)
                        await handler.on_error(message, e)
                        
                        for plugin in self._plugins:
                            await plugin.on_error(message, e)
                            
                        if message.mode == DeliveryMode.RPC:
                            corr_id = message.correlation_id
                            if corr_id in self._rpc_futures:
                                if not self._rpc_futures[corr_id].done():
                                    self._rpc_futures[corr_id].set_exception(e)
                                    self._logger.info(f"RPC error sent for {corr_id}")
                        
                        if message.metadata.can_retry():
                            retry_msg = message.for_retry()
                            await self._broker.produce(message.topic, retry_msg)
                            self._logger.info(f"Retrying message: {message.id}")
                
                await self._broker.commit(subscriber_id, message.id)
                
            except asyncio.CancelledError:
                self._logger.info(f"Consumer loop cancelled for {subscriber_id}")
                break
            except Exception as e:
                self._logger.error(f"Consume loop error: {e}", exc_info=True)
                await asyncio.sleep(0.1)
        
        self._logger.info(f"Consumer loop ended for {subscriber_id}")
    
    async def start(self) -> None:
        """Start the event bus"""
        if self._is_running:
            return
        
        self._is_running = True
        self._logger.info("Event bus started")
    
    async def stop(self) -> None:
        """Stop the event bus"""
        self._is_running = False
        
        for task in self._consumer_tasks.values():
            task.cancel()
        
        if self._consumer_tasks:
            await asyncio.gather(*self._consumer_tasks.values(), return_exceptions=True)
        
        self._consumer_tasks.clear()
        self._logger.info("Event bus stopped")
    
    async def __aenter__(self):
        await self.start()
        return self
    
    async def __aexit__(self, exc_type, exc_val, exc_tb):
        await self.stop()