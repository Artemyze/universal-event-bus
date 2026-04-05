# Universal Event Bus

**Асинхронная событийная шина для Python с поддержкой Pub/Sub, Point-to-Point и RPC паттернов.**

```python
from event_bus import EventBus, DeliveryMode

bus = EventBus()

@bus.on("user.created")
async def send_welcome_email(message):
    print(f"Welcome {message.payload['email']}!")
    return {"status": "sent"}

async with bus:
    await bus.subscribe("consumer", ["user.created"])
    await bus.emit("user.created", {"email": "alice@example.com"})
```

### ✨ Возможности

🚀 Асинхронный - Полная поддержка asyncio

📡 Три паттерна - Pub/Sub, Point-to-Point, RPC в одной библиотеке

🔌 Расширяемый - Легко добавлять фильтры, плагины и стратегии

🎯 SOLID архитектура - Чистый код, готовый к масштабированию

🔧 Zero dependencies - Только стандартная библиотека Python

📝 Type hints - Полная поддержка типизации

🧪 Протестировано - 30+ тестов, покрытие 80%+

### 📦 Установка

```bash
pip install universal-event-bus
```

Для разработки:

```bash
pip install universal-event-bus[dev]
```

### 🚀 Быстрый старт

1. Pub/Sub - один ко многим

```python
import asyncio
from event_bus import EventBus

bus = EventBus()

@bus.on("order.placed")
async def send_email(msg):
    print(f"📧 Email: Order {msg.payload['id']} confirmed")

@bus.on("order.placed")
async def update_inventory(msg):
    print(f"📦 Inventory: Updated for order {msg.payload['id']}")

async def main():
    async with bus:
        await bus.subscribe("main", ["order.placed"])
        await bus.emit("order.placed", {"id": 123, "total": 99.99})

asyncio.run(main())
```

2. Point-to-Point - очередь задач

```python
from event_bus import DeliveryMode

@bus.on("task.queue")
async def worker(msg):
    print(f"Worker {id}: Processing task {msg.payload['id']}")
    return {"status": "done"}

async with bus:
    await bus.subscribe("worker_pool", ["task.queue"])
  
    # Задачи распределяются между воркерами (round-robin)
    for i in range(10):
        await bus.emit("task.queue", {"id": i}, 
                      mode=DeliveryMode.POINT_TO_POINT)
```

3. RPC - запрос-ответ

```python
@bus.on("math.add")
async def add(msg):
    return {"result": msg.payload['a'] + msg.payload['b']}

async with bus:
    await bus.subscribe("rpc_server", ["math.add"])
  
    result = await bus.emit("math.add", {"a": 5, "b": 3}, 
                           mode=DeliveryMode.RPC, timeout=5.0)
    print(f"5 + 3 = {result['result']}")
```

### 🎯 Реальные сценарии использования

*Веб-приложение (FastAPI)*

```python
from fastapi import FastAPI, BackgroundTasks
from event_bus import EventBus

app = FastAPI()
bus = EventBus()

@bus.on("user.registered")
async def handle_registration(msg):
    await send_welcome_email(msg.payload['email'])
    await add_to_marketing_list(msg.payload)

@app.post("/register")
async def register(user: dict, background: BackgroundTasks):
    user_id = await db.save(user)
    background.add_task(bus.emit, "user.registered", user)
    return {"user_id": user_id}
```

*AI Agent Pipeline*

```python
@bus.on("task.research")
async def research_agent(msg):
    docs = await search(msg.payload['query'])
    await bus.emit("research.done", {"docs": docs})

@bus.on("research.done")
async def writer_agent(msg):
    article = await llm.generate(msg.payload['docs'])
    await bus.emit("writing.done", {"article": article})

@bus.on("writing.done")
async def reviewer_agent(msg):
    await review_article(msg.payload['article'])
    await bus.emit("pipeline.complete", {"status": "success"})

# Запуск
await bus.emit("task.research", {"query": "AI in healthcare"})
Notification System
python
@bus.on("notify.*")
async def router(msg):
    channel = msg.topic.split('.')[1]
  
    if channel == "email":
        await send_email(msg.payload)
    elif channel == "sms":
        await send_sms(msg.payload)

# Использование
await bus.emit("notify.email", {"to": "user@example.com", "text": "Hello"})
await bus.emit("notify.sms", {"phone": "+1234567890", "text": "Hi"})
```

### 🔧 Продвинутое использование

*Фильтры - валидация сообщений*

```python
from event_bus.filters import ValidationFilter

# Схема валидации
schema = {
    "user.created": ["email", "name"],
    "order.paid": ["order_id", "amount"]
}

bus.add_filter(ValidationFilter(schema))

# Невалидные сообщения будут отфильтрованы
await bus.emit("user.created", {"email": "test@example.com"})  # ❌ отфильтровано
await bus.emit("user.created", {"email": "test@example.com", "name": "Test"})  # ✅ пройдёт
Плагины - логирование и метрики
python
from event_bus.plugins import LoggingPlugin

class MetricsPlugin(IPlugin):
    async def on_message_sent(self, message):
        metrics.increment(f"sent.{message.topic}")
  
    async def on_error(self, message, error):
        metrics.increment(f"errors.{message.topic}")

bus.add_plugin(LoggingPlugin())
bus.add_plugin(MetricsPlugin())
Стратегии маршрутизации
python
from event_bus.strategies import RoundRobinStrategy

# По умолчанию - все обработчики
bus.set_routing_strategy(RoundRobinStrategy())  # Только один обработчик
```

### 🏗️ Архитектура

```text
┌─────────────────────────────────────────────────────────┐
│                      EventBus                           │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐     │
│  │   Filters   │  │   Plugins   │  │  Strategies │     │
│  └─────────────┘  └─────────────┘  └─────────────┘     │
└─────────────────────────────────────────────────────────┘
                            │
              ┌─────────────┼─────────────┐
              ▼             ▼             ▼
        ┌──────────┐  ┌──────────┐  ┌──────────┐
        │ Producer │  │ Consumer │  │  Broker  │
        └──────────┘  └──────────┘  └──────────┘
                                           │
                              ┌────────────┼────────────┐
                              ▼            ▼            ▼
                        ┌──────────┐ ┌──────────┐ ┌──────────┐
                        │InMemory  │ │  Redis   │ │  Kafka   │
                        │  Broker  │ │ (soon)   │ │ (plan)   │
                        └──────────┘ └──────────┘ └──────────┘
```

## 📈 Производительность


| Операция | Задержка | Пропускная способность |
| ---------------- | ---------------- | ------------------------------------------- |
| Pub/Sub          | \~0.1ms          | \~10,000 msg/s                              |
| RPC              | \~1ms            | \~1,000 msg/s                               |
| Point-to-Point   | \~0.1ms          | \~10,000 msg/s                              |

## 🧪 Тестирование

```bash

# Установка зависимостей
pip install universal-event-bus[dev]
# Запуск тестов
pytest tests/ -v
# С покрытием
pytest --cov=event_bus tests/
```

## 🤝 Contributing

Мы приветствуем вклад в проект!

1. Fork репозитория
2. Создайте ветку (`git checkout -b feature/amazing`)
3. Сделайте изменения
4. Запустите тесты (`pytest tests/`)
5. Commit (`git commit -m 'Add amazing feature'`)
6. Push (`git push origin feature/amazing`)
7. Откройте Pull Request

## 📝 Лицензия

MIT License - свободно для использования в коммерческих и личных проектах.

## 🌟 Поддержка проекта

Если вам нравится проект:

* ⭐ Поставьте звезду на GitHub
* 🐛 Сообщайте об ошибках
* 💡 Предлагайте новые идеи
* 📝 Пишите документацию

## 📧 Контакты

* GitHub: [@Artemyze](https://github.com/Artemyze)
* Email: [myronovarym@gmail.com]
