from faststream import FastStream
from faststream.specification import AsyncAPI

from app.broker import kafka, mqtt, nats, rabbit, redis
from app.kafka import handlers  # noqa: F401  registers the subscribers
from app.kafka.router import router
from app.rabbit import bridge, handlers as rabbit_handlers  # noqa: F401  registers the subscribers
from app.rabbit.router import router as rabbit_router
from app.mqtt import bridge as mqtt_bridge, handlers as mqtt_handlers  # noqa: F401  registers the subscribers
from app.mqtt.router import router as mqtt_router
from app.nats import bridge as nats_bridge, handlers as nats_handlers, storage  # noqa: F401  registers the subscribers
from app.nats.router import router as nats_router
from app.redis import bridge as redis_bridge, handlers as redis_handlers  # noqa: F401  registers the subscribers
from app.redis.router import router as redis_router

kafka.include_router(router)
rabbit.include_router(rabbit_router)
mqtt.include_router(mqtt_router)
nats.include_router(nats_router)
redis.include_router(redis_router)

app = FastStream(kafka, specification=AsyncAPI(title="Python demo", version="1.0.0"))

# FastStream's own document for the RabbitMQ side: `faststream docs gen app.main:rabbit_app`.
rabbit_app = FastStream(rabbit, specification=AsyncAPI(title="Python demo (RabbitMQ)", version="1.0.0"))

# FastStream's own document for the MQTT side: `faststream docs gen app.main:mqtt_app`.
mqtt_app = FastStream(mqtt, specification=AsyncAPI(title="Python demo (MQTT)", version="1.0.0"))

# FastStream's own document for the NATS side: `faststream docs gen app.main:nats_app`.
nats_app = FastStream(nats, specification=AsyncAPI(title="Python demo (NATS)", version="1.0.0"))

# FastStream's own document for the Redis side: `faststream docs gen app.main:redis_app`.
redis_app = FastStream(redis, specification=AsyncAPI(title="Python demo (Redis)", version="1.0.0"))


@app.after_startup
async def start_rabbit() -> None:
    await rabbit.start()
    await mqtt.start()
    await nats.start()
    await redis.start()


@app.on_shutdown
async def stop_rabbit() -> None:
    await rabbit.stop()
    await mqtt.stop()
    await nats.stop()
    await redis.stop()
