"""Factory sensors and devices on MQTT."""
from faststream import Path
from faststream.mqtt import QoS

from app.broker import mqtt
from app.mqtt.models import Alert, Heartbeat, Reading
from app.mqtt.service import escalate

# Publisher object: retained, so a new subscriber gets the last status at once. A reply where it decorates.
status = mqtt.publisher("devices/status", qos=QoS.AT_LEAST_ONCE, retain=True, description="Last known device status")


# Single-level wildcard, QoS 1; stacked publisher on the same broker = reply.
@mqtt.subscriber("sensors/+/temperature", qos=QoS.AT_LEAST_ONCE)
@mqtt.publisher("alerts/temperature", qos=1)
async def on_temperature(reading: Reading) -> Alert:
    """Turns a temperature reading into an alert."""
    return Alert(device_id=reading.device_id, level="high" if reading.value > 80 else "ok")


# Multi-level wildcard and a shared subscription: every worker in group `ingest` takes a share of the load.
@mqtt.subscriber("telemetry/#", shared="ingest", qos=QoS.EXACTLY_ONCE)
async def ingest(reading: Reading) -> None: ...


# A FastStream path parameter, subscribed as `devices/+/heartbeat`; replies through the publisher object.
@mqtt.subscriber("devices/{device_id}/heartbeat")
@status
async def heartbeat(beat: Heartbeat, device_id: str = Path()) -> Heartbeat:
    return beat


# Direct forwards: a publish on the broker, and the publisher object sent to another topic.
@mqtt.subscriber("alerts/temperature")
async def page(alert: Alert) -> None:
    await mqtt.publish(alert, "pager/oncall", qos=QoS.AT_LEAST_ONCE)
    await status.publish(alert, topic="devices/maintenance", retain=False)


# A call chain through a service function.
@mqtt.subscriber("alerts/overheat")
async def on_overheat(alert: Alert) -> None:
    await escalate(alert)
