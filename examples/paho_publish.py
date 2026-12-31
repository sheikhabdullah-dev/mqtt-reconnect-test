"""Publishes three readings with paho-mqtt, the way most tutorials do it."""
import os
import sys

import paho.mqtt.client as mqtt

qos = int(sys.argv[1]) if len(sys.argv) > 1 else 1
keep = "keep" in sys.argv  # keep the session over a reconnect

client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="sensor-1", clean_session=not keep)
client.connect(os.environ["MQTT_HOST"], int(os.environ["MQTT_PORT"]))
client.loop_start()
for value in (21.5, 21.7, 22.0):
    client.publish("home/temperature", value, qos=qos).wait_for_publish(20)
client.disconnect()
client.loop_stop()
