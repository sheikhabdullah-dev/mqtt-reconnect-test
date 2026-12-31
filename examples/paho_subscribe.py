"""Prints commands with paho-mqtt. With "once" it subscribes once, not after each connect."""
import os
import sys

import paho.mqtt.client as mqtt

once = "once" in sys.argv
keep = "keep" in sys.argv


def on_connect(client, userdata, flags, reason, properties):
    if not once:
        client.subscribe("home/command", qos=2)


client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="lamp-1", clean_session=not keep)
client.on_connect = on_connect
client.on_message = lambda client, userdata, message: print("command", message.payload.decode())
client.connect(os.environ["MQTT_HOST"], int(os.environ["MQTT_PORT"]))
if once:
    client.subscribe("home/command", qos=2)
client.loop_forever()
