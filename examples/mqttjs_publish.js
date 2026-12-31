// Publishes three readings with MQTT.js.
const mqtt = require('mqtt')

const qos = Number(process.argv[2] ?? 1)
const keep = process.argv.includes('keep') // keep the session over a reconnect
const client = mqtt.connect(process.env.MQTT_URL, { clientId: 'sensor-1', clean: !keep })

async function main () {
  for (const value of [21.5, 21.7, 22.0]) {
    await client.publishAsync('home/temperature', String(value), { qos })
  }
  await client.endAsync()
}
main()
