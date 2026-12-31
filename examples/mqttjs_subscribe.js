// Prints commands with MQTT.js.
const mqtt = require('mqtt')

const keep = process.argv.includes('keep')
const client = mqtt.connect(process.env.MQTT_URL, { clientId: 'lamp-1', clean: !keep })

client.subscribe('home/command', { qos: 2 })
client.on('message', (topic, payload) => console.log('command', payload.toString()))
