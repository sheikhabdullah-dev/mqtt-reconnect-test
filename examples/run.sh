#!/bin/bash
# Tests the example programs: examples/run.sh <path of mqtt-reconnect-test>
tool=$(realpath "$1")
cd "$(dirname "$0")" || exit 2

try() {
  echo
  echo "\$ mqtt-reconnect-test ${*@Q}"
  "$tool" --jobs 8 --trace "$@"
  echo "exit code $?"
}

echo "paho-mqtt $(python -c 'import importlib.metadata as m; print(m.version("paho-mqtt"))'), MQTT.js $(node -p 'require("mqtt/package.json").version')"
receive=(--send 'home/command=switch {n}')
for qos in 1 2; do
  for session in clean keep; do
    try -- python paho_publish.py $qos $session
    try -- node mqttjs_publish.js $qos $session
  done
done
for session in clean keep; do
  try "${receive[@]}" -- python paho_subscribe.py $session
  try "${receive[@]}" -- python paho_subscribe.py once $session
  try "${receive[@]}" -- node mqttjs_subscribe.js $session
done
