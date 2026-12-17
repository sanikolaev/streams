#!/bin/bash

if [ -z "$MAX_RAM" ]
then
MAX_RAM="8G"
fi

MAX_RAM=$(numfmt --from=iec $MAX_RAM)

echo "Max ram size set as $MAX_RAM"
# A shared emptyDir coordinates the two container shutdowns. Remounts and
# standalone worker deployments without this volume remain supported.
if [ -d /var/run/streams-drain ]; then
    touch /var/run/streams-drain/worker-active || exit 1
fi
exec java -jar -XX:MaxRAM=$MAX_RAM -XX:MaxHeapFreeRatio=50 -XX:+UnlockExperimentalVMOptions -XX:+UseG1GC KafkaHandler.jar
