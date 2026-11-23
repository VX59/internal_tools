#!/bin/bash

pulseaudio -D --exit-idle-time=-1 --system=false \
    --load="module-null-sink sink_name=virtual_sink sink_properties=device.description=VirtualSink"

until pactl info > /dev/null 2>&1; do sleep 0.2; done

pactl info > /dev/null 2>&1 || { echo "PulseAudio failed to start" >&2; exit 1; }

pactl set-default-sink virtual_sink

mkdir -p "$HOME/.spotify-cache"
cp /spotify-creds/credentials.json "$HOME/.spotify-cache/"
librespot --name musiql-listener --backend pulseaudio --device virtual_sink \
  --cache "$HOME/.spotify-cache" --disable-discovery \
  > /tmp/librespot.log 2>&1 &
sleep 5

exec "$@"