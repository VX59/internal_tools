#!/bin/bash

pulseaudio -D --exit-idle-time=-1 --system=false \
    --load="module-null-sink sink_name=virtual_sink sink_properties=device.description=VirtualSink"

until pactl info > /dev/null 2>&1; do sleep 0.2; done

pactl info > /dev/null 2>&1 || { echo "PulseAudio failed to start" >&2; exit 1; }

pactl set-default-sink virtual_sink

mkdir -p "$HOME/.spotify-cache"
cp /spotify-creds/credentials.json "$HOME/.spotify-cache/"
# --bitrate 320: highest Spotify stream (default is 160).
# --volume-ctrl fixed / --initial-volume 100: always unity gain, so the capture
# is never attenuated by a stray volume change. Normalisation stays off (default).
librespot --name musiql-listener --backend pulseaudio --device virtual_sink \
  --cache "$HOME/.spotify-cache" --disable-discovery \
  --bitrate 320 --volume-ctrl fixed --initial-volume 100 \
  > /tmp/librespot.log 2>&1 &
sleep 5

exec "$@"