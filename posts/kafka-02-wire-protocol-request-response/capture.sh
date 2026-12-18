#!/usr/bin/env bash
# Capture only the disposable broker1 network namespace. Requires Docker + tshark.
set -euo pipefail
cd "$(dirname "$0")"
image=nicolaka/netshoot:v0.14@sha256:7f08c4aff13ff61a35d30e30c5c1ea8396eac6ab4ce19fd02d5a4b3b5d0d09a2
name=kafka-wire-capture
case "${1:-help}" in
  start)
    broker=$(docker compose -f compose.yml ps -q broker1)
    test -n "$broker" || { printf 'Start the lab first.\n' >&2; exit 1; }
    docker run -d --name "$name" --network "container:$broker" \
      --cap-add NET_RAW --cap-add NET_ADMIN "$image" \
      tcpdump -i any -s 0 -U -w /tmp/kafka.pcap 'tcp port 9092 or tcp port 19092'
    ;;
  stop)
    mkdir -p build
    docker stop --signal SIGINT --timeout 10 "$name"
    docker logs "$name" > build/capture.txt 2>&1
    docker cp "$name:/tmp/kafka.pcap" build/broker1.pcap
    tshark -r build/broker1.pcap -F pcapng -w build/broker1.pcapng
    tshark -r build/broker1.pcapng -d tcp.port==9092,kafka -d tcp.port==19092,kafka \
      -Y 'kafka.client_id == "c1" || kafka.client_id == "wire-producer" || kafka.client_id == "wire-consumer" || kafka.client_id == "wire-modern"' \
      -T fields -e frame.number -e tcp.stream -e kafka.api_key -e kafka.api_version \
      -e kafka.correlation_id -e kafka.client_id > build/client-headers.tsv
    printf 'Saved build/broker1.pcapng and build/client-headers.tsv\n'
    ;;
  cleanup) docker rm "$name" ;;
  *) printf 'Usage: bash capture.sh {start|stop|cleanup}\n' ;;
esac
