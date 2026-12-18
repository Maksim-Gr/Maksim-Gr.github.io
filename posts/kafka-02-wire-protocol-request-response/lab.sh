#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
compose() { docker compose -f compose.yml "$@"; }
kafka() { compose exec -T broker1 "/opt/kafka/bin/$1" "${@:2}"; }
case "${1:-help}" in
  up) compose up -d --wait --wait-timeout 180 ;;
  topic)
    kafka kafka-topics.sh --bootstrap-server broker1:9092 --create --if-not-exists \
      --topic orders --replica-assignment '3:1:2,1:2:3,2:3:1' --config min.insync.replicas=2
    kafka kafka-topics.sh --bootstrap-server broker1:9092 --describe --topic orders
    ;;
  produce)
    for i in $(seq 1 30); do printf 'order-%s:{"order_id":%s,"status":"created"}\n' "$i" "$i"; done |
      kafka kafka-console-producer.sh --bootstrap-server broker1:9092 --topic orders \
        --property parse.key=true --property key.separator=: \
        --producer-property acks=all --producer-property client.id=wire-producer
    ;;
  consume)
    kafka kafka-console-consumer.sh --bootstrap-server broker1:9092 --topic orders \
      --group analytics-group --from-beginning --max-messages 30 --timeout-ms 30000 \
      --consumer-property group.protocol=classic --consumer-property client.id=wire-consumer
    ;;
  modern)
    kafka kafka-console-consumer.sh --bootstrap-server broker1:9092 --topic orders \
      --group analytics-group --from-beginning --timeout-ms 10000 \
      --consumer-property group.protocol=consumer --consumer-property client.id=wire-modern
    ;;
  client) (cd client && go run . -bootstrap 127.0.0.1:19092 -topic orders) ;;
  test) (cd client && go test ./... && go vet ./...) ;;
  down) compose down ;;
  *) printf 'Usage: bash lab.sh {up|topic|produce|consume|modern|client|test|down}\n' ;;
esac
