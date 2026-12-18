#!/bin/sh
set -eu

prefix=${1:?Usage: create-topics.sh PREFIX}
case "$prefix" in
    *[!a-zA-Z0-9_-]*|-*) echo "Недопустимый префикс" >&2; exit 2 ;;
esac
BS=${BS:-kafka-1:9092,kafka-2:9092,kafka-3:9092}

topics() {
    kafka-topics.sh --bootstrap-server "$BS" "$@"
}

for topic in transfers "$prefix.ledger" "$prefix.balances" "$prefix.duplicates"; do
    pattern=$(printf '%s' "$topic" | sed 's/\./[.]/g')
    topics --delete --if-exists --topic "$pattern"
    for attempt in 1 2 3 4 5; do
        existing=$(topics --list)
        if ! printf '%s\n' "$existing" | grep -Fxq "$topic"; then break; fi
        sleep 1
    done

    policy=delete
    if [ "$topic" = "$prefix.balances" ]; then policy=compact; fi
    topics --create --topic "$topic" --partitions 6 --replication-factor 3 \
        --config min.insync.replicas=2 --config cleanup.policy="$policy" \
        --config retention.ms=-1 --config retention.bytes=-1
done
