#!/bin/bash
# Запускать после создания топиков и старта обоих экземпляров.
set -euo pipefail
prefix=${1:?Usage: ./experiment.sh eos|alos}
case "$prefix" in
    eos) guarantee=exactly_once ;;
    alos) guarantee=at_least_once ;;
    *) exit 2 ;;
esac
out=results/$prefix

tools() {
    docker compose run -T --rm --no-deps tools "$@"
}
stamp() {
    printf '%s %s\n' "$(date -u +%FT%TZ)" "$*" | tee -a "$out/events.txt"
}

app=$(docker compose ps --format '{{.Name}}' streams | grep -- '-streams-1$')
test -n "$app"
settings=$(docker inspect --format '{{range .Config.Env}}{{println .}}{{end}}' "$app")
grep -Fxq "OUTPUT_PREFIX=$prefix" <<< "$settings"
grep -Fxq "GUARANTEE=$guarantee" <<< "$settings"
for i in 1 2; do
    for attempt in {1..60}; do
        state=$(docker compose logs --no-color --no-log-prefix --index "$i" streams |
            awk '/Состояние приложения:/ {state=$NF} END {print state}')
        if [ "$state" = RUNNING ]; then break; fi
        if [ "$state" = ERROR ] || [ "$attempt" = 60 ]; then
            echo "streams-$i не готов. Проверь docker compose logs streams" >&2
            exit 1
        fi
        sleep 1
    done
done
mkdir -p results
mkdir "$out"
docker compose logs --no-log-prefix --index 2 streams |
    awk '/^Topologies:/ {show=1} /^([0-9][0-9]:|Состояние)/ {show=0} show' > "$out/topology.txt"
grep -q 'Sub-topology: 1' "$out/topology.txt"
stamp "docker compose run -T --rm --no-deps tools generate.sh"
tools generate.sh > "$out/generator.log" 2>&1 &
pid=$!
for count in 2000 6000; do
    until grep -q "отправлено $count из" "$out/generator.log"; do
        kill -0 "$pid" || { cat "$out/generator.log"; exit 1; }
        sleep 1
    done
    stamp "отправлено $count, docker kill $app"
    docker kill "$app"
    sleep 18
    stamp "docker start $app"
    docker start "$app"
done
wait "$pid"
stamp "генератор завершён"
grep 'записей: 8949' "$out/generator.log"

for attempt in {1..30}; do
    tools -c "kafka-consumer-groups.sh --bootstrap-server \"\$BS\" --describe --group transfers-$prefix" > "$out/lag.txt"
    if awk -v g="transfers-$prefix" '$1==g {n++; if ($6 != "0") bad++} END {exit !(n==12 && !bad)}' "$out/lag.txt"; then
        break
    fi
    if [ "$attempt" = 30 ]; then echo "Проверь lag"; exit 1; fi
    sleep 3
done
stamp "lag = 0"
docker compose logs -t --no-color streams > "$out/streams.log"
tools -c "kafka-topics.sh --bootstrap-server \"\$BS\" --describe --topic 'transfers-$prefix-.*'" > "$out/internal.txt"
docker compose run -T --rm --no-deps --user "$(id -u):$(id -g)" tools check.sh "$prefix"
