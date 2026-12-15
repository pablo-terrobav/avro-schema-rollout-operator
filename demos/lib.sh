# Biblioteca común de las demostraciones (docs/diario/08, fases 3 y 4a). Se carga con: source "$(dirname "$0")/lib.sh"
#
# DEMO_TARGET elige contra qué se ejecutan (las historias son las mismas):
#   compose (por defecto): la pila de Docker Compose (cluster "demo", sin mTLS)
#   lab                  : un cluster del lab de Strimzi, con la plataforma dentro (make governance), mTLS y ACLs.
#                          LAB_CLUSTER elige cuál: bss (por defecto) o cdr (fase 7, paso 7.1)
#
# Cada demostración es una historia corta: los pasos que daría una persona (tocar el SR, dar órdenes al coordinador,
# producir y consumir) y, después de cada paso, una comprobación de lo que el sistema ha publicado (check). Termina
# en ✅ si todas se cumplen. Los nombres llevan un sufijo por ejecución ($RUN): se puede repetir sin limpiar nada.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"; cd "$ROOT"
set -a; source .env; set +a

DEMO_TARGET="${DEMO_TARGET:-compose}"
if [ "$DEMO_TARGET" = lab ]; then
  KCTX="${KCTX:-$(KUBECONFIG="$ROOT/.lab/kubeconfig" kubectl config current-context)}"
  use_cluster() { # use_cluster <bss|cdr>: a partir de aquí, todo va contra ese cluster (su SR, su Kafka, su plataforma)
    CL=$1; CFG="/config/$CL.properties"
    case "$CL" in bss) SR="http://localhost:32181" ;; cdr) SR="http://localhost:32281" ;;
      *) echo "cluster $CL: el lab solo tiene bss y cdr" >&2; exit 2 ;; esac
    KC=(env KUBECONFIG="$ROOT/.lab/kubeconfig" kubectl --context "$KCTX" -n "$CL")
    BOOT="$CL-kafka-bootstrap.$CL.svc:9093"; }
  use_cluster "${LAB_CLUSTER:-bss}"
else
  CL=demo; SR="http://localhost:${DEMO_SR_PORT}"; CFG=/config/demo.properties
fi
export DEMO_TARGET
RUN="$(date +%s | tail -c 6)$RANDOM"
FAILS=0; CHECKS=0
mkdir -p .demo/readers .demo/outbox
bash demos/wait-ready.sh >/dev/null

# ---- presentación ------------------------------------------------------------------------------------------------

title() { echo; echo "════ $*"; }
step()  { echo; echo "── $*"; }

# ---- el Schema Registry (lo que haría el pipeline de un productor) ------------------------------------------------

compat() { # compat <subject> <FORWARD|BACKWARD|…>
  curl -sSf -X PUT -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
    --data "{\"compatibility\":\"$2\"}" "$SR/config/$1" >/dev/null; }

register() { # register <subject> <esquema en una línea>  → imprime el schema id
  local body="{\"schema\":\"${2//\"/\\\"}\"}" out
  out=$(curl -sS -X POST -H 'Content-Type: application/vnd.schemaregistry.v1+json' --data "$body" \
    "$SR/subjects/$1/versions")
  [[ "$out" =~ \"id\":([0-9]+) ]] || { echo "registro rechazado: $out" >&2; return 1; }
  echo "${BASH_REMATCH[1]}"; }

backward_change() { # backward_change <subject> <esquema>: la excepción BACKWARD (ventana abierta y cerrada) → id
  local id; compat "$1" BACKWARD; id=$(register "$1" "$2"); compat "$1" FORWARD; echo "$id"; }

# ---- la plataforma: órdenes de las personas y comprobaciones ----------------------------------------------------

# Las órdenes se dan dentro del coordinador, que ya está en marcha. En el lab, las comprobaciones (await) van por
# el checker, con su identidad de solo lectura: el coordinador no puede leer, por ejemplo, las notificaciones
avro() {
  local pod=coordinator; [ "$1" = await ] && pod=checker
  if [ "$DEMO_TARGET" = lab ]; then "${KC[@]}" exec "deploy/$pod" -- avro-rollout "$@" 2>&1 | grep -v SLF4J
  else docker compose exec -T coordinator avro-rollout "$@" 2>&1 | grep -v SLF4J; fi; }

reader() { # reader <nombre> <esquema>: deja un esquema de lector donde lo ve el coordinador → imprime su ruta allí
  if [ "$DEMO_TARGET" = lab ]; then
    echo "$2" | "${KC[@]}" exec -i deploy/coordinator -- sh -c "cat > /tmp/$1.avsc"; echo "/tmp/$1.avsc"
  else echo "$2" > ".demo/readers/$1.avsc"; echo "/demo/readers/$1.avsc"; fi; }

rollout() { # rollout <orden> clave=valor…  (imprime la salida del coordinador)
  avro rollout "$CFG" "$@" | grep -E "rolloutId|RECHAZADO|ack VERIFIED" || true; }

request() { # request clave=valor…  → imprime el rolloutId
  avro rollout "$CFG" request "$@" | sed -n 's/^rolloutId: //p' | head -1; }

check() { # check <qué> clave=valor…: espera a que lo publicado lo cumpla (await) y cuenta el resultado
  CHECKS=$((CHECKS + 1))
  local out; out=$(avro await "$CFG" "$@" || true)
  echo "$out" | grep -E "^(✅|❌|   visto)" | cut -c1-230 || echo "❌ $1 $2: await no respondió: $(echo "$out" | grep -m1 Exception)"
  [[ "$out" == "✅"* || "$out" == *$'\n✅'* ]] || FAILS=$((FAILS + 1)); }

check_none() { # check_none <qué> clave=valor…: NO hay nada publicado que lo cumpla (tras unos segundos), y lo cuenta.
  # Úsala después de un check del evento que se publica a la vez (p. ej. la clasificación, antes de mirar sus violaciones)
  CHECKS=$((CHECKS + 1))
  local out; out=$(avro await "$CFG" "$@" timeout=8 || true)
  if [[ "$out" == "✅"* || "$out" == *$'\n✅'* ]]; then
    echo "❌ hay $1 que no debería: $(echo "$out" | grep -m1 '^✅' | cut -c3-200)"; FAILS=$((FAILS + 1))
  elif [[ "$out" == *"no se cumplió"* ]]; then echo "✅ ningún $1 con $(echo "${@:2}" | cut -c1-150)"
  else echo "❌ $1: await no respondió: $(echo "$out" | grep -m1 Exception)"; FAILS=$((FAILS + 1)); fi; }

in_seconds() { # in_seconds <n>: fecha ISO-8601 dentro de n segundos (GNU o BSD date)
  date -u -d "+$1 seconds" +%Y-%m-%dT%H:%M:%SZ 2>/dev/null || date -u -v+"$1"S +%Y-%m-%dT%H:%M:%SZ; }

outbox() { # outbox <destinatario> <texto>: muestra la línea del buzón que lo contiene (lo que recibiría la persona)
  { if [ "$DEMO_TARGET" = lab ]; then "${KC[@]}" exec deploy/notifier -- cat "/outbox/$1.log" 2>/dev/null
    else cat ".demo/outbox/$1.log" 2>/dev/null; fi; } | grep -h "$2" | tail -1 | cut -c1-200 | sed 's/^/   📨 /' || true; }

# ---- tráfico en los tenant topics (productores y consumidores de verdad) -----------------------------------------

# En el lab: el toolbox (herramientas de Kafka) y el demo-client (productor Avro), ambos con mTLS (lab-admin)
topic() { # topic <nombre>: un tenant topic con 2 particiones
  if [ "$DEMO_TARGET" = lab ]; then
    "${KC[@]}" exec deploy/kafka-toolbox -- bin/kafka-topics.sh --bootstrap-server "$BOOT" \
      --command-config /tmp/client.properties --create --if-not-exists --topic "$1" --partitions 2 >/dev/null 2>&1
  else
    docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:19092 --create \
      --if-not-exists --topic "$1" --partitions 2 >/dev/null
  fi; }

# El subject de un tenant topic no sale del nombre del topic (<topic>-value lleva el tenant, el subject no): el productor
# usa el id directamente (use.schema.id), como hace un productor con el esquema ya resuelto
produce() { # produce <topic> <schema id> <n> <json con %d>: n mensajes Avro con ese esquema, como un productor real
  local i props=(--property value.schema.id="$2" --property use.schema.id="$2" --property auto.register.schemas=false
                 --property id.compatibility.strict=false)
  for i in $(seq 1 "$3"); do printf "$4\n" "$i"; done | if [ "$DEMO_TARGET" = lab ]; then
    "${KC[@]}" exec -i deploy/demo-client -- kafka-avro-console-producer --bootstrap-server "$BOOT" \
      --producer.config /tmp/client.properties --topic "$1" \
      --property schema.registry.url=http://schema-registry:8081 "${props[@]}" >/dev/null 2>&1
  else
    docker compose exec -T schema-registry kafka-avro-console-producer --bootstrap-server kafka:19092 --topic "$1" \
      --property schema.registry.url=http://localhost:8081 "${props[@]}" >/dev/null 2>&1
  fi; }

up_to_date() { # up_to_date <topic> <group>: el group tiene offsets confirmados en el topic y ninguna partición con lag
  local out
  if [ "$DEMO_TARGET" = lab ]; then
    out=$("${KC[@]}" exec deploy/kafka-toolbox -- bin/kafka-consumer-groups.sh --bootstrap-server "$BOOT" \
      --command-config /tmp/client.properties --describe --group "$2" 2>/dev/null) || true
  else
    out=$(docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:19092 \
      --describe --group "$2" 2>/dev/null) || true
  fi
  echo "$out" | awk -v t="$1" '$2 == t { rows++; if ($6 != "0") behind = 1 } END { exit !(rows > 0 && !behind) }'; }

consume() { # consume <topic> <group>: el group lee lo que haya y confirma sus offsets (queda al día)
  # Un consumidor que tarda en unirse al group (un runner lento) termina por --timeout-ms sin leer ni confirmar nada, y el
  # lineage no ve el group: se comprueba que ha quedado al día y, si no, se repite con más plazo (docs/diario/08, fase 10)
  local n
  for n in 1 2 3; do
    if [ "$DEMO_TARGET" = lab ]; then
      "${KC[@]}" exec deploy/kafka-toolbox -- bin/kafka-console-consumer.sh --bootstrap-server "$BOOT" \
        --consumer.config /tmp/client.properties --topic "$1" --group "$2" --from-beginning \
        --timeout-ms $((5000 * n)) >/dev/null 2>&1 || true
    else
      docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:19092 \
        --topic "$1" --group "$2" --from-beginning --timeout-ms $((5000 * n)) >/dev/null 2>&1 || true
    fi
    up_to_date "$1" "$2" && return 0
    echo "   ⚠ $2 no ha quedado al día en $1 (intento $n de 3)"
  done
  return 0; }

# ---- final ---------------------------------------------------------------------------------------------------------

finish() {
  echo
  if [ "$FAILS" -eq 0 ]; then echo "✅ $(basename "$0" .sh) ($DEMO_TARGET): $CHECKS comprobaciones cumplidas"
  else echo "❌ $(basename "$0" .sh) ($DEMO_TARGET): $FAILS de $CHECKS comprobaciones sin cumplir"; exit 1; fi; }
