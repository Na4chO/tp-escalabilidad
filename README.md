# Wikipedia Article Analysis

Sistema distribuido que procesa artículos de Wikipedia en inglés y francés y responde cinco consultas sobre su contenido y metadatos. Atiende varios clientes a la vez, escala agregando réplicas de cada etapa y tolera la caída de sus nodos.

## Consultas

1. **Artículos en inglés hasta 2020:** URL y fecha de modificación de los artículos en inglés modificados hasta 2020 inclusive.
2. **Artículos con secciones biográficas:** nombre, URL e imagen (bytes) de los artículos hasta 2020 inclusive que tienen una sección "biography" o "biographie".
3. **Vocabulario compartido:** palabras que aparecen tanto en algún artículo en inglés como en alguno en francés.
4. **Palabras más frecuentes en los resúmenes:** top 20 de pares (palabra, cantidad) entre todos los abstracts. Cada palabra cuenta una sola vez por abstract y se excluyen las stopwords.
5. **Artículos recientes con resúmenes extensos:** URL y cantidad de palabras de los artículos desde 2021 cuyo abstract supera el promedio de palabras de los abstracts hasta 2020 inclusive.

## Arquitectura

- **Cliente:** lee los `.parquet` de `data/`, envía los artículos al server por TCP y escribe los resultados en`output/client_run_<i>/query<N>.csv`.
- **Server:** recibe a los clientes, reparte los artículos en el pipeline y le devuelve a cada cliente sus resultados. Cada cliente tiene su propia cola de resultados en RabbitMQ, así que un cliente lento no frena a los demás. Si un cliente no envía nada en `CLIENT_TIMEOUT` o no lee sus resultados en `CLIENT_WRITE_TIMEOUT`, se lo termina y se libera su estado en todos los nodos.
- **Pipeline:** `metadata_filter`, `image_fetcher`, `abstract_preprocessing`, `frequency_collector`,
  `top_aggregator`, `average_calculator` y `abstract_word_counter`, conectados por RabbitMQ. Cada nodo persiste su estado en un volumen propio, para retomarlo si se cae.
- **Watchdogs:** tres réplicas que eligen un líder. El líder chequea por UDP a los nodos del pipeline y a los otros watchdogs, y vuelve a levantar con `docker start` a los que dejan de responder.
- **Chaos monkey:** mata contenedores del pipeline y watchdogs para probar la tolerancia a fallas.

El detalle de la arquitectura está en `Informe_Grupo29.pdf`.

## Requisitos

- Docker con el plugin `docker compose`.
- Python 3 y `curl`, para generar el compose y descargar el dataset.
- Go 1.24, solo para `make check` y `make build`. El sistema se compila dentro de las imágenes de Docker.

## Dataset

```bash
scripts/download_data.sh [fracción]
```

Descarga de Kaggle una fracción del dataset `wikimedia-foundation/wikipedia-structured-contents` en `data/`,
manteniendo la proporción de cada idioma. La fracción por defecto es `0.25`; por ejemplo, `0.5` descarga la mitad.
Los archivos que ya están en `data/` no se vuelven a bajar.

Los clientes envían **todos** los `.parquet` de `data/`, y la verificación calcula los resultados esperados a partir
de esos mismos archivos.

## Inicio rápido

```bash
make test           # levanta el sistema, corre 3 clientes, verifica los resultados y baja todo
make test N=5       # lo mismo con 5 clientes
make chaos-test     # lo mismo, matando nodos de a uno durante la corrida
```

Al final imprime `Clients: OK|FAIL` y `Verification: OK|FAIL`, y el comando falla si alguno de los dos falla.

## Comandos del Makefile

### Pruebas completas

| Comando | Qué hace |
|---|---|
| `make test` | Levanta el sistema, corre `N` clientes en paralelo y espera a que terminen. Después verifica los resultados contra los esperados y baja todo, **borrando el estado de los nodos** (`down -v`). |
| `make test CHAOS=interval` | Igual que `make test`, con el chaos monkey en modo `interval`. |
| `make test CHAOS=massive` | Igual que `make test`, con el chaos monkey en modo `massive`. |
| `make chaos-test` | Atajo de `make test CHAOS=interval`. |
| `make chaos-massive-test` | Atajo de `make test CHAOS=massive`. |

Con el chaos monkey activo, antes de verificar se imprime un resumen de qué contenedores mató.

### Ejecución paso a paso

| Comando | Qué hace |
|---|---|
| `make system` | Borra `output/client_run_*`, levanta el sistema y sigue los logs del server. Ctrl+C deja de seguir los logs, pero el sistema sigue arriba. |
| `make up` | Igual que `make system`, pero sigue los logs de todos los servicios y no borra las salidas anteriores. |
| `make clients` | Lanza `N` clientes en paralelo contra el sistema levantado, sin esperar a que terminen. |
| `make client ID=<i>` | Corre un único cliente en primer plano, con su salida en `output/client_run_<i>`. |
| `make verify` | Compara `output/client_run_0` … `output/client_run_<N-1>` con los resultados esperados. |
| `make logs` | Muestra los logs de todos los servicios. |
| `make down` | Baja el sistema y borra los volúmenes con el estado de los nodos. |

Ejemplo de una corrida manual:

```bash
make system          # terminal 1
make clients N=3     # terminal 2
make verify N=3      # cuando terminan los clientes
make down
```

### Chaos monkey sobre un sistema levantado

| Comando | Qué hace |
|---|---|
| `make chaos` | Arranca el chaos monkey en modo `interval`. |
| `make chaos-massive` | Arranca el chaos monkey en modo `massive`. |
| `make chaos-stop` | Lo detiene, imprime el resumen de lo que mató y elimina su contenedor. |

### Desarrollo

| Comando | Qué hace |
|---|---|
| `make check` | Corre `gofmt`, `go vet` y los tests de Go. |
| `make build` | Compila todos los binarios en `src/bin`. |
| `make compose` | Regenera `docker-compose.yaml` (ver [Escalar el sistema](#escalar-el-sistema)). |

### Variables del Makefile

| Variable | Default | Uso |
|---|---|---|
| `N` | `3` | Cantidad de clientes en `test`, `clients` y `verify`. |
| `ID` | `0` | Número del cliente en `make client`. |
| `CHAOS` | `off` | Modo del chaos monkey en `make test`: `off`, `interval` o `massive`. |
| `BATCH_SIZE` | `100` | Máximo de ítems por mensaje, en `make compose`. |
| `METADATA_FILTER`, `ABSTRACT_PREPROCESSING`, `FREQUENCY_COLLECTOR`, `TOP_AGGREGATOR`, `AVERAGE_CALCULATOR`, `WORD_COUNTER` | `3` | Réplicas de cada etapa, en `make compose`. |

## Chaos monkey

El chaos monkey mata contenedores con `docker kill`, es decir, sin darles tiempo a cerrarse. Sus objetivos son
todos los nodos del pipeline y los watchdogs, agrupados por tipo de nodo (`metadata_filter`, `watchdog`, etc.).
Nunca mata al server, a RabbitMQ ni a los clientes. Antes de elegir a quién matar, chequea por UDP qué miembros de
cada grupo están vivos.

### Modos

- **`off`:** no mata nada. Es el modo por defecto.
- **`interval`:** después de `CHAOS_DELAY`, mata un contenedor cada un tiempo aleatorio entre `CHAOS_MIN_INTERVAL`
  y `CHAOS_MAX_INTERVAL`. En cada caída elige un grupo al azar y, dentro de él, un miembro vivo al azar. Siempre
  deja al menos un watchdog vivo. Los grupos del pipeline sí pueden quedar sin ningún miembro vivo hasta que los
  watchdogs los levanten.
- **`massive`:** después de `CHAOS_DELAY`, mata a la vez a todos los objetivos vivos menos un watchdog elegido al
  azar. Espera a que todos vuelvan a estar vivos, espera `CHAOS_MASSIVE_INTERVAL` y repite el ciclo.

### Configuración

Se configura con variables de entorno al correr `make`. Por ejemplo:

```bash
CHAOS_SEED=42 CHAOS_MIN_INTERVAL=5s CHAOS_MAX_INTERVAL=8s make chaos-test
CHAOS_EXCLUDE=watchdog_0,watchdog_1,watchdog_2 make chaos-test
CHAOS_DELAY=60s CHAOS_MASSIVE_INTERVAL=2m make chaos-massive-test
```

| Variable | Default | Qué controla |
|---|---|---|
| `CHAOS_DELAY` | `20s` | Espera antes de la primera caída. |
| `CHAOS_MIN_INTERVAL` | `10s` | Mínimo entre caídas, en modo `interval`. |
| `CHAOS_MAX_INTERVAL` | `15s` | Máximo entre caídas, en modo `interval`. No puede ser menor que el mínimo. |
| `CHAOS_MASSIVE_INTERVAL` | `1m` | Espera entre una caída masiva y la siguiente, contada desde que todos volvieron a estar vivos. |
| `CHAOS_EXCLUDE` | (vacío) | Contenedores que no se matan, separados por comas, por ejemplo `top_aggregator_0,watchdog_1`. |
| `CHAOS_SEED` | aleatoria | Semilla de las elecciones aleatorias. Con la misma semilla se repite la misma secuencia de elecciones, aunque los tiempos de la corrida pueden cambiar el resultado. |

El modo lo fija el comando (`make chaos`, `make chaos-massive` o la variable `CHAOS` de `make test`), no
`CHAOS_MODE`.

## Escalar el sistema

`docker-compose.yaml` se genera con `scripts/generate_compose.py`. Para cambiar la cantidad de réplicas:

```bash
make compose METADATA_FILTER=5 FREQUENCY_COLLECTOR=4 WORD_COUNTER=2
make test
```

`make compose` usa los defaults del Makefile (3 réplicas de cada etapa y `BATCH_SIZE=100`) para todo lo que no se
indique. El script también se puede correr directo (`python3 scripts/generate_compose.py --help`), pero sus
defaults son otros: 1 réplica y lotes de 1 ítem.

Hay una sola instancia del server y de RabbitMQ, dos `image_fetcher` y tres watchdogs.

## Constantes configurables

Estas constantes están en `scripts/generate_compose.py`. Después de cambiarlas hay que correr `make compose`.

| Constante | Valor | Qué controla |
|---|---|---|
| `IMAGE_FETCHERS` | `2` | Réplicas de `image_fetcher`. |
| `DOWNLOAD_RATE_MBPS` | `25` | Límite de ancho de banda de cada `image_fetcher` para bajar imágenes de Wikimedia. |
| `TOP_SIZE` | `20` | Tamaño del top de la consulta 4. |
| `SNAPSHOT_INTERVAL` | `100` | Lotes de un cliente que un nodo escribe en su WAL antes de reemplazarlos por un snapshot. |
| `WATCHDOGS` | `3` | Réplicas de watchdog. |
| `HEALTH_PORT` | `9000` | Puerto UDP donde cada nodo responde los chequeos de los watchdogs. |
| `ELECTION_PORT` | `9001` | Puerto UDP de la elección de líder entre watchdogs. |
| `CHAOS_DEFAULTS` | | Defaults de las variables del chaos monkey. |

En la función `generate` del mismo script están los timeouts del server:

| Variable | Valor | Qué controla |
|---|---|---|
| `CLIENT_TIMEOUT` | `10m` | Tiempo máximo que el server espera cada mensaje del cliente hasta su EOF. Si vence, termina al cliente. |
| `CLIENT_WRITE_TIMEOUT` | `30s` | Tiempo máximo para escribirle a un cliente cada paquete de resultados. Si vence, el cliente no está leyendo y se lo termina. |

Los watchdogs también aceptan `POLL_INTERVAL` (`2s`), `MAX_FAILURES` (`5`) y `REVIVE_GRACE` (`10s`). Hoy el compose
no los define, así que usan esos defaults.

## Salidas

- `output/client_run_<i>/query<N>.csv`: resultados de cada consulta para el cliente `i`.
- `output/expected/`: resultados esperados que genera `make verify` a partir de `data/`.
