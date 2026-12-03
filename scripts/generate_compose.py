import argparse

IMAGE_FETCHERS = 2
DOWNLOAD_RATE_MBPS = 25
TOP_SIZE = 20
MOM = ["MOM_HOST=rabbitmq", "MOM_PORT=5672"]
HEALTH_PORT = 9000
STATE_DIR = "/state"
SNAPSHOT_INTERVAL = 100
ELECTION_PORT = 9001
WATCHDOGS = 3
WATCHDOG_PREFIX = "watchdog"
USER_AGENT = "SistemasDistribuidos-Grupo29/1.0 (https://github.com/Na4chO/tp-escalabilidad)"
CHAOS_DEFAULTS = {
    "CHAOS_MODE": "off",
    "CHAOS_MIN_INTERVAL": "10s",
    "CHAOS_MAX_INTERVAL": "15s",
    "CHAOS_DELAY": "20s",
    "CHAOS_EXCLUDE": "",
    "CHAOS_SEED": "",
}


def service(name, node, environment, extra=""):
    lines = [
        f"  {name}:",
        "    build:",
        "      context: ./src",
        f"      dockerfile: article_processing_system/{node}/Dockerfile",
        f"    container_name: {name}",
        "    depends_on:",
        "      rabbitmq:",
        "        condition: service_healthy",
        "    environment:",
    ] + [f"      - {variable}" for variable in environment]
    return "\n".join(lines) + extra + "\n"


def replicas(node, amount, environment):
    return [service(f"{node}_{i}", node, [*environment(i), f"HEALTH_PORT={HEALTH_PORT}", f"STATE_DIR={STATE_DIR}",
                                          f"INSTANCES={amount}", f"SNAPSHOT_INTERVAL={SNAPSHOT_INTERVAL}"],
                    extra=f"\n    volumes:\n      - {node}_{i}_state:{STATE_DIR}")
            for i in range(amount)]


def container_names(services):
    return [s.split(":", 1)[0].strip() for s in services]


def watchdogs(nodes):
    return [watchdog(i, nodes) for i in range(WATCHDOGS)]


def watchdog(i, nodes):
    name = f"{WATCHDOG_PREFIX}_{i}"
    lines = [
        f"  {name}:",
        "    build:",
        "      context: ./src",
        "      dockerfile: watchdog/Dockerfile",
        f"    container_name: {name}",
        "    volumes:",
        "      - /var/run/docker.sock:/var/run/docker.sock",
        "    depends_on:",
        "      rabbitmq:",
        "        condition: service_healthy",
    ] + [line for name in nodes for line in (f"      {name}:", "        condition: service_started")] + [
        "    environment:",
        f"      - ID={i}",
        f"      - WATCHDOG_AMOUNT={WATCHDOGS}",
        f"      - WATCHDOG_PREFIX={WATCHDOG_PREFIX}",
        f"      - HEALTH_PORT={HEALTH_PORT}",
        f"      - ELECTION_PORT={ELECTION_PORT}",
        f"      - NODES={','.join(nodes)}",
    ]
    return "\n".join(lines) + "\n"


def chaos_monkey(targets):
    lines = [
        "  chaos_monkey:",
        "    build:",
        "      context: ./src",
        "      dockerfile: chaos_monkey/Dockerfile",
        "    container_name: chaos_monkey",
        "    profiles:",
        "      - chaos",
        "    volumes:",
        "      - /var/run/docker.sock:/var/run/docker.sock",
        "    depends_on:",
    ] + [line for name in targets for line in (f"      {name}:", "        condition: service_started")] + [
        "    environment:",
        f"      - HEALTH_PORT={HEALTH_PORT}",
        f"      - CHAOS_TARGETS={','.join(targets)}",
    ] + [f"      - {variable}=${{{variable}:-{default}}}" for variable, default in CHAOS_DEFAULTS.items()]
    return "\n".join(lines) + "\n"

def generate(args):
    node = [*MOM, f"BATCH_SIZE={args.batch_size}"]
    server = [
        service("server", "server",
                ["SERVER_HOST=0.0.0.0", "SERVER_PORT=5678", *node, "SERVER_ID=1",
                 f"METADATA_FILTER_COUNT={args.metadata_filter}",
                 f"ABSTRACT_PREPROCESSING_COUNT={args.abstract_preprocessing}",
                 "CLIENT_TIMEOUT=${CLIENT_TIMEOUT:-10m}",
                 "TIMEOUT_CHECK_INTERVAL=${TIMEOUT_CHECK_INTERVAL:-30s}",
                 "CLIENT_WRITE_TIMEOUT=30s"],
                extra='\n    ports:\n      - "5678:5678"'
                      '\n    healthcheck:'
                      '\n      test: ["CMD-SHELL", "netstat -ltn | grep -q :5678"]'
                      '\n      interval: 2s'
                      '\n      timeout: 2s'
                      '\n      retries: 30'),
    ]
    pipeline = [
        *replicas("metadata_filter", args.metadata_filter,
                  lambda i: [*node, f"INSTANCE_ID={i}", f"IMAGE_FETCHER_COUNT={IMAGE_FETCHERS}"]),
        *replicas("image_fetcher", IMAGE_FETCHERS,
                  lambda i: [*node, f"WIKIMEDIA_USER_AGENT={USER_AGENT}", "IMAGE_CACHE_SIZE=100", f"PARTITION={i}",
                             f"DOWNLOAD_RATE_MBPS={DOWNLOAD_RATE_MBPS}"]),
        *replicas("abstract_preprocessing", args.abstract_preprocessing,
                  lambda i: [*node, f"INSTANCE_ID={i}", f"FREQUENCY_COLLECTOR_AMOUNT={args.frequency_collector}",
                             f"AVERAGE_CALCULATOR_AMOUNT={args.average_calculator}",
                             f"WORD_COUNTER_AMOUNT={args.word_counter}"]),
        *replicas("frequency_collector", args.frequency_collector,
                  lambda i: [*node, f"TOP_SIZE={TOP_SIZE}", f"ID={i}", f"TOP_AGGREGATOR_AMOUNT={args.top_aggregator}"]),
        *replicas("top_aggregator", args.top_aggregator,
                  lambda i: [*node, f"TOP_SIZE={TOP_SIZE}", f"ID={i}"]),
        *replicas("average_calculator", args.average_calculator,
                  lambda i: [*node, f"ID={i}"]),
        *replicas("abstract_word_counter", args.word_counter, lambda i: [*node, f"INSTANCE_ID={i}"]),
    ]
    watchdog_services = watchdogs(container_names(pipeline))
    chaos_targets = container_names(pipeline) + container_names(watchdog_services)
    services = [*server, *pipeline, *watchdog_services, chaos_monkey(chaos_targets), RABBITMQ]
    volumes = [f"  {name}_state:" for name in container_names(pipeline)]
    return "services:\n" + "\n".join(services) + "\nvolumes:\n" + "\n".join(volumes) + "\n"


RABBITMQ = """  rabbitmq:
    build:
      context: ./src/rabbitmq
      dockerfile: Dockerfile
    container_name: rabbitmq
    environment:
      - RABBITMQ_LOG_LEVELS=error
    healthcheck:
      interval: 5s
      retries: 10
      start_period: 50s
      test: rabbitmq-diagnostics check_port_connectivity
      timeout: 3s
    ports:
      - 5672:5672
      - 15672:15672
"""

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Generates docker-compose.yaml")
    for node in ["metadata-filter", "abstract-preprocessing", "frequency-collector", "top-aggregator",
                 "average-calculator", "word-counter"]:
        parser.add_argument(f"--{node}", type=int, default=1, help="instances (default 1)")
    parser.add_argument("--batch-size", type=int, default=1, help="max items per message (default 1)")
    parser.add_argument("--output", default="docker-compose.yaml")
    args = parser.parse_args()

    compose = generate(args)
    with open(args.output, "w") as file:
        file.write(compose)
    print(f"{args.output}: batch_size={args.batch_size} metadata_filter={args.metadata_filter} abstract_preprocessing={args.abstract_preprocessing} "
          f"frequency_collector={args.frequency_collector} top_aggregator={args.top_aggregator} average_calculator={args.average_calculator} "
          f"abstract_word_counter={args.word_counter} image_fetcher={IMAGE_FETCHERS}")
