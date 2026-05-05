#!/usr/bin/env python3
"""Generic event-driven simulator for networks of G/G/c/K queues.

The simulator reads the full network topology from YAML and runs a
discrete-event simulation using a Future Event List implemented with heapq.
Only Python's standard library and PyYAML are required.
"""

from __future__ import annotations

import argparse
import heapq
import random
from collections import defaultdict
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Optional

try:
    import yaml
except ImportError as exc:  # pragma: no cover - exercised only without PyYAML
    raise SystemExit(
        "PyYAML is required. Install it with: python3 -m pip install PyYAML"
    ) from exc


EXTERNAL_ARRIVAL = "external_arrival"
INTERNAL_ARRIVAL = "internal_arrival"
EXTERNAL_TIMER = "external_timer"
DEPARTURE = "departure"
ROUTE = "route"


class RandomBudgetExhausted(RuntimeError):
    """Raised when an event tries to consume random numbers after the limit."""


class RandomStream:
    """Small wrapper that counts every random number consumed by the DES."""

    def __init__(self, seed: Optional[int], limit: int) -> None:
        if limit <= 0:
            raise ValueError("random_limit must be positive.")
        self._rng = random.Random(seed)
        self.limit = limit
        self.used = 0

    def random(self) -> float:
        """Consume exactly one random number in [0, 1)."""

        if self.used >= self.limit:
            raise RandomBudgetExhausted("Random number budget exhausted.")
        self.used += 1
        return self._rng.random()

    def uniform(self, a: float, b: float) -> float:
        """Sample U(a, b), consuming exactly one random number."""

        if b < a:
            raise ValueError(f"Invalid uniform range: min={a}, max={b}.")
        return a + (b - a) * self.random()


@dataclass(order=True)
class Event:
    """Future Event List item ordered by event time and insertion sequence."""

    time: float
    sequence: int
    event_type: str = field(compare=False)
    queue_name: Optional[str] = field(default=None, compare=False)
    payload: dict[str, Any] = field(default_factory=dict, compare=False)


@dataclass(frozen=True)
class UniformRange:
    minimum: float
    maximum: float


@dataclass(frozen=True)
class Route:
    target: Optional[str]
    probability: float


class Queue:
    """Represents one G/G/c/K queue.

    The state is the total number of customers in the system:
    customers being served plus customers waiting in line. Therefore, for
    G/G/2/5, at most five customers can be inside the queueing system.
    """

    def __init__(
        self,
        name: str,
        servers: int,
        capacity: Optional[int],
        service_range: UniformRange,
        arrival_range: Optional[UniformRange] = None,
        first_arrival: Optional[float] = None,
        routing: Optional[list[Route]] = None,
    ) -> None:
        if servers <= 0:
            raise ValueError(f"Queue {name}: servers must be positive.")
        if capacity is not None and capacity <= 0:
            raise ValueError(f"Queue {name}: capacity must be positive or infinite.")

        self.name = name
        self.servers = servers
        self.capacity = capacity
        self.service_range = service_range
        self.arrival_range = arrival_range
        self.first_arrival = first_arrival
        self.routing = routing or []

        # Dynamic state.
        self.customers = 0
        self.busy_servers = 0

        # Statistics.
        self.state_times: dict[int, float] = defaultdict(float)
        self.state_times[0] = 0.0
        self.losses = 0
        self.max_state_seen = 0

    @property
    def is_external_source(self) -> bool:
        return self.arrival_range is not None and self.first_arrival is not None

    @property
    def label(self) -> str:
        capacity = "inf" if self.capacity is None else str(self.capacity)
        return f"G/G/{self.servers}/{capacity}"

    def record_elapsed_time(self, elapsed: float) -> None:
        """Accumulate how long the queue remained in its current state."""

        if elapsed < -1e-12:
            raise ValueError("Simulation time moved backwards.")
        if elapsed > 0.0:
            self.state_times[self.customers] += elapsed

    def has_capacity(self) -> bool:
        return self.capacity is None or self.customers < self.capacity

    def receive_customer(self, simulator: "Simulator") -> None:
        """Process an arrival from either outside the network or another queue."""

        if not self.has_capacity():
            self.losses += 1
            return

        self.customers += 1
        self.max_state_seen = max(self.max_state_seen, self.customers)
        self._start_service_if_possible(simulator)

    def complete_service(self, simulator: "Simulator") -> None:
        """Process a service completion and free one server."""

        if self.customers <= 0 or self.busy_servers <= 0:
            raise RuntimeError(f"Queue {self.name}: invalid departure event.")

        self.customers -= 1
        self.busy_servers -= 1

        # If there is a waiting customer, the freed server immediately starts
        # another service. This service-time generation consumes one random.
        self._start_service_if_possible(simulator)

        # Routing is modeled as its own zero-delay event so that the routing
        # decision consumes exactly one random number when that event is handled.
        if self.routing:
            simulator.schedule(simulator.now, ROUTE, self.name)

    def select_route(self, random_stream: RandomStream) -> Optional[str]:
        """Choose the next queue or system exit, consuming one random number."""

        if not self.routing:
            return None

        u = random_stream.random()
        cumulative = 0.0
        for route in self.routing:
            cumulative += route.probability
            if u < cumulative:
                return route.target
        return None  # Implicit exit when probabilities sum to less than 1.

    def sample_interarrival(self, random_stream: RandomStream) -> float:
        if self.arrival_range is None:
            raise RuntimeError(f"Queue {self.name}: no external arrival distribution.")
        return random_stream.uniform(
            self.arrival_range.minimum, self.arrival_range.maximum
        )

    def _start_service_if_possible(self, simulator: "Simulator") -> None:
        """Start service for one waiting customer if a server is available."""

        waiting_customers = self.customers - self.busy_servers
        if waiting_customers <= 0 or self.busy_servers >= self.servers:
            return

        self.busy_servers += 1
        service_time = simulator.random_stream.uniform(
            self.service_range.minimum, self.service_range.maximum
        )
        simulator.schedule(simulator.now + service_time, DEPARTURE, self.name)


class Simulator:
    """Coordinates the DES, the queues, the Future Event List and statistics."""

    def __init__(self, queues: dict[str, Queue], random_stream: RandomStream) -> None:
        if not queues:
            raise ValueError("The model must define at least one queue.")

        self.queues = queues
        self.random_stream = random_stream
        self.now = 0.0
        self._last_statistics_update = 0.0
        self._event_sequence = 0
        self._fel: list[Event] = []

    @classmethod
    def from_yaml(
        cls,
        path: str | Path,
        *,
        seed_override: Optional[int] = None,
        limit_override: Optional[int] = None,
        first_arrival_overrides: Optional[dict[str, float]] = None,
    ) -> "Simulator":
        model = load_yaml(path)
        normalized = normalize_model(model)

        simulation_cfg = normalized.get("simulation", {})
        seed = seed_override
        if seed is None:
            seed = simulation_cfg.get("seed")
        random_limit = (
            limit_override
            if limit_override is not None
            else int(simulation_cfg.get("random_limit", 100_000))
        )

        queues = build_queues(normalized)

        for queue_name, first_time in (first_arrival_overrides or {}).items():
            if queue_name not in queues:
                raise ValueError(f"Unknown queue in first-arrival override: {queue_name}")
            queues[queue_name].first_arrival = first_time

        simulator = cls(queues, RandomStream(seed=seed, limit=random_limit))
        simulator._schedule_initial_arrivals()
        return simulator

    def schedule(
        self,
        time: float,
        event_type: str,
        queue_name: Optional[str] = None,
        payload: Optional[dict[str, Any]] = None,
    ) -> None:
        if time < self.now - 1e-12:
            raise ValueError("Cannot schedule an event in the past.")

        self._event_sequence += 1
        event = Event(
            time=float(time),
            sequence=self._event_sequence,
            event_type=event_type,
            queue_name=queue_name,
            payload=payload or {},
        )
        heapq.heappush(self._fel, event)

    def run(self) -> None:
        """Run until exactly random_stream.limit random numbers are consumed."""

        while self.random_stream.used < self.random_stream.limit:
            if not self._fel:
                raise RuntimeError(
                    "Future Event List became empty before consuming "
                    f"{self.random_stream.limit} random numbers."
                )

            event = heapq.heappop(self._fel)
            self._advance_time(event.time)
            self._process_event(event)

        if self.random_stream.used != self.random_stream.limit:
            raise AssertionError("Simulation stopped with an invalid random count.")

    def state_probabilities(self, queue: Queue) -> dict[int, float]:
        if self.now <= 0.0:
            return {state: 0.0 for state in queue.state_times}
        states = self.states_to_print(queue)
        return {state: queue.state_times.get(state, 0.0) / self.now for state in states}

    def states_to_print(self, queue: Queue) -> list[int]:
        if queue.capacity is None:
            last_state = max(queue.max_state_seen, max(queue.state_times.keys()))
        else:
            last_state = queue.capacity
        return list(range(last_state + 1))

    def print_report(self) -> None:
        print()
        print("RESULTADO DA SIMULACAO")
        print("=" * 78)
        print(f"Tempo global da simulacao : {self.now:.6f}")
        print(f"Numeros aleatorios usados : {self.random_stream.used}")
        print(f"Eventos pendentes na FEL  : {len(self._fel)}")
        print("=" * 78)

        for queue in self.queues.values():
            print()
            print(f"Fila {queue.name} ({queue.label})")
            print(f"Perdas: {queue.losses}")
            print(format_queue_table(self, queue))

    def _schedule_initial_arrivals(self) -> None:
        for queue in self.queues.values():
            if queue.is_external_source:
                self.schedule(float(queue.first_arrival), EXTERNAL_ARRIVAL, queue.name)

    def _advance_time(self, new_time: float) -> None:
        elapsed = new_time - self._last_statistics_update
        for queue in self.queues.values():
            queue.record_elapsed_time(elapsed)
        self.now = new_time
        self._last_statistics_update = new_time

    def _process_event(self, event: Event) -> None:
        if event.queue_name is None:
            raise RuntimeError(f"Event {event.event_type} has no queue.")
        queue = self.queues[event.queue_name]

        if event.event_type == EXTERNAL_ARRIVAL:
            queue.receive_customer(self)
            self.schedule(self.now, EXTERNAL_TIMER, queue.name)
        elif event.event_type == INTERNAL_ARRIVAL:
            queue.receive_customer(self)
        elif event.event_type == EXTERNAL_TIMER:
            interval = queue.sample_interarrival(self.random_stream)
            self.schedule(self.now + interval, EXTERNAL_ARRIVAL, queue.name)
        elif event.event_type == DEPARTURE:
            queue.complete_service(self)
        elif event.event_type == ROUTE:
            target = queue.select_route(self.random_stream)
            if target is not None:
                self.schedule(self.now, INTERNAL_ARRIVAL, target)
        else:
            raise RuntimeError(f"Unknown event type: {event.event_type}")


def format_queue_table(simulator: Simulator, queue: Queue) -> str:
    """Build a fixed-width table with accumulated times and probabilities."""

    headers = ("Estado", "Tempo acumulado", "Probabilidade")
    rows = []
    probabilities = simulator.state_probabilities(queue)
    for state in simulator.states_to_print(queue):
        rows.append(
            (
                str(state),
                f"{queue.state_times.get(state, 0.0):.6f}",
                f"{probabilities.get(state, 0.0):.8f}",
            )
        )

    widths = [
        max(len(headers[index]), *(len(row[index]) for row in rows))
        for index in range(len(headers))
    ]
    rule = "+" + "+".join("-" * (width + 2) for width in widths) + "+"
    lines = [rule]
    lines.append(
        "| "
        + " | ".join(headers[index].ljust(widths[index]) for index in range(3))
        + " |"
    )
    lines.append(rule)
    for row in rows:
        lines.append(
            "| "
            + " | ".join(row[index].rjust(widths[index]) for index in range(3))
            + " |"
        )
    lines.append(rule)
    return "\n".join(lines)


def load_yaml(path: str | Path) -> dict[str, Any]:
    """Load YAML and tolerate the legacy !PARAMETERS tag used by older models."""

    class Loader(yaml.SafeLoader):
        pass

    def construct_parameters(loader: yaml.SafeLoader, node: yaml.nodes.Node) -> Any:
        return loader.construct_mapping(node, deep=True)

    Loader.add_constructor("!PARAMETERS", construct_parameters)

    with Path(path).open("r", encoding="utf-8") as stream:
        data = yaml.load(stream, Loader=Loader)
    if not isinstance(data, dict):
        raise ValueError("YAML root must be a mapping.")
    return data


def normalize_model(model: dict[str, Any]) -> dict[str, Any]:
    """Normalize the preferred schema and the legacy schema into one shape."""

    if "network" in model:
        return normalize_legacy_model(model)
    return model


def normalize_legacy_model(model: dict[str, Any]) -> dict[str, Any]:
    """Convert the format used by the original Java example into this schema."""

    queues_cfg: dict[str, Any] = {}
    arrivals = model.get("arrivals", {}) or {}

    for name, cfg in (model.get("queues", {}) or {}).items():
        queue_cfg: dict[str, Any] = {
            "servers": cfg["servers"],
            "capacity": cfg.get("capacity"),
            "service": [cfg["minService"], cfg["maxService"]],
            "routing": [],
        }
        if "minArrival" in cfg and "maxArrival" in cfg:
            queue_cfg["arrival"] = [cfg["minArrival"], cfg["maxArrival"]]
        if name in arrivals:
            queue_cfg["first_arrival"] = arrivals[name]
        queues_cfg[name] = queue_cfg

    for route in model.get("network", []) or []:
        source = route["source"]
        queues_cfg[source].setdefault("routing", []).append(
            {"target": route.get("target"), "probability": route["probability"]}
        )

    return {
        "simulation": {
            "random_limit": int(model.get("rndnumbersPerSeed", 100_000)),
            "seed": first_seed(model.get("seeds")),
        },
        "queues": queues_cfg,
    }


def first_seed(seeds: Any) -> Optional[int]:
    if isinstance(seeds, list) and seeds:
        return int(seeds[0])
    return None


def build_queues(model: dict[str, Any]) -> dict[str, Queue]:
    queues_cfg = model.get("queues")
    if not isinstance(queues_cfg, dict):
        raise ValueError("The YAML model must define a 'queues' mapping.")

    queues: dict[str, Queue] = {}
    for name, cfg in queues_cfg.items():
        if not isinstance(cfg, dict):
            raise ValueError(f"Queue {name}: configuration must be a mapping.")

        queues[name] = Queue(
            name=name,
            servers=int(cfg["servers"]),
            capacity=parse_capacity(cfg.get("capacity")),
            service_range=parse_range(cfg, "service", "minService", "maxService"),
            arrival_range=parse_optional_arrival_range(cfg),
            first_arrival=parse_optional_float(cfg.get("first_arrival")),
            routing=parse_routes(cfg.get("routing", [])),
        )

    validate_routes(queues)
    return queues


def parse_capacity(value: Any) -> Optional[int]:
    if value is None:
        return None
    if isinstance(value, str):
        if value.lower() in {"inf", "infinite", "infinity", "none", "null"}:
            return None
    return int(value)


def parse_optional_float(value: Any) -> Optional[float]:
    return None if value is None else float(value)


def parse_optional_arrival_range(cfg: dict[str, Any]) -> Optional[UniformRange]:
    if "arrival" in cfg:
        return parse_range(cfg, "arrival", "minArrival", "maxArrival")
    if "minArrival" in cfg and "maxArrival" in cfg:
        return parse_range(cfg, "arrival", "minArrival", "maxArrival")
    return None


def parse_range(
    cfg: dict[str, Any],
    preferred_key: str,
    legacy_min_key: str,
    legacy_max_key: str,
) -> UniformRange:
    value = cfg.get(preferred_key)
    if isinstance(value, list) and len(value) == 2:
        minimum, maximum = value
    elif isinstance(value, dict):
        minimum = value.get("min", value.get("a"))
        maximum = value.get("max", value.get("b"))
    elif legacy_min_key in cfg and legacy_max_key in cfg:
        minimum = cfg[legacy_min_key]
        maximum = cfg[legacy_max_key]
    else:
        raise ValueError(f"Missing uniform range '{preferred_key}'.")

    if minimum is None or maximum is None:
        raise ValueError(f"Invalid uniform range '{preferred_key}'.")
    minimum = float(minimum)
    maximum = float(maximum)
    if maximum < minimum:
        raise ValueError(f"Invalid range '{preferred_key}': max < min.")
    return UniformRange(minimum=minimum, maximum=maximum)


def parse_routes(routes_cfg: Any) -> list[Route]:
    if routes_cfg is None:
        return []
    if not isinstance(routes_cfg, list):
        raise ValueError("routing must be a list.")

    routes = []
    for item in routes_cfg:
        if not isinstance(item, dict):
            raise ValueError("Each routing item must be a mapping.")
        target = item.get("target")
        if isinstance(target, str) and target.lower() in {"exit", "out", "saida"}:
            target = None
        probability = float(item["probability"])
        if probability < 0.0:
            raise ValueError("Routing probabilities cannot be negative.")
        routes.append(Route(target=target, probability=probability))
    return routes


def validate_routes(queues: dict[str, Queue]) -> None:
    names = set(queues)
    for queue in queues.values():
        total_probability = sum(route.probability for route in queue.routing)
        if total_probability > 1.0 + 1e-9:
            raise ValueError(
                f"Queue {queue.name}: routing probabilities sum to "
                f"{total_probability}, greater than 1."
            )
        for route in queue.routing:
            if route.target is not None and route.target not in names:
                raise ValueError(
                    f"Queue {queue.name}: route target does not exist: {route.target}"
                )


def parse_first_arrival_overrides(values: list[str]) -> dict[str, float]:
    overrides: dict[str, float] = {}
    for value in values:
        if "=" not in value:
            raise argparse.ArgumentTypeError(
                "--first-arrival must use QUEUE=TIME, for example fila_1=2.0"
            )
        queue_name, time_text = value.split("=", 1)
        overrides[queue_name] = float(time_text)
    return overrides


def build_argument_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Discrete-event simulator for generic G/G/c/K queue networks."
    )
    parser.add_argument(
        "model",
        nargs="?",
        default="validation_model.yml",
        help="YAML model path. Default: validation_model.yml",
    )
    parser.add_argument("--seed", type=int, default=None, help="Override YAML seed.")
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Override YAML random_limit. Use 100000 for the assignment.",
    )
    parser.add_argument(
        "--first-arrival",
        action="append",
        default=[],
        metavar="QUEUE=TIME",
        help="Override first external arrival time for a queue. Can be repeated.",
    )
    return parser


def main() -> None:
    parser = build_argument_parser()
    args = parser.parse_args()
    overrides = parse_first_arrival_overrides(args.first_arrival)

    simulator = Simulator.from_yaml(
        args.model,
        seed_override=args.seed,
        limit_override=args.limit,
        first_arrival_overrides=overrides,
    )
    simulator.run()
    simulator.print_report()


if __name__ == "__main__":
    main()
