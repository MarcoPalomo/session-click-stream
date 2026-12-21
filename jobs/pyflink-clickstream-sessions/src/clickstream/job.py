"""PyFlink wiring: Kafka (clickstream.events) -> event-time session windows
-> Kafka (clickstream.sessions), exactly-once.

Checkpointing, state backend, HA and restart strategy are NOT configured here:
they live in the FlinkDeployment CR (flinkdeployment.yaml) so that SRE can tune
them without rebuilding the image.

Every stateful operator carries a stable `uid`: without it, a savepoint cannot
be mapped back onto the new job graph after an upgrade.
"""

from __future__ import annotations

import os

from pyflink.common import Duration, Types, WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.time import Time
from pyflink.common.watermark_strategy import TimestampAssigner
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.base import DeliveryGuarantee
from pyflink.datastream.connectors.kafka import (
    KafkaOffsetResetStrategy,
    KafkaOffsetsInitializer,
    KafkaRecordSerializationSchema,
    KafkaSink,
    KafkaSource,
)
from pyflink.datastream.functions import FlatMapFunction, ProcessWindowFunction, RuntimeContext
from pyflink.datastream.window import EventTimeSessionWindows

from clickstream.config import OffsetSpec, parse_starting_offsets, parse_stop_at
from clickstream.sessionize import parse_event, summarize, to_json


def _env(name: str, default: str) -> str:
    return os.environ.get(name, default)


class ParseEvents(FlatMapFunction):
    """Parse JSON, drop poison pills and expose counters to Prometheus."""

    def open(self, runtime_context: RuntimeContext):
        group = runtime_context.get_metrics_group().add_group("clickstream")
        self.parsed = group.counter("events_parsed")
        self.malformed = group.counter("events_malformed")

    def flat_map(self, value):
        event = parse_event(value)
        if event is None:
            self.malformed.inc()
            return
        self.parsed.inc()
        yield event


class EventTimeAssigner(TimestampAssigner):
    def extract_timestamp(self, value, record_timestamp) -> int:
        return value.ts_ms


def _offsets_initializer(spec: OffsetSpec) -> KafkaOffsetsInitializer:
    if spec.kind == "committed":
        return KafkaOffsetsInitializer.committed_offsets(KafkaOffsetResetStrategy.EARLIEST)
    if spec.kind == "earliest":
        return KafkaOffsetsInitializer.earliest()
    if spec.kind == "latest":
        return KafkaOffsetsInitializer.latest()
    return KafkaOffsetsInitializer.timestamp(spec.timestamp_ms)


class SummarizeSession(ProcessWindowFunction):
    def process(self, key, context, elements):
        yield to_json(summarize(key, elements))


def build(env: StreamExecutionEnvironment) -> None:
    bootstrap = _env("KAFKA_BOOTSTRAP", "clickstream-kafka-bootstrap.kafka:9092")
    in_topic = _env("INPUT_TOPIC", "clickstream.events")
    out_topic = _env("OUTPUT_TOPIC", "clickstream.sessions")
    group_id = _env("CONSUMER_GROUP", "flink-clickstream-sessions")
    gap_min = int(_env("SESSION_GAP_MINUTES", "30"))
    ooo_s = int(_env("MAX_OUT_OF_ORDERNESS_SECONDS", "10"))
    # Replay settings (see config.py). Defaults = normal live behaviour.
    start = parse_starting_offsets(_env("STARTING_OFFSETS", "committed"))
    stop = parse_stop_at(_env("STOP_AT", "none"))
    txn_prefix = _env("TRANSACTIONAL_ID_PREFIX", "clickstream-sessions")

    source_builder = (
        KafkaSource.builder()
        .set_bootstrap_servers(bootstrap)
        .set_topics(in_topic)
        .set_group_id(group_id)
        # Only used when there is no state to restore; afterwards offsets come
        # from Flink state (checkpoint / savepoint).
        .set_starting_offsets(_offsets_initializer(start))
        .set_value_only_deserializer(SimpleStringSchema())
    )
    if stop.kind != "none":
        # Bounded replay: the source ends there, the final watermark closes
        # every open session, the job reaches FINISHED.
        source_builder = source_builder.set_bounded(_offsets_initializer(stop))
    source = source_builder.build()

    watermarks = (
        WatermarkStrategy.for_bounded_out_of_orderness(Duration.of_seconds(ooo_s))
        .with_timestamp_assigner(EventTimeAssigner())
        # A partition without traffic must not freeze the watermark.
        .with_idleness(Duration.of_minutes(1))
    )

    sink = (
        KafkaSink.builder()
        .set_bootstrap_servers(bootstrap)
        .set_record_serializer(
            KafkaRecordSerializationSchema.builder()
            .set_topic(out_topic)
            .set_value_serialization_schema(SimpleStringSchema())
            .build()
        )
        .set_delivery_guarantee(DeliveryGuarantee.EXACTLY_ONCE)
        # Must be unique per job writing to the cluster (a replay job uses its own).
        .set_transactional_id_prefix(txn_prefix)
        # Must be > checkpoint interval + max recovery time, and
        # <= broker transaction.max.timeout.ms (15 min by default).
        .set_property("transaction.timeout.ms", "900000")
        .build()
    )

    (
        env.from_source(source, WatermarkStrategy.no_watermarks(), "kafka-clickstream-events")
        .uid("src-kafka-clickstream-events")
        .flat_map(ParseEvents())
        .uid("parse-events")
        .name("parse-events")
        .assign_timestamps_and_watermarks(watermarks)
        .uid("event-time-watermarks")
        .key_by(lambda e: e.user_id, key_type=Types.STRING())
        .window(EventTimeSessionWindows.with_gap(Time.minutes(gap_min)))
        .process(SummarizeSession(), output_type=Types.STRING())
        .uid("session-window")
        .name("session-window")
        .sink_to(sink)
        .uid("sink-kafka-clickstream-sessions")
        .name("kafka-clickstream-sessions")
    )


def main() -> None:
    env = StreamExecutionEnvironment.get_execution_environment()
    build(env)
    env.execute("clickstream-sessions")


if __name__ == "__main__":
    main()
