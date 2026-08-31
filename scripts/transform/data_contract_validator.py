import os
import sys

# Module thuần (contract_engine.py) nằm cùng thư mục script — Flink `-py` thêm thư mục
# script vào sys.path, nhưng để chắc chắn khi chạy standalone ta bổ sung tường minh.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from contract_engine import validate_record  # noqa: E402

# Note: This is a PyFlink streaming script. Requires 'apache-flink' python package
# and Flink's Kafka connector jar (e.g., flink-connector-kafka-1.18.1.jar)

from pyflink.datastream import StreamExecutionEnvironment
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream.connectors.kafka import FlinkKafkaConsumer, FlinkKafkaProducer
from pyflink.common.typeinfo import Types
from pyflink.common.restart_strategy import RestartStrategies


def _validate_tuple(s: str):
    """Parse + validate đúng 1 lần, trả (payload_str, is_valid)."""
    payload, ok = validate_record(s)
    return payload, ok


def main():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)
    env.set_restart_strategy(RestartStrategies.fixed_delay_restart(20, 15000))
    env.enable_checkpointing(30000)

    kafka_broker = os.getenv("KAFKA_BROKER", "kafka:9092")
    input_topic = "urban-safety-alerts"
    valid_topic = "hot-violence-alerts-valid"  # bridge to Fluss/Paimon
    invalid_topic = "urban-safety-quarantine"

    # REFACTOR_PLAN_V3: auto.offset.reset=earliest — với checkpointing, offset nằm
    # trong Flink state; earliest chỉ có hiệu lực khi group chưa có state (lần đầu),
    # đảm bảo KHÔNG bỏ sót data nếu job restart (bản cũ latest mất data còn nợ).
    properties = {
        'bootstrap.servers': kafka_broker,
        'group.id': 'contract-validator-group',
        'auto.offset.reset': 'earliest',
    }

    consumer = FlinkKafkaConsumer(
        topics=input_topic,
        deserialization_schema=SimpleStringSchema(),
        properties=properties,
    )

    # (payload, is_valid) — parse JSON đúng 1 lần/record; filter không phải parse lại.
    stream = env.add_source(consumer)
    validated = stream.map(
        _validate_tuple,
        output_type=Types.ROW([Types.STRING(), Types.BOOLEAN()]),
    )

    valid_stream = validated.filter(lambda r: r[1]).map(lambda r: r[0],
                                                        output_type=Types.STRING())
    invalid_stream = validated.filter(lambda r: not r[1]).map(
        lambda r: r[0], output_type=Types.STRING())

    valid_producer = FlinkKafkaProducer(
        topic=valid_topic,
        serialization_schema=SimpleStringSchema(),
        producer_config={'bootstrap.servers': kafka_broker},
    )
    invalid_producer = FlinkKafkaProducer(
        topic=invalid_topic,
        serialization_schema=SimpleStringSchema(),
        producer_config={'bootstrap.servers': kafka_broker},
    )

    valid_stream.add_sink(valid_producer)
    invalid_stream.add_sink(invalid_producer)

    print(
        f"Submitting PyFlink Data Contract Validator Job: "
        f"{input_topic} -> [{valid_topic}, {invalid_topic}]"
    )
    env.execute("Data Contract Validator Job")


if __name__ == '__main__':
    main()
