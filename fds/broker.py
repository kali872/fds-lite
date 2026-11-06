from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

from .config import bootstrap, integer, topic


def ensure_topic():
    client = KafkaAdminClient(bootstrap_servers=bootstrap(), client_id='fds-admin')
    try:
        client.create_topics([NewTopic(topic(), integer('KAFKA_PARTITIONS', 4), 1)])
    except TopicAlreadyExistsError:
        pass
    finally:
        client.close()
