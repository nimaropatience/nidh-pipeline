"""Sends records to Redpanda and tells us when each one is safely stored.

acks=all means the broker only confirms a message after every in-sync copy has it.
The topic has min.insync.replicas=2, so a confirmation means "at least 2 of 3 brokers have it".
"""
import threading
from concurrent.futures import Future

from confluent_kafka import KafkaException, Producer


class SafeProducer:
    def __init__(self, brokers: str):
        self.producer = Producer({
            "bootstrap.servers": brokers,
            "acks": "all",                 # wait for all in-sync replicas
            "enable.idempotence": True,    # the broker drops duplicates caused by producer retries
            "linger.ms": 5,                # wait up to 5 ms to group messages together
            "message.timeout.ms": 10000,   # give up after 10 s -> the API answers 503
        })
        # a background thread keeps asking the producer "anything confirmed yet?"
        threading.Thread(target=self._poll_forever, daemon=True).start()

    def _poll_forever(self):
        while True:
            self.producer.poll(0.1)

    def send(self, topic: str, key: str, value: bytes) -> Future:
        """Returns a Future that finishes when the broker confirms (or fails)."""
        fut = Future()

        def on_delivery(err, msg):
            if err is not None:
                fut.set_exception(KafkaException(err))
            else:
                fut.set_result((msg.partition(), msg.offset()))

        self.producer.produce(topic, key=key, value=value, on_delivery=on_delivery)
        return fut
