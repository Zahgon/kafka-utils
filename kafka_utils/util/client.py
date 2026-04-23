# Copyright 2016 Yelp Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
from __future__ import annotations

import functools
import time
from typing import Callable
from typing import overload
from typing import TypeVar

import tenacity
from kafka import SimpleClient
from kafka.conn import get_ip_port_afi
from kafka.errors import ConnectionError
from kafka.errors import FailedPayloadsError
from kafka.errors import GroupCoordinatorNotAvailableError
from kafka.errors import GroupLoadInProgressError
from kafka.errors import NotCoordinatorForGroupError
from kafka.protocol.api import Request
from kafka.protocol.api import Response
from kafka.structs import BrokerMetadata
from kafka.structs import ConsumerMetadataResponse
from typing_extensions import Protocol

from kafka_utils.util.protocol import KafkaToolProtocol

RETRY_ATTEMPTS = 10
WAIT_BEFORE_RETRYING = 2 * 1000
CONSUMER_OFFSET_TOPIC_CREATION_RETRIES = 20
CONSUMER_OFFSET_RETRY_INTERVAL_SEC = 0.5


class Payload(Protocol):
    topic: str
    partition: int


T = TypeVar('T')
KafkaResponse = TypeVar('KafkaResponse', bound=Response)


class EncoderFn(Protocol):
    def __call__(self, payloads: list[Payload]) -> Request:
        ...


class KafkaToolClient(SimpleClient):
    '''
    Extends the KafkaClient class, and includes a method for sending offset
    commit requests to Kafka.
    '''

    @overload
    def send_offset_commit_request_kafka(
        self,
        group: str,
        payloads: list[Payload] = [],
        fail_on_error: bool = True,
        callback: Callable[[ConsumerMetadataResponse], T] = ...,
    ) -> list[T]:
        ...

    @overload
    def send_offset_commit_request_kafka(
        self,
        group: str,
        payloads: list[Payload] = [],
        fail_on_error: bool = True,
        callback: None = None,
    ) -> list[ConsumerMetadataResponse]:
        ...

    @tenacity.retry(
        retry=tenacity.retry_if_exception_type((GroupCoordinatorNotAvailableError, NotCoordinatorForGroupError)),
        stop=tenacity.stop_after_attempt(RETRY_ATTEMPTS),
        wait=tenacity.wait_fixed(WAIT_BEFORE_RETRYING),
    )
    def send_offset_commit_request_kafka(
        self,
        group: str,
        payloads: list[Payload] = [],
        fail_on_error: bool = True,
        callback: Callable[[ConsumerMetadataResponse], T] | None = None,
    ) -> list[T] | list[ConsumerMetadataResponse]:
        pass

    def send_consumer_metadata_request(
        self,
        payloads: list[Payload] = [],
        fail_on_error: bool = True,
        callback: None = None,
    ) -> ConsumerMetadataResponse:
        """
        Encode and decode consumer metadata requests.

        Uses KafkaToolProtocol instead of upstream KafkaProtocol with
        custom consumer_metadata encoding and decoding
        """
        pass

    def _send_consumer_aware_request(
        self,
        group: str,
        payloads: list[Payload],
        encoder_fn: EncoderFn,
        decoder_fn: Callable[[Response], KafkaResponse],
    ) -> list[KafkaResponse]:
        """
        Send a list of requests to the consumer coordinator for the group
        specified using the supplied encode/decode functions. As the payloads
        that use consumer-aware requests do not contain the group (e.g.
        OffsetFetchRequest), all payloads must be for a single group.
        Arguments:
        group: the name of the consumer group (str) the payloads are for
        payloads: list of object-like entities with topic (str) and
            partition (int) attributes; payloads with duplicate
            topic+partition are not supported.
        encoder_fn: a method to encode the list of payloads to a request body,
            must accept client_id, correlation_id, and payloads as
            keyword arguments
        decoder_fn: a method to decode a response body into response objects.
            The response objects must be object-like and have topic
            and partition attributes
        Returns:
        List of response objects in the same order as the supplied payloads
        """
        pass
