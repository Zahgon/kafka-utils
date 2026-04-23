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

import argparse
import sys
from collections import OrderedDict
from typing import Any

from .offset_manager import OffsetManagerBase
from kafka_utils.util import print_json
from kafka_utils.util.client import KafkaToolClient
from kafka_utils.util.config import ClusterConfig
from kafka_utils.util.monitoring import ConsumerPartitionOffsets
from kafka_utils.util.monitoring import get_consumer_offsets_metadata


class OffsetGet(OffsetManagerBase):

    @classmethod
    def setup_subparser(cls, subparsers: Any) -> None:
        pass

    @classmethod
    def run(cls, args: argparse.Namespace, cluster_config: ClusterConfig) -> None:
        # Setup the Kafka client
        pass

    @classmethod
    def sort_by_distance(cls, consumer_offsets_metadata: dict[str, list[ConsumerPartitionOffsets]]) -> dict[str, list[ConsumerPartitionOffsets]]:
        """Receives a dict of (topic_name: ConsumerPartitionOffsets) and returns a
        similar dict where the topics are sorted by total offset distance."""
        pass

    @classmethod
    def sort_by_distance_percentage(cls, consumer_offsets_metadata: dict[str, list[ConsumerPartitionOffsets]]) -> dict[str, list[ConsumerPartitionOffsets]]:
        """Receives a dict of (topic_name: ConsumerPartitionOffset) and returns an
        similar dict where the topics are sorted by average offset distance
        in percentage."""
        pass

    @classmethod
    def get_offsets(cls, client: KafkaToolClient, group: str, topics_dict: dict[str, list[int]]) -> dict[str, list[ConsumerPartitionOffsets]]:
        pass

    @classmethod
    def print_output(cls, consumer_offsets_metadata: dict[str, list[ConsumerPartitionOffsets]], watermark_filter: str) -> None:
        pass

    @classmethod
    def percentage_distance(cls, highmark: int, current: int) -> float:
        """Percentage of distance the current offset is behind the highmark."""
        pass
