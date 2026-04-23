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
from collections.abc import Collection
from typing import Any

from .offset_manager import OffsetManagerBase
from kafka_utils.kafka_consumer_manager.util import get_kafka_group_reader
from kafka_utils.util.config import ClusterConfig


class ListGroups(OffsetManagerBase):

    @classmethod
    def setup_subparser(cls, subparsers: Any) -> None:
        pass

    @classmethod
    def get_kafka_groups(cls, cluster_config: ClusterConfig, use_admin_client: bool = False) -> list[int]:
        '''Get the group_id of groups committed into Kafka.'''
        pass

    @classmethod
    def print_groups(cls, groups: Collection[int], cluster_config: ClusterConfig) -> None:
        pass

    @classmethod
    def run(cls, args: argparse.Namespace, cluster_config: ClusterConfig) -> None:
        pass
