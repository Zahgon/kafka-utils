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

import sys
from collections import defaultdict
from collections import OrderedDict
from datetime import datetime
from typing import DefaultDict

import pytz
from kafka import KafkaConsumer
from kafka.structs import TopicPartition

from .offset_manager import OffsetManagerBase
from kafka_utils.kafka_consumer_manager.util import consumer_commit_for_times
from kafka_utils.kafka_consumer_manager.util import topic_offsets_for_timestamp


class OffsetSetTimestamp(OffsetManagerBase):

    new_offsets_dict: DefaultDict[str, dict[int, int]] = defaultdict(dict)

    @classmethod
    def topics_dict(cls, string):
        pass

    @classmethod
    def setup_subparser(cls, subparsers):
        pass

    @classmethod
    def validate_args(cls, args):
        pass

    @classmethod
    def run(cls, args, cluster_config):

        pass

    @classmethod
    def prompt_user(cls):
        pass

    @classmethod
    def print_offsets(cls, partition_to_offset, tp_timestamps):
        pass
