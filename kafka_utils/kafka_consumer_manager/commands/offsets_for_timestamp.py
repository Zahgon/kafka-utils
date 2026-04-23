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
import argparse
from collections import OrderedDict
from datetime import datetime

import pytz
from kafka import KafkaConsumer

from .offset_manager import OffsetManagerBase
from kafka_utils.kafka_consumer_manager.util import topic_offsets_for_timestamp


class OffsetsForTimestamp(OffsetManagerBase):

    @classmethod
    def setup_subparser(cls, subparsers):
        pass

    @classmethod
    def run(cls, args, cluster_config):
        # Set up the KafkaConsumer
        pass

    @classmethod
    def print_offsets(cls, partition_to_offset, orig_timestamp):
        pass
