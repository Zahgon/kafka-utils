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

from kazoo.exceptions import NoNodeError

from kafka_utils.kafka_consumer_manager.util import get_kafka_group_reader
from kafka_utils.kafka_consumer_manager.util import prompt_user_input
from kafka_utils.util.config import ClusterConfig
from kafka_utils.util.zookeeper import ZK


class OffsetManagerBase:

    @classmethod
    def get_topics_from_consumer_group_id(
        cls,
        cluster_config: ClusterConfig,
        groupid: int,
        use_admin_client: bool = False,
    ):
        pass

    @classmethod
    def preprocess_args(
        cls,
        groupid,
        topic,
        partitions,
        cluster_config,
        client,
        fail_on_error=True,
        quiet=False,
        topics=None,
        use_admin_client=False,
    ):
        pass

    @classmethod
    def add_parser(cls, subparsers):
        pass

    @classmethod
    def get_topics_for_group_from_kafka(
        cls,
        cluster_config: ClusterConfig,
        groupid: int,
        use_admin_client: bool = False,
    ):
        pass

    @classmethod
    def get_topics_for_group_from_zookeeper(
            cls,
            cluster_config,
            groupid,
            fail_on_error
    ):
        pass


class OffsetWriter(OffsetManagerBase):

    @classmethod
    def preprocess_args(
        cls,
        groupid,
        topic,
        partitions,
        cluster_config,
        client,
        fail_on_error=True,
        force=False,
        topics=None,
        use_admin_client=False,
    ):
        pass

    @classmethod
    def get_forced_topic_partitions(cls, groupid, topic, partitions, client):
        pass
