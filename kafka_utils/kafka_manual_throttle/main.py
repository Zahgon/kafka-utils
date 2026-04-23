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
import logging
import sys

import humanfriendly

from kafka_utils.util import config
from kafka_utils.util.zookeeper import ZK


LEADER_THROTTLE_RATE_CONFIGURATION = "leader.replication.throttled.rate"
FOLLOWER_THROTTLE_RATE_CONFIGURATION = "follower.replication.throttled.rate"


def parse_opts():
    pass


def validate_opts(opts):
    """
    Basic option validation.

    True if the options are valid, False otherwise.

    :opts : the command line options
    :returns : bool
    """
    pass


def human_throttle(throttle):
    pass


def print_throttles(zk, brokers):
    """
    Print the current replication throttles.

    Throttles are written in B/s, and as a human readable format.

    :zk : a ZK client
    :brokers : a collection of broker ids
    """
    pass


def read_throttles(zk, brokers):
    """
    Read leader/follower replication throttles for the given brokers

    :zk : a ZK client
    :brokers : a collection of broker ids
    :returns : a mapping of broker id -> (leader throttle, follower throttle) pairs.
                    throttles are in B/s, None if no value is configured
    """
    pass


def apply_throttles(zk, brokers, leader_throttle, follower_throttle):
    """
    Apply new leader/follower replication throttles to the given brokers

    :zk : a ZK client
    :brokers : a collection of broker ids
    :leader_throttle : new leader replication throttle (in B/s)
    :follower_throttle : new follower replication throttle (in B/s)
    """
    pass


def clear_throttles(zk, brokers):
    """
    Clear replication throttles for the given brokers.

    :zk : a ZK client
    :brokers : a collection of broker ids
    """
    pass


def write_throttle(zk, broker_id, leader_throttle, follower_throttle):
    """
    Write leader/follower replication throttle rates for a given broker.

    If a given replication throttle is None, the configuration will be cleared
    from the broker instead of applying a new one.

    More details can be found in:
        https://kafka.apache.org/documentation/#rep-throttle

    :zk : a ZK client
    :broker_id : broker to change replication throttles for
    :leader_throttle : new leader replication throttle (in B/s) or None
    :follower_throttle : new follower replication throttle (in B/s) or None
    """
    pass


def run():
    pass
