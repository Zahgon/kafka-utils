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

import logging
import sys
from collections import defaultdict
from collections.abc import Collection
from typing import TYPE_CHECKING

from .error import EmptyReplicationGroupError
from .error import NotEligibleGroupError
from .topic import Topic
from .util import separate_groups


if TYPE_CHECKING:
    from .broker import Broker
    from .partition import Partition


class ReplicationGroup:
    """Represent attributes and functions specific to replication-groups
    abbreviated as rg.
    """

    log = logging.getLogger(__name__)

    def __init__(self, id: str, brokers: set[Broker] | None = None) -> None:
        self._id = id
        if brokers and not isinstance(brokers, set):
            raise TypeError(
                f"brokers has to be a set but type is {type(brokers)}",
            )
        self._brokers = brokers or set()
        self._sibling_distance = None

    @property
    def id(self) -> str:
        """Return name of replication-groups."""
        pass

    @property
    def brokers(self) -> set[Broker]:
        """Return set of brokers."""
        pass

    @property
    def active_brokers(self) -> set[Broker]:
        """Return set of brokers that are not inactive or decommissioned."""
        pass

    def add_broker(self, broker: Broker) -> None:
        """Add broker to current broker-list."""
        pass

    @property
    def partitions(self) -> list[Partition]:
        """Evaluate and return set of all partitions in replication-group.
        rtype: list, replicas of partitions can reside in this group
        """
        pass

    def count_replica(self, partition: Partition) -> int:
        """Return count of replicas of given partition."""
        return sum(1 for b in partition.replicas if b in self.brokers)

    def acquire_partition(self, partition: Partition, source_broker: Broker) -> None:
        """Move a partition from a broker to any of the eligible brokers
        of the replication group.

        :param partition: Partition to move
        :param source_broker: Broker the partition currently belongs to
        """
        pass

    def move_partition(self, rg_destination: ReplicationGroup, victim_partition: Partition) -> None:
        """Move partition(victim) from current replication-group to destination
        replication-group.

        Step 1: Evaluate source and destination broker
        Step 2: Move partition from source-broker to destination-broker
        """
        pass

    def _select_broker_pair(self, rg_destination: ReplicationGroup, victim_partition: Partition) -> tuple[Broker | None, Broker | None]:
        """Select best-fit source and destination brokers based on partition
        count and presence of partition over the broker.

        * Get overloaded and underloaded brokers
        Best-fit Selection Criteria:
        Source broker: Select broker containing the victim-partition with
        maximum partitions.
        Destination broker: NOT containing the victim-partition with minimum
        partitions. If no such broker found, return first broker.

        This helps in ensuring:-
        * Topic-partitions are distributed across brokers.
        * Partition-count is balanced across replication-groups.
        """
        pass

    def _elect_source_broker(self, victim_partition: Partition, broker_subset: Collection[Broker] | None = None) -> Broker | None:
        """Select first over loaded broker having victim_partition.

        Note: The broker with maximum siblings of victim-partitions (same topic)
        is selected to reduce topic-partition imbalance.
        """
        pass

    def _elect_dest_broker(self, victim_partition: Partition) -> Broker | None:
        """Select first under loaded brokers preferring not having
        partition of same topic as victim partition.
        """
        under_loaded_brokers = sorted(
            [
                broker
                for broker in self._brokers
                if (victim_partition not in broker.partitions and
                    not broker.inactive and
                    not broker.decommissioned)
            ],
            key=lambda b: len(b.partitions)
        )
        if not under_loaded_brokers:
            return None

        broker_topic_partition_cnt = [
            (broker, broker.count_partitions(victim_partition.topic))
            for broker in under_loaded_brokers
            if victim_partition not in broker.partitions
        ]
        min_count_pair = min(
            broker_topic_partition_cnt,
            key=lambda ele: ele[1],
        )
        return min_count_pair[0]

    def get_active_brokers(self) -> set[Broker]:
        pass

    # Re-balancing brokers
    def rebalance_brokers(self) -> None:
        """Rebalance partition-count across brokers."""
        pass

    def _get_target_brokers(
        self,
        over_loaded_brokers: list[Broker],
        under_loaded_brokers: list[Broker],
        sibling_distance: dict[Broker, dict[Broker, dict[Topic, int]]],
    ) -> tuple[Broker | None, Broker | None, Partition | None]:
        """Pick best-suitable source-broker, destination-broker and partition to
        balance partition-count over brokers in given replication-group.
        """
        pass

    def generate_sibling_distance(self) -> dict[Broker, dict[Broker, dict[Topic, int]]]:
        """Generate a dict containing the distance computed as difference in
        in number of partitions of each topic from under_loaded_brokers
        to over_loaded_brokers.

        Negative distance means that the destination broker has got less
        partitions of a certain topic than the source broker.

        returns: dict {dest: {source: {topic: distance}}}
        """
        pass

    def update_sibling_distance(
        self,
        sibling_distance: dict[Broker, dict[Broker, dict[Topic, int]]],
        dest: Broker, topic: Topic,
    ) -> dict[Broker, dict[Broker, dict[Topic, int]]]:
        """Update the sibling distance for topic and destination broker."""
        pass

    def move_partition_replica(self, under_loaded_rg: ReplicationGroup, eligible_partition: Partition) -> None:
        """Move partition to under-loaded replication-group if possible."""
        pass

    def _get_eligible_broker_pair(self, under_loaded_rg: ReplicationGroup, eligible_partition: Partition) -> tuple[Broker | None, Broker | None]:
        """Evaluate and return source and destination broker-pair from over-loaded
        and under-loaded replication-group if possible, return None otherwise.

        Return source broker with maximum partitions and destination broker with
        minimum partitions based on following conditions:-
        1) At-least one broker in under-loaded group which does not have
        victim-partition. This is because a broker cannot have duplicate replica.
        2) At-least one broker in over-loaded group which has victim-partition
        """
        pass

    def add_replica(self, partition: Partition) -> None:
        broker = self._elect_dest_broker(partition)
        assert broker is not None
        self.log.debug(
            'Adding partition {p_name} to broker {broker}'
            .format(
                p_name=partition.name,
                broker=broker.id,
            ),
        )
        broker.add_partition(partition)

    def remove_replica(self, partition: Partition, broker_subset: Collection[Broker]) -> None:
        pass

    def __str__(self) -> str:
        return f"{self._id}"

    def __repr__(self) -> str:
        return f"{self}"
