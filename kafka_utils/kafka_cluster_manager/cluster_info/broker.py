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
from typing import Any
from typing import TYPE_CHECKING

from kafka_utils.kafka_cluster_manager.cluster_info.rg import ReplicationGroup
from kafka_utils.kafka_cluster_manager.cluster_info.topic import Topic

if TYPE_CHECKING:
    from kafka_utils.kafka_cluster_manager.cluster_info.partition import Partition


class Broker:
    """Represent a Kafka broker.
    A broker object contains as attributes the broker id, metadata
    (content of the broker node in zookeeper), partitions and replication group.
    """

    log = logging.getLogger(__name__)

    def __init__(self, id: int, metadata: dict[str, Any] | None = None, partitions: set[Partition] | None = None):
        self._id = id
        self._metadata = metadata
        self._partitions = partitions or set()
        self._decommissioned = False
        self._revoked_leadership = False
        self._inactive = False
        self._replication_group: ReplicationGroup | None = None

    @property
    def metadata(self) -> dict[str, Any] | None:
        pass

    def mark_decommissioned(self) -> None:
        """Mark a broker as decommissioned. Decommissioned brokers can still
        have partitions assigned.
        """
        pass

    def mark_revoked_leadership(self) -> None:
        """Mark a broker as to be revoked from leadership."""
        pass

    def mark_inactive(self) -> None:
        """Mark a broker as inactive. Inactive brokers may not have metadata."""
        pass

    @property
    def inactive(self) -> bool:
        pass

    @property
    def replication_group(self) -> ReplicationGroup | None:
        pass

    @replication_group.setter
    def replication_group(self, group: ReplicationGroup) -> None:
        pass

    @property
    def decommissioned(self) -> bool:
        pass

    @property
    def revoked_leadership(self) -> bool:
        pass

    @property
    def partitions(self) -> set[Partition]:
        pass

    @property
    def id(self) -> int:
        pass

    @property
    def topics(self) -> set[Topic]:
        """Return the set of topics current in broker."""
        pass

    @property
    def weight(self) -> float:
        """Return the total weight of all partitions on this broker."""
        pass

    @property
    def size(self) -> float:
        """Return the total size of all partitions on this broker."""
        pass

    @property
    def leader_weight(self) -> float:
        pass

    def empty(self) -> bool:
        """Return true if the broker has no replicas assigned"""
        pass

    def remove_partition(self, partition: Partition) -> None:
        """Remove partition from partition list."""
        if partition in self._partitions:
            # Remove partition from set
            self._partitions.remove(partition)
            # Remove broker from replica list of partition
            partition.replicas.remove(self)
        else:
            raise ValueError(
                'Partition: {topic_id}:{partition_id} not found in broker '
                '{broker_id}'.format(
                    topic_id=partition.topic.id,
                    partition_id=partition.partition_id,
                    broker_id=self._id,
                )
            )

    def add_partition(self, partition: Partition) -> None:
        """Add partition to partition list."""
        assert partition not in self._partitions
        # Add partition to existing set
        self._partitions.add(partition)
        # Add broker to replica list
        partition.add_replica(self)

    def move_partition(self, partition: Partition, broker_destination: Broker) -> None:
        """Move partition to destination broker and adjust replicas."""
        pass

    def count_partitions(self, topic: Topic) -> int:
        """Return count of partitions for given topic."""
        return sum(1 for p in topic.partitions if p in self.partitions)

    def count_preferred_replica(self) -> int:
        """Return number of times broker is set as preferred leader."""
        return sum(
            1 for partition in self.partitions if partition.leader == self
        )

    def get_preferred_partition(self, broker: Broker, sibling_distance: dict[Topic, int]) -> Partition | None:
        """The preferred partition belongs to the topic with the minimum
        (also negative) distance between destination and source.

        :param broker:  Destination broker
        :param sibling_distance: dict {topic: distance} negative distance should
            mean that destination broker has got less partition of a certain topic
            than source self.
        :returns: A partition or None if no eligible partitions are available
        """
        pass

    def request_leadership(self, opt_count: int, skip_brokers: list[Broker], skip_partitions: list[Partition]) -> None:
        """Under-balanced broker requests leadership from current leader, on the
        pretext that it recursively can maintain its leadership count as optimal.

        :key_terms:
        leader-balanced: Count of brokers as leader is at least opt-count

        Algorithm:
        =========
        Step-1: Broker will request leadership from current-leader of partitions
                it belongs to.
        Step-2: Current-leaders will grant their leadership if one of these happens:-
            a) Either they remain leader-balanced.
            b) Or they will recursively request leadership from other partitions
               until they are become leader-balanced.
            If both of these conditions fail, they will revoke their leadership-grant
        Step-3: If current-broker becomes leader-balanced it will return
                otherwise it moves ahead with next partition.
        """
        pass

    def donate_leadership(self, opt_count: int, skip_brokers: list[Broker], used_edges: list[tuple[Partition, Broker, Broker]]) -> None:
        """Over-loaded brokers tries to donate their leadership to one of their
        followers recursively until they become balanced.

        :key_terms:
        used_edges: Represent list of tuple/edges (partition, prev-leader, new-leader),
                    which have already been used for donating leadership from
                    prev-leader to new-leader in same partition before.
        skip_brokers: This is to avoid using same broker recursively for balancing
                      to prevent loops.

        :Algorithm:
        * Over-loaded leader tries to donate its leadership to one of its followers
        * Follower will try to be balanced recursively if it becomes over-balanced
        * If it is successful, over-loaded leader moves to next partition if required,
            return otherwise.
        * If it is unsuccessful, it tries for next-follower or next-partition whatever
            or returns if none available.
        """
        pass

    def __str__(self) -> str:
        return f"{self._id}"

    def __repr__(self) -> str:
        return f"{self}"
