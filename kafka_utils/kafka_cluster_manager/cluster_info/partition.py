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

from .broker import Broker
from .error import InvalidPartitionMeasurementError
from .topic import Topic


class Partition:
    """Class representing the partition object.
    It contains topic-partition_id tuple as name, topic and replicas
    (list of brokers).
    """

    def __init__(self, topic: Topic, id: int, replicas: list[Broker] | None = None, weight: float = 0, size: float = 0) -> None:
        # Every partition name has (topic, partition) tuple
        self._name = (topic.id, id)
        self._replicas = replicas or []
        self._topic = topic
        if weight < 0:
            raise InvalidPartitionMeasurementError(
                "Partition {pname} assigned negative weight: {weight}: "
                .format(
                    pname=self._name,
                    weight=weight,
                )
            )
        if size < 0:
            raise InvalidPartitionMeasurementError(
                "Partition {pname} assigned negative size: {size}: "
                .format(
                    pname=self._name,
                    size=size,
                )
            )
        self._weight = weight
        self._size = size

    @property
    def name(self) -> tuple[str, int]:
        "Name of partition, consisting of (topic_id, partition_id) tuple."""
        pass

    @property
    def partition_id(self) -> int:
        """Partition id component of the partition-tuple."""
        pass

    @property
    def topic(self) -> Topic:
        pass

    @property
    def replicas(self) -> list[Broker]:
        """List of brokers in partition."""
        pass

    @property
    def leader(self) -> Broker:
        """Leader broker for the partition."""
        pass

    @property
    def replication_factor(self) -> int:
        pass

    @property
    def followers(self) -> list[Broker]:
        """Return list of brokers not as preferred leader
        for a particular partition.
        """
        pass

    @property
    def weight(self) -> float:
        """Return a number representing the relative weight of this partition
        compared to the other partitions in the cluster. The weight is a
        measure of how much load this partition will place on any broker that
        it is assigned to.
        """
        pass

    @property
    def size(self) -> float:
        """Return a number representing the size of this partition. The size is
        a measure of how expensive it is to move this partition from one broker
        to another.
        """
        pass

    def add_replica(self, broker: Broker) -> None:
        """Add broker to existing set of replicas."""
        self._replicas.append(broker)

    def swap_leader(self, new_leader: Broker) -> Broker:
        """Change the preferred leader with one of
        given replicas.

        Note: Leaders for all the replicas of current
        partition needs to be changed.
        """
        pass

    def replace(self, source: Broker, dest: Broker) -> None:
        """Replace source broker with destination broker in replica set if found."""
        pass

    def count_siblings(self, partitions: list[Partition]) -> int:
        """Count siblings of partition in given partition-list.

        :key-term:
        sibling:    partitions with same topic
        """
        pass

    def __str__(self) -> str:
        return f"{self._name}"

    def __repr__(self) -> str:
        return f"{self}"
