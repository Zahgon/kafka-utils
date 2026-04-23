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
import logging
import random
import time
from collections import defaultdict
from copy import copy
from math import sqrt
from typing import Any
from typing import Collection
from typing import Iterable
from typing import TypeVar

from .broker import Broker
from .error import BrokerDecommissionError
from .error import InvalidBrokerIdError
from .error import InvalidPartitionError
from .error import InvalidReplicationFactorError
from .util import compute_optimum
from kafka_utils.kafka_cluster_manager.cluster_info.cluster_balancer \
    import ClusterBalancer
from kafka_utils.kafka_cluster_manager.cluster_info.cluster_topology import ClusterTopology
from kafka_utils.kafka_cluster_manager.cluster_info.stats \
    import coefficient_of_variation
from kafka_utils.util import positive_float
from kafka_utils.util import positive_int
from kafka_utils.util import tuple_alter
from kafka_utils.util import tuple_remove
from kafka_utils.util import tuple_replace

RANDOM_SEED = 0xcafca
DEFAULT_NUM_GENS = 100
DEFAULT_MAX_POP = 50
DEFAULT_MAX_EXPLORATION = 10000

# In practice, overall weight is more important than leader weight which is
# more important than topic-broker imbalance so different weights are used
# to adjust for this.
DEFAULT_PARTITION_WEIGHT_CV_SCORE_WEIGHT = 0.40
DEFAULT_LEADER_WEIGHT_CV_SCORE_WEIGHT = 0.25
DEFAULT_TOPIC_BROKER_IMBALANCE_SCORE_WEIGHT = 0.1
DEFAULT_BROKER_PARTITION_COUNT_SCORE_WEIGHT = 0.15
DEFAULT_BROKER_LEADER_COUNT_SCORE_WEIGHT = 0.10
# Movement size is included in the scoring function to prevent fewer large
# movements from being favored over more smaller movements (since only one
# partition is moved each generation). This weight is smaller than the others
# because a larger weight can prevent movement altogether (since only a small
# improvement in score is expected most of the time).
DEFAULT_MOVEMENT_SIZE_SCORE_WEIGHT = 0.01
DEFAULT_LEADER_CHANGE_SCORE_WEIGHT = 0.001


T = TypeVar('T')


def reverse_lookup(data: Iterable[T]) -> dict[T, int]:
    """Construct an index reverse lookup map from an iterable."""
    pass


class GeneticBalancer(ClusterBalancer):
    """An implementation of cluster rebalancing that tries to achieve balance
    using a genetic algorithm.

    :param cluster_topology: The ClusterTopology object that should be acted
        on.
    :param args: The program arguments.
    """

    def __init__(self, cluster_topology: ClusterTopology, args: argparse.Namespace) -> None:
        super().__init__(cluster_topology, args)
        self.log = logging.getLogger(self.__class__.__name__)
        self.state = _State(
            self.cluster_topology,
            brokers=self.cluster_topology.active_brokers,
        )

    def _set_arg_default(self, arg: str, value: Any) -> None:
        pass

    def parse_args(self, balancer_args: list[str] | None) -> None:
        # If the command being run is not rebalance, then these arguments
        # won't exist
        pass

    def rebalance(self) -> None:
        """The genetic rebalancing algorithm runs for a fixed number of
        generations. Each generation has two phases: exploration and pruning.
        In exploration, a large set of possible states are found by randomly
        applying assignment changes to the existing states. In pruning, each
        state is given a score based on the balance of the cluster and the
        states with the highest scores are chosen as the starting states for
        the next generation.
        """
        pass

    def decommission_brokers(self, broker_ids: list[int]) -> None:
        """Decommissioning brokers is done by removing all partitions from
        the decommissioned brokers and adding them, one-by-one, back to the
        cluster.

        :param broker_ids: List of broker ids that should be decommissioned.
        """
        pass

    def add_replica(self, partition_name: tuple[str, int], count: int = 1) -> None:
        """Adding a replica is done by trying to add the replica to every
        broker in the cluster and choosing the resulting state with the
        highest fitness score.

        :param partition_name: (topic_id, partition_id) of the partition to add replicas of.
        :param count: The number of replicas to add.
        """
        try:
            partition = self.cluster_topology.partitions[partition_name]
        except KeyError:
            raise InvalidPartitionError(
                f"Partition name {partition_name} not found.",
            )

        active_brokers = self.cluster_topology.active_brokers

        if partition.replication_factor + count > len(active_brokers):
            raise InvalidReplicationFactorError(
                "Cannot increase replication factor from {rf} to {new_rf}."
                " There are only {brokers} active brokers."
                .format(
                    rf=partition.replication_factor,
                    new_rf=partition.replication_factor + count,
                    brokers=len(active_brokers),
                )
            )

        partition_index = self.state.partition_indices[partition]

        for _ in range(count):
            # Find eligible replication-groups.
            non_full_rgs = [
                rg for rg in self.cluster_topology.rgs.values()
                if rg.count_replica(partition) < len(rg.active_brokers)
            ]
            # Since replicas can only be added to non-full rgs, only consider
            # replicas on those rgs when determining which rgs are
            # under-replicated.
            replica_count = sum(
                rg.count_replica(partition)
                for rg in non_full_rgs
            )
            opt_replicas, _ = compute_optimum(
                len(non_full_rgs),
                replica_count,
            )
            under_replicated_rgs = [
                rg for rg in non_full_rgs
                if rg.count_replica(partition) < opt_replicas
            ] or non_full_rgs

            # Add the replica to every eligible broker, as follower and leader
            new_states = []
            for rg in under_replicated_rgs:
                for broker in rg.active_brokers:
                    if broker not in partition.replicas:
                        broker_index = self.state.brokers.index(broker)
                        new_state = self.state.add_replica(
                            partition_index,
                            broker_index,
                        )
                        new_state_leader = new_state.move_leadership(
                            partition_index,
                            broker_index,
                        )
                        new_states.extend([new_state, new_state_leader])

            # Update cluster topology with highest scoring state.
            self.state = sorted(new_states, key=self._score, reverse=True)[0]
            self.cluster_topology.update_cluster_topology(self.state.pending_assignment)

            # Update the internal state to match.
            self.state.clear_pending_assignment()

    def remove_replica(self, partition_name: tuple[str, int], osr_broker_ids: set[int], count: int = 1) -> None:
        """Removing a replica is done by trying to remove a replica from every
        broker and choosing the resulting state with the highest fitness score.
        Out-of-sync replicas will always be removed before in-sync replicas.

        :param partition_name: (topic_id, partition_id) of the partition to remove replicas of.
        :param osr_broker_ids: A list of the partition's out-of-sync broker ids.
        :param count: The number of replicas to remove.
        """
        pass

    def score(self) -> float:
        pass

    def _explore(self, pop: set[_State]) -> set[_State]:
        """Exploration phase: Find a set of candidate states based on
        the current population.

        :param pop: The starting population for this generation.
        """
        pass

    def _move_partition(self, state: _State) -> _State | None:
        """Attempt to move a random partition to a random broker. If the
        chosen movement is not possible, None is returned.

        :param state: The starting state.

        :return: The resulting State object if a movement is found. None if
            no movement is found.
        """
        pass

    def _move_leadership(self, state: _State) -> _State | None:
        """Attempt to move a random partition to a random broker. If the
        chosen movement is not possible, None is returned.

        :param state: The starting state.

        :return: The resulting State object if a leader change is found. None
            if no change is found.
        """
        pass

    def _prune(self, pop_candidates: set[_State]) -> set[_State]:
        """Choose a subset of the candidate states to continue on to the next
        generation.

        :param pop_candidates: The set of candidate states.
        """
        pass

    def _score(self, state: _State, score_movement: bool = True) -> float:
        """Score a state based on how balanced it is. A higher score represents
        a more balanced state.

        :param state: The state to score.
        """
        pass


class _State:
    """An internal representation of a cluster's state used in GeneticBalancer.
    This representation stores precomputed sums and values that make
    calculating the score of the state much faster. The state refers to
    partitions, topics, brokers, and replication-groups by their index in a
    tuple rather than their object to make comparisons and lookups faster.

    :param cluster_topology: The ClusterTopology that this state should model.
    :param brokers: A subset of the brokers in cluster_topology that should be
        modeled. Default: all brokers in the cluster.
    """

    def __init__(self, cluster_topology: ClusterTopology, brokers: Collection[Broker] | None = None) -> None:
        # Use tuples instead of lists to store all state so that shallow copies
        # can be performed without the danger of accidentally mutating the
        # original object. Since dict.values() has an arbitrary order, the
        # lists are sorted so that results are reproducible.
        self.partitions = tuple(sorted(
            list(cluster_topology.partitions.values()),
            key=lambda p: p.name,
        ))
        self.topics = tuple(sorted(
            list(cluster_topology.topics.values()),
            key=lambda t: t.id,
        ))
        self.brokers = tuple(sorted(
            brokers or list(cluster_topology.brokers.values()),
            key=lambda b: b.id
        ))

        self.rgs = tuple(sorted(
            [rg for rg in cluster_topology.rgs.values() if rg.id],
            key=lambda r: r.id
        ))

        self.broker_indices = reverse_lookup(self.brokers)
        self.topic_indices = reverse_lookup(self.topics)
        self.partition_indices = reverse_lookup(self.partitions)

        # A tuple mapping a partition index to the tuple of replicas for that
        # partition.
        self.replicas = tuple(
            tuple(
                self.broker_indices[broker]
                for broker in partition.replicas
                if broker in self.brokers
            )
            for partition in self.partitions
        )

        # A tuple mapping a partition index to the partition's topic index.
        self.partition_topic = tuple(
            self.topic_indices[partition.topic]
            for partition in self.partitions
        )

        # A tuple mapping a partition index to the weight of that partition.
        self.partition_weights = tuple(
            partition.weight for partition in self.partitions
        )

        # A tuple mapping a topic index to the weight of that topic.
        self.topic_weights = tuple(
            topic.weight for topic in self.topics
        )

        # A tuple mapping a broker index to the weight of that broker.
        self.broker_weights = tuple(
            broker.weight for broker in self.brokers
        )

        # A tuple mapping a broker index to the leader weight of that broker.
        self.broker_leader_weights = tuple(
            broker.leader_weight for broker in self.brokers
        )

        # A tuple mapping a broker index to the partition count of that broker.
        self.broker_partition_counts = tuple(
            len(broker.partitions) for broker in self.brokers
        )

        # A tuple mapping a broker index to the leader count of that broker.
        self.broker_leader_counts = tuple(
            broker.count_preferred_replica() for broker in self.brokers
        )

        # The total weight of all partition replicas on the cluster.
        self.total_weight = sum(
            partition.weight
            for broker in self.brokers
            for partition in broker.partitions
        )

        # A tuple mapping a partition index to the size of that partition.
        self.partition_sizes = tuple(
            partition.size for partition in self.partitions
        )

        # A tuple mapping a topic index to the number of replicas of the
        # topic's partitions.
        self.topic_replica_count = tuple(
            sum(partition.replication_factor for partition in topic.partitions)
            for topic in self.topics
        )

        # A tuple mapping a topic index to a tuple. That tuple is a map from a
        # broker index to the number of partitions of the topic on the broker.
        self.topic_broker_count = tuple(
            tuple(
                sum(
                    1 for partition in topic.partitions
                    if broker in partition.replicas
                )
                for broker in self.brokers
            )
            for topic in self.topics
        )

        # A tuple mapping a topic index to the number of partition movements
        # required to have all partitions of that topic optimally balanced
        # across all brokers in the cluster.
        self.topic_broker_imbalance = tuple(
            self._calculate_topic_imbalance(topic)
            for topic in range(len(self.topics))
        )

        # A weighted sum of the imbalance values in topic_broker_imbalance.
        self._weighted_topic_broker_imbalance = sum(
            self.topic_weights[topic] * imbalance
            for topic, imbalance in enumerate(self.topic_broker_imbalance)
        )

        # A tuple mapping a broker index to the index of the replication group
        # that the broker belongs to.
        self.broker_rg = tuple(
            self.rgs.index(broker.replication_group) for broker in self.brokers
        )

        # A tuple mapping a replication group index to a tuple. That tuple is a
        # map from a partition index to the number of replicas of that
        # partition in the replication group.
        self.rg_replicas = tuple(
            tuple(
                sum(
                    1 for broker in rg.brokers
                    if broker in partition.replicas and broker in self.brokers
                )
                for partition in self.partitions
            )
            for rg in self.rgs
        )

        # A tuple containing indices of partitions affect by changes made to
        # this state
        self.pending_partitions: tuple[int, ...] = tuple()

        # The total size and count of the partitions that have been moved to
        # reach this state.
        self.movement_size: float = 0
        self.movement_count = 0

        # The number of the leadership changes that have been made to reach
        # this state.
        self.leader_movement_count = 0

    def move(self, partition: int, source: int, dest: int) -> _State:
        """Return a new state that is the result of moving a single partition.

        :param partition: The partition index of the partition to move.
        :param source: The broker index of the broker to move the partition
            from.
        :param dest: The broker index of the broker to move the partition to.
        """
        pass

    def move_leadership(self, partition: int, new_leader: int) -> _State:
        """Return a new state that is the result of changing the leadership of
        a single partition.

        :param partition: The partition index of the partition to change the
            leadership of.
        :param new_leader: The broker index of the new leader replica.
        """
        new_state = copy(self)

        # Update the partition replica tuple
        source = new_state.replicas[partition][0]
        new_leader_index = self.replicas[partition].index(new_leader)
        new_state.replicas = tuple_alter(
            self.replicas,
            (partition, lambda replicas: tuple_replace(
                replicas,
                (0, replicas[new_leader_index]),
                (new_leader_index, replicas[0]),
            )),
        )

        new_state.pending_partitions = self.pending_partitions + (partition, )

        # Update the leader count
        new_state.broker_leader_counts = tuple_alter(
            self.broker_leader_counts,
            (source, lambda leader_count: leader_count - 1),
            (new_leader, lambda leader_count: leader_count + 1),
        )

        # Update the broker leader weights
        partition_weight = self.partition_weights[partition]
        new_state.broker_leader_weights = tuple_alter(
            self.broker_leader_weights,
            (source, lambda leader_weight: leader_weight - partition_weight),
            (new_leader, lambda leader_weight: leader_weight + partition_weight),
        )

        # Update the total leader movement size
        new_state.leader_movement_count += 1

        return new_state

    def add_replica(self, partition: int, broker: int) -> _State:
        new_state = copy(self)

        # Add replica to partition replica tuple
        new_state.replicas = tuple_alter(
            self.replicas,
            (partition, lambda replicas: replicas + (broker, )),
        )

        new_state.pending_partitions = self.pending_partitions + (partition, )

        # Update the broker partition count
        new_state.broker_partition_counts = tuple_alter(
            self.broker_partition_counts,
            (broker, lambda partition_count: partition_count + 1),
        )

        # Update the broker weight
        partition_weight = self.partition_weights[partition]
        new_state.broker_weights = tuple_alter(
            self.broker_weights,
            (broker, lambda broker_weight: broker_weight + partition_weight),
        )

        # Update the topic weights
        topic = new_state.partition_topic[partition]
        new_state.topic_weights = tuple_alter(
            self.topic_weights,
            (topic, lambda topic_weight: topic_weight + partition_weight)
        )

        # Update the total weight
        new_state.total_weight = self.total_weight + partition_weight

        # Update the topic broker counts
        topic = self.partition_topic[partition]
        new_state.topic_broker_count = tuple_alter(
            self.topic_broker_count,
            (topic, lambda broker_counts: tuple_alter(
                broker_counts,
                (broker, lambda count: count + 1),
            )),
        )

        # Update topic replica count
        new_state.topic_replica_count = tuple_alter(
            self.topic_replica_count,
            (topic, lambda replica_count: replica_count + 1),
        )

        # Update the topic broker imbalance
        new_state.topic_broker_imbalance = tuple_replace(
            self.topic_broker_imbalance,
            (topic, new_state._calculate_topic_imbalance(topic)),
        )

        new_state._weighted_topic_broker_imbalance = (
            self._weighted_topic_broker_imbalance -
            self.topic_weights[topic] * self.topic_broker_imbalance[topic] +
            new_state.topic_weights[topic] * new_state.topic_broker_imbalance[topic]
        )

        # Update the replication group replica counts
        rg = self.broker_rg[broker]
        new_state.rg_replicas = tuple_alter(
            self.rg_replicas,
            (rg, lambda replica_counts: tuple_alter(
                replica_counts,
                (partition, lambda count: count + 1),
            )),
        )

        return new_state

    def remove_replica(self, partition: int, broker: int) -> _State:
        pass

    def clear_pending_assignment(self) -> None:
        self.pending_partitions = tuple()

    @property
    def assignment(self) -> dict[tuple[str, int], list[int]]:
        """Return the partition assignment that this state represents."""
        pass

    @property
    def pending_assignment(self) -> dict[tuple[str, int], list[int]]:
        """Return the pending partition assignment that this state represents."""
        pass

    @property
    def broker_weight_cv(self) -> float:
        """Return the coefficient of variation of the weight of the brokers."""
        pass

    @property
    def broker_partition_count_cv(self) -> float:
        pass

    @property
    def broker_leader_count_cv(self) -> float:
        pass

    @property
    def broker_leader_weight_cv(self) -> float:
        pass

    @property
    def weighted_topic_broker_imbalance(self) -> float:
        pass

    def _calculate_topic_imbalance(self, topic: int) -> int:
        topic_optimum, _ = compute_optimum(
            len(self.brokers),
            self.topic_replica_count[topic],
        )
        return max(
            sum(
                topic_optimum - count
                for count in self.topic_broker_count[topic]
                if count < topic_optimum
            ),
            sum(
                count - topic_optimum - 1
                for count in self.topic_broker_count[topic]
                if count > topic_optimum
            ),
        )
