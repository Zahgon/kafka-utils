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
import sys
from typing import Any

from .broker import Broker
from .cluster_balancer import ClusterBalancer
from .cluster_topology import ClusterTopology
from .error import BrokerDecommissionError
from .error import EmptyReplicationGroupError
from .error import InvalidBrokerIdError
from .error import InvalidPartitionError
from .error import InvalidReplicationFactorError
from .error import NotEligibleGroupError
from .error import RebalanceError
from .partition import Partition
from .rg import ReplicationGroup
from .util import compute_optimum
from .util import separate_groups


class PartitionCountBalancer(ClusterBalancer):
    """An implementation of cluster rebalancing that tries to achieve balance
    by considering the number of partitions and leaders on each broker.

    :param cluster_topology: The ClusterTopology object that should be acted
        on.
    :param args: The program arguments.
    """

    def __init__(self, cluster_topology: ClusterTopology, args: argparse.Namespace) -> None:
        super().__init__(cluster_topology, args)
        self.log = logging.getLogger(self.__class__.__name__)

    def _set_arg_default(self, arg: str, value: Any) -> None:
        pass

    def parse_args(self, balancer_args: list[str] | None) -> None:
        pass

    def decommission_brokers(self, broker_ids: list[int]) -> None:
        """Decommission a list of brokers trying to keep the replication group
        the brokers belong to balanced.

        :param broker_ids: list of string representing valid broker ids in the cluster
        :raises: InvalidBrokerIdError when the id is invalid.
        """
        pass

    def _decommission_brokers_in_group(self, group: ReplicationGroup) -> None:
        """Decommission the marked brokers of a group."""
        pass

    def _force_broker_decommission(self, broker: Broker) -> None:
        pass

    def rebalance(self) -> None:
        pass

    def rebalance_replication_groups(self) -> None:
        """Rebalance partitions over replication groups.

        First step involves rebalancing replica-count for each partition across
        replication-groups.
        Second step involves rebalancing partition-count across replication-groups
        of the cluster.
        """
        pass

    # Re-balancing partition count across brokers
    def rebalance_brokers(self) -> None:
        """Rebalance partition-count across brokers within each replication-group."""
        pass

    def revoke_leadership(self, broker_ids: list[int]) -> None:
        """Revoke leadership for given brokers.

        :param broker_ids: List of broker-ids whose leadership needs to be revoked.
        """
        pass

    def _force_revoke_leadership(self, broker: Broker) -> None:
        """Revoke the leadership of given broker for any remaining partitions.

        Algorithm:
        1. Find the partitions (owned_partitions) with given broker as leader.
        2. For each partition find the eligible followers.
           Brokers which are not to be revoked from leadership are eligible followers.
        3. Select the follower who is leader for minimum partitions.
        4. Assign the selected follower as leader.
        5. Notify for any pending owned_partitions whose leader cannot be changed.
        This could be due to replica size 1 or eligible followers are None.
        """
        pass

    # Re-balancing leaders
    def rebalance_leaders(self) -> None:
        """Re-order brokers in replicas such that, every broker is assigned as
        preferred leader evenly.
        """
        pass

    def rebalancing_non_followers(self, opt_cnt: int) -> None:
        """Transfer leadership to any under-balanced followers on the pretext
        that they remain leader-balanced or can be recursively balanced through
        non-followers (followers of other leaders).

        Context:
        Consider a graph G:
        Nodes: Brokers (e.g. b1, b2, b3)
        Edges: From b1 to b2 s.t. b1 is a leader and b2 is its follower
        State of nodes:
            1. Over-balanced/Optimally-balanced: (OB)
                if leadership-count(broker) >= opt-count
            2. Under-balanced (UB) if leadership-count(broker) < opt-count
            leader-balanced: leadership-count(broker) is in [opt-count, opt-count+1]

        Algorithm:
            1. Use Depth-first-search algorithm to find path between
            between some UB-broker to some OB-broker.
            2. If path found, update UB-broker and delete path-edges (skip-partitions).
            3. Continue with step-1 until all possible paths explored.
        """
        pass

    # Re-balancing partition count across brokers
    def _rebalance_groups_partition_cnt(self) -> None:
        """Re-balance partition-count across replication-groups.

        Algorithm:
        The key constraint is not to create any replica-count imbalance while
        moving partitions across replication-groups.
        1) Divide replication-groups into over and under loaded groups in terms
           of partition-count.
        2) For each over-loaded replication-group, select eligible partitions
           which can be moved to under-replicated groups. Partitions with greater
           than optimum replica-count for the group have the ability to donate one
           of their replicas without creating replica-count imbalance.
        3) Destination replication-group is selected based on minimum partition-count
           and ability to accept one of the eligible partition-replicas.
        4) Source and destination brokers are selected based on :-
            * their ability to donate and accept extra partition-replica respectively.
            * maximum and minimum partition-counts respectively.
        5) Move partition-replica from source to destination-broker.
        6) Repeat steps 1) to 5) until groups are balanced or cannot be balanced further.
        """
        pass

    def add_replica(self, partition_name: tuple[str, int], count: int = 1) -> None:
        """Increase the replication-factor for a partition.

        The replication-group to add to is determined as follows:
            1. Find all replication-groups that have brokers not already
                replicating the partition.
            2. Of these, find replication-groups that have fewer than the
                average number of replicas for this partition.
            3. Choose the replication-group with the fewest overall partitions.

        :param partition_name: (topic_id, partition_id) of the partition to add
            replicas of.
        :param count: The number of replicas to add.
        :raises InvalidReplicationFactorError when the resulting replication
        factor is greater than the number of brokers in the cluster.
        """
        try:
            partition = self.cluster_topology.partitions[partition_name]
        except KeyError:
            raise InvalidPartitionError(
                f"Partition name {partition_name} not found",
            )
        if partition.replication_factor + count > len(self.cluster_topology.brokers):
            raise InvalidReplicationFactorError(
                "Cannot increase replication factor to {}. There are only "
                "{} brokers."
                .format(
                    partition.replication_factor + count,
                    len(self.cluster_topology.brokers),
                )
            )

        non_full_rgs = [
            rg
            for rg in self.cluster_topology.rgs.values()
            if rg.count_replica(partition) < len(rg.brokers)
        ]
        for _ in range(count):
            total_replicas = sum(
                rg.count_replica(partition)
                for rg in non_full_rgs
            )
            opt_replicas, _ = compute_optimum(
                len(non_full_rgs),
                total_replicas,
            )
            under_replicated_rgs = [
                rg
                for rg in non_full_rgs
                if rg.count_replica(partition) < opt_replicas
            ]
            candidate_rgs = under_replicated_rgs or non_full_rgs
            rg = min(candidate_rgs, key=lambda rg: len(rg.partitions))

            rg.add_replica(partition)

            if rg.count_replica(partition) >= len(rg.brokers):
                non_full_rgs.remove(rg)

    def remove_replica(self, partition_name: tuple[str, int], osr_broker_ids: set[int], count: int = 1) -> None:
        """Remove one replica of a partition from the cluster.

        The replication-group to remove from is determined as follows:
            1. Find all replication-groups that contain at least one
                out-of-sync replica for this partition.
            2. Of these, find replication-groups with more than the average
                number of replicas of this partition.
            3. Choose the replication-group with the most overall partitions.
            4. Repeat steps 1-3 with in-sync replicas

        After this operation, the preferred leader for this partition will
        be set to the broker that leads the fewest other partitions, even if
        the current preferred leader is not removed.
        This is done to keep the number of preferred replicas balanced across
        brokers in the cluster.

        :param partition_name: (topic_id, partition_id) of the partition to
            remove replicas of.
        :param osr_broker_ids: A list of the partition's out-of-sync broker ids.
        :param count: The number of replicas to remove.
        :raises: InvalidReplicationFactorError when count is greater than the
        replication factor of the partition.
        """
        pass
