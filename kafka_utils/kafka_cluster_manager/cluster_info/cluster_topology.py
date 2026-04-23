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
from collections import OrderedDict
from typing import Any
from typing import Callable

from .broker import Broker
from .error import InvalidBrokerIdError
from .error import InvalidPartitionError
from .partition import Partition
from .partition_measurer import PartitionMeasurer
from .rg import ReplicationGroup
from .topic import Topic


class ClusterTopology:
    """Represent a Kafka cluster and functionalities supported over the cluster.

        :param assignment: cluster assignment is a dict (topic, partition): replicas
        :param brokers: dict representing the active brokers of the
            cluster broker_id: metadata (metadata is the content of the zookeeper
            node of the broker)
        :param partition_measurer: Instance of PartitionMeasurer to use when
            assigning partitions a weight and size.
        :param extract_group: function used to extract the replication group
            from each broker. The extract_group function is called for each
            broker passing the Broker object as argument. It should return a
            string representing the ReplicationGroup id.
    """

    def __init__(
        self,
        assignment: dict[tuple[str, int], list[int]],
        brokers: dict[int, dict[str, Any] | None],
        partition_measurer: PartitionMeasurer,
        extract_group: Callable[[Broker], str],
    ) -> None:
        self.extract_group = extract_group
        self.partition_measurer = partition_measurer
        self.log = logging.getLogger(self.__class__.__name__)
        self.topics: dict[str, Topic] = {}
        self.rgs: dict[str, ReplicationGroup] = {}
        self.brokers: dict[int, Broker] = {}
        self.partitions: dict[tuple[str, int], Partition] = {}
        self._build_brokers(brokers)
        self._build_partitions(assignment)
        self.log.debug(
            'Total partitions in cluster {partitions}'.format(
                partitions=len(self.partitions),
            ),
        )
        self.log.debug(
            'Total replication-groups in cluster {rgs}'.format(
                rgs=len(self.rgs),
            ),
        )
        self.log.debug(
            'Total brokers in cluster {brokers}'.format(
                brokers=len(self.brokers),
            ),
        )

    def _build_brokers(self, brokers: dict[int, dict[str, Any] | None]) -> None:
        """Build broker objects using broker-ids."""
        pass

    def _create_broker(self, broker_id: int, metadata: dict[str, Any] | None = None) -> Broker:
        """Create a broker object and assign to a replication group.
        A broker object with no metadata is considered inactive.
        An inactive broker may or may not belong to a group.
        """
        pass

    def _build_partitions(self, assignment: dict[tuple[str, int], list[int]]) -> None:
        """Builds all partition objects and update corresponding broker and
        topic objects.
        """
        pass

    @property
    def active_brokers(self) -> set[Broker]:
        """Set of brokers that are not inactive or decommissioned."""
        pass

    @property
    def assignment(self) -> dict[tuple[str, int], list[int]]:
        pass

    def replace_broker(self, source_id: int, dest_id: int) -> None:
        """Move all partitions in source broker to destination broker.

        :param source_id: source broker-id
        :param dest_id: destination broker-id, or None (to remove source broker)
        :raises: InvalidBrokerIdError, when either of given broker-ids is invalid.
        """
        pass

    def update_cluster_topology(self, assignment: dict[tuple[str, int], list[int]]) -> None:
        """Modify the cluster-topology with given assignment.

        Change the replica set of partitions as in given assignment.

        :param assignment: dict representing actions to be used to update the current
        cluster-topology
        :raises: InvalidBrokerIdError when broker-id is invalid
        :raises: InvalidPartitionError when partition-name is invalid
        """
        try:
            for partition_name, replica_ids in assignment.items():
                try:
                    new_replicas = [self.brokers[b_id] for b_id in replica_ids]
                except KeyError:
                    self.log.error(
                        "Invalid replicas %s for topic-partition %s-%s.",
                        ', '.join([str(id) for id in replica_ids]),
                        partition_name[0],
                        partition_name[1],
                    )
                    raise InvalidBrokerIdError(
                        "Invalid replicas {}.".format(
                            ', '.join([str(id) for id in replica_ids])
                        ),
                    )
                try:
                    partition = self.partitions[partition_name]
                    old_replicas = [broker for broker in partition.replicas]

                    # No change needed. Save ourself some CPU time.
                    # Replica order matters as the first one is the leader.
                    if new_replicas == old_replicas:
                        continue

                    # Remove old partitions from broker
                    # This also updates partition replicas
                    for broker in old_replicas:
                        broker.remove_partition(partition)

                    # Add new partition to brokers
                    for broker in new_replicas:
                        broker.add_partition(partition)
                except KeyError:
                    self.log.error(
                        "Invalid topic-partition %s-%s.",
                        partition_name[0],
                        partition_name[1],
                    )
                    raise InvalidPartitionError(
                        "Invalid topic-partition {}-{}."
                        .format(partition_name[0], partition_name[1]),
                    )
        except KeyError:
            self.log.error(f"Could not parse given assignment {assignment}")
            raise
