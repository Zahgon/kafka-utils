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
import json
import logging
import sys
from collections import defaultdict

import humanfriendly

from kafka_utils.kafka_cluster_manager. \
    cluster_info.cluster_topology import ClusterTopology
from kafka_utils.util.validation import assignment_to_plan
from kafka_utils.util.zookeeper import ZK

DEFAULT_MAX_MOVEMENT_SIZE = float('inf')


class ClusterManagerCmd:
    """Interface used by all kafka_cluster_manager commands
    The attributes cluster_config, args and zk are initialized on run().
    """

    log = logging.getLogger("ClusterManager")

    def __init__(self):
        self.cluster_config = None
        self.args = None
        self.zk = None

    def build_subparser(self, subparsers):
        """Build the command subparser.

        :param subparsers: argpars subparsers
        :returns: subparser
        """
        raise NotImplementedError("Implement in subclass")

    def run_command(self, cluster_topology, cluster_balancer):
        """Implement the command logic.
        When run_command is called cluster_config, args, and zk are already
        initialized.
        """
        raise NotImplementedError("Implement in subclass")

    def run(
            self,
            cluster_config,
            rg_parser,
            partition_measurer,
            cluster_balancer,
            args,
    ):
        """Initialize cluster_config, args, and zk then call run_command."""
        pass

    def add_subparser(self, subparsers):
        pass

    def execute_plan(self, plan, allow_rf_change=False, allow_rf_mismatch=False):
        """Save proposed-plan and execute the same if requested."""
        pass

    def should_execute(self):
        """Confirm if proposed-plan should be executed."""
        pass

    def is_reassignment_pending(self):
        """Return True if there are reassignment tasks pending."""
        pass

    def process_assignment(self, assignment, allow_rf_change=False, allow_rf_mismatch=False):
        pass

    def get_reduced_assignment(
        self,
        original_assignment,
        cluster_topology,
        max_partition_movements,
        max_leader_only_changes,
        max_movement_size=DEFAULT_MAX_MOVEMENT_SIZE,
        force_progress=False,
    ):
        """Reduce the assignment based on the total actions.

        Actions represent actual partition movements
        and/or changes in preferred leader.
        Get the difference of original and proposed assignment
        and take the subset of this plan for given limit.

        Argument(s):
        original_assignment:    Current assignment of cluster in zookeeper
        cluster_topology:       Cluster topology containing the new proposed-assignment of cluster
        max_partition_movements:Maximum number of partition-movements in
                                final set of actions
        max_leader_only_changes:Maximum number of actions with leader only changes
        max_movement_size:      Maximum size, in bytes, to move in final set of actions
        force_progress:         Whether to force progress if max_movement_size is too small
        :return:
        :reduced_assignment:    Final reduced assignment
        """
        pass

    def _extract_actions_unique_topics(self, movement_counts, max_movements, cluster_topology, max_movement_size):
        """Extract actions limiting to given max value such that
           the resultant has the minimum possible number of duplicate topics.

           Algorithm:
           1. Group actions by by topic-name: {topic: action-list}
           2. Iterate through the dictionary in circular fashion and keep
              extracting actions with until max_partition_movements
              are reached.
           :param movement_counts: list of tuple ((topic, partition), movement count)
           :param max_movements: max number of movements to extract
           :param cluster_topology: cluster topology containing the new proposed assignment for the cluster
           :param max_movement_size: maximum size of data to move at a time in extracted actions
           :return: list of tuple (topic, partitions) to include in the reduced plan
        """
        pass

    def confirm_execution(self):
        """Confirm from your if proposed-plan be executed."""
        pass

    def write_json_plan(self, proposed_layout, proposed_plan_file):
        """Dump proposed json plan to given output file for future usage."""
        pass

    # For use in commands that accept topic filters, e.g. replace-broker and preferred-replica-election
    def get_topic_filter(self):
        pass
