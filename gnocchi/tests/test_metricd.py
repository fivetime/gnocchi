#
# Licensed under the Apache License, Version 2.0 (the "License"); you may
# not use this file except in compliance with the License. You may obtain
# a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
# WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
# License for the specific language governing permissions and limitations
# under the License.
import types
from unittest import mock

import fixtures
from testtools import testcase
import tooz
from tooz import coordination

from gnocchi.cli import metricd
from gnocchi import incoming


class TestMetricProcessorGroup(testcase.TestCase):
    """The partitioning of the sacks, with the file driver of tooz."""

    SACKS = [incoming.Sack(i, 128, "sack%d" % i) for i in range(128)]

    def setUp(self):
        super(TestMetricProcessorGroup, self).setUp()
        self.url = "file://" + self.useFixture(fixtures.TempDir()).path
        self.conf = types.SimpleNamespace(metricd=types.SimpleNamespace(
            metric_processing_delay=60, processing_replicas=1))
        self.processors = [self._processor(i) for i in range(3)]

    def _processor(self, worker_id):
        p = metricd.MetricProcessor(worker_id, self.conf)
        p.member_id = b"member%d" % worker_id
        p.coord = coordination.get_coordinator(self.url, p.member_id)
        p.coord.start()
        self.addCleanup(p.coord.stop)
        p.incoming = mock.Mock()
        p.incoming.iter_sacks.side_effect = lambda: iter(self.SACKS)
        p.fallback_tasks = list(self.SACKS)
        p.partitioner = p.coord.join_partitioned_group(
            p.GROUP_ID, partitions=200)
        return p

    @staticmethod
    def _sacks(processor):
        # What it does once per metric_processing_delay
        processor._get_sacks_to_process.cache_clear()
        return processor._get_sacks_to_process()

    def _members(self):
        p = self.processors[0]
        return p.coord.get_members(p.GROUP_ID).get()

    @staticmethod
    def _lose_membership(processor):
        # What happens when its lease expires
        processor.coord.leave_group(processor.GROUP_ID).get()

    def assertEachSackHasOneProcessor(self, processors):
        for p in processors:
            self._sacks(p)
        sacks = [s for p in processors for s in self._sacks(p)]
        self.assertEqual(len(self.SACKS), len(sacks))
        self.assertEqual(set(self.SACKS), set(sacks))

    def test_partitioned(self):
        self.assertEachSackHasOneProcessor(self.processors)

    def test_lost_member_joins_again(self):
        self.assertEachSackHasOneProcessor(self.processors)
        self._lose_membership(self.processors[1])
        self._sacks(self.processors[0])
        self.assertEqual({b"member0", b"member2"}, self._members())

        self._sacks(self.processors[1])
        self.assertEqual({b"member0", b"member1", b"member2"},
                         self._members())
        self.assertEachSackHasOneProcessor(self.processors)

    def test_all_members_lost_join_again(self):
        self.assertEachSackHasOneProcessor(self.processors)
        for p in self.processors:
            self._lose_membership(p)
        self.assertEachSackHasOneProcessor(self.processors)
        self.assertEqual({b"member0", b"member1", b"member2"},
                         self._members())

    def test_member_gone_for_good(self):
        self.assertEachSackHasOneProcessor(self.processors)
        self._lose_membership(self.processors[2])
        self.assertEachSackHasOneProcessor(self.processors[:2])

    def test_member_missing_in_ring(self):
        # E.g. it joined while the ring was built
        self.assertEachSackHasOneProcessor(self.processors)
        self.processors[0].partitioner.ring.remove_node(b"member2")
        self._lose_membership(self.processors[2])
        with mock.patch.object(metricd.LOG, "error") as error:
            self.assertEachSackHasOneProcessor(self.processors[:2])
        error.assert_not_called()

    def test_backend_unavailable(self):
        p = self.processors[0]
        self.assertEachSackHasOneProcessor(self.processors)
        before = self._sacks(p)
        with mock.patch.object(p.coord, "get_members",
                               side_effect=tooz.ToozError("unavailable")):
            self.assertEqual(before, self._sacks(p))
        self.assertEqual(before, self._sacks(p))

    def test_partitioning_not_implemented(self):
        p = self.processors[0]
        del p.partitioner
        with mock.patch.object(metricd.LOG, "error") as error:
            with mock.patch.object(p.coord, "get_members",
                                   side_effect=tooz.NotImplemented("none")):
                self.assertEqual(self.SACKS, self._sacks(p))
        error.assert_not_called()
