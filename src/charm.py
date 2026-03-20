#!/usr/bin/env python3

# Copyright 2026 Canonical Ltd.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Johnny charm.

A narrowly scoped Ceph client test charm used by integration suites.
"""

import json

import interface_ceph_client.ceph_client as ceph_client
from ops.charm import CharmBase
from ops.framework import EventBase
from ops.main import main
from ops.model import ActiveStatus, BlockedStatus

CEPH_RELATION = "ceph"
CEPH_RGW_RELATION = "ceph-rgw-ready"


class JohnnyCharm(CharmBase):
    """Minimal Ceph client requirer used in integration tests."""

    def __init__(self, framework) -> None:
        super().__init__(framework)
        self.ceph = ceph_client.CephClientRequires(self, CEPH_RELATION)
        self.framework.observe(self.ceph.on.broker_available, self.request_pools)

        self.framework.observe(
            self.on[CEPH_RGW_RELATION].relation_changed,
            self._on_rgw_ready_changed,
        )
        self.framework.observe(
            self.on[CEPH_RGW_RELATION].relation_broken,
            self._on_rgw_ready_broken,
        )

        self.unit.status = ActiveStatus()

    def request_pools(self, event: EventBase) -> None:
        """Request a replicated pool from the related Ceph provider."""
        del event
        self.ceph.create_replicated_pool(
            name=f"{self.app.name}-metadata",
            replicas=3,
            weight=0.4,
            app_name=self.app.name,
        )

    def _on_rgw_ready_changed(self, event: EventBase) -> None:
        """Reflect RGW readiness from remote application data."""
        del event
        if self._is_rgw_ready():
            self.unit.status = ActiveStatus()
        else:
            self.unit.status = BlockedStatus("RGW is not ready")

    def _on_rgw_ready_broken(self, event: EventBase) -> None:
        """Return to active when the RGW-ready relation is removed."""
        del event
        self.unit.status = ActiveStatus()

    def _get_remote_app_data(self, relation_name: str, key: str) -> str | None:
        """Return a value from remote app data for a relation, if present."""
        relation = self.model.get_relation(relation_name)
        if not relation or not relation.app:
            return None

        return relation.data[relation.app].get(key)

    def _is_rgw_ready(self) -> bool:
        """Return whether the remote RGW provider reports itself ready."""
        is_ready = self._get_remote_app_data(CEPH_RGW_RELATION, "ready")
        return bool(is_ready and json.loads(is_ready))


if __name__ == "__main__":
    main(JohnnyCharm)
