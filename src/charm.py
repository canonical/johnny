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

import dataclasses
import json
import logging
import re
from typing import Any

import interface_ceph_client.ceph_client as ceph_client
from ops.charm import CharmBase
from ops.framework import EventBase
from ops.main import main
from ops.model import ActiveStatus, BlockedStatus

CEPH_RELATION = "ceph"
CEPH_RGW_RELATION = "ceph-rgw-ready"
ROLE_ASSIGNMENT_RELATION = "role-assignment"
ASSIGNMENTS_KEY = "assignments"

logger = logging.getLogger(__name__)


@dataclasses.dataclass(frozen=True)
class RegisteredUnit:
    """A unit registered on the role-assignment relation."""

    unit_name: str
    model_name: str
    application_name: str
    machine_id: str | None = None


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

        role_assignment_events = self.on[ROLE_ASSIGNMENT_RELATION]
        self.framework.observe(
            role_assignment_events.relation_joined,
            self._on_role_assignment_changed,
        )
        self.framework.observe(
            role_assignment_events.relation_changed,
            self._on_role_assignment_changed,
        )
        self.framework.observe(
            role_assignment_events.relation_departed,
            self._on_role_assignment_departed,
        )
        self.framework.observe(
            self.on.config_changed,
            self._on_config_changed,
        )
        self.framework.observe(
            self.on.leader_elected,
            self._on_leader_elected,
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

    def _on_role_assignment_changed(self, event: EventBase) -> None:
        """Re-publish role assignments after relation membership/data changes."""
        del event
        self._publish_role_assignments()

    def _on_role_assignment_departed(self, event: EventBase) -> None:
        """Remove the departing unit from the published assignment map."""
        departing_unit = getattr(event, "departing_unit", None)
        if departing_unit is None:
            self._publish_role_assignments()
            return
        self._publish_role_assignments(
            departing_units_by_relation={event.relation.id: departing_unit.name}
        )

    def _on_config_changed(self, event: EventBase) -> None:
        """Re-publish role assignments after topology/default config changes."""
        del event
        self._publish_role_assignments()

    def _on_leader_elected(self, event: EventBase) -> None:
        """Re-publish role assignments when this unit becomes leader."""
        del event
        self._publish_role_assignments()

    def _publish_role_assignments(
        self, departing_units_by_relation: dict[int, str] | None = None
    ) -> None:
        """Write assignment maps to every role-assignment relation.

        Johnny is the provider side of the role-assignment interface. Each
        relation gets only the assignments for the units registered on that
        relation, as required by the interface specification.
        """
        if not self.unit.is_leader():
            return

        topology, error = self._load_role_assignment_topology()
        if error:
            logger.error("Invalid role assignment configuration: %s", error)
            self.unit.status = BlockedStatus(error)
            return

        relations = list(self.model.relations.get(ROLE_ASSIGNMENT_RELATION, []))
        departing_units_by_relation = departing_units_by_relation or {}
        registrations_by_relation = {}
        for relation in relations:
            registered_units = self._get_registered_units(relation)
            departing_unit_name = departing_units_by_relation.get(relation.id)
            if departing_unit_name:
                registered_units = [
                    registered_unit
                    for registered_unit in registered_units
                    if registered_unit.unit_name != departing_unit_name
                ]
            registrations_by_relation[relation] = registered_units
        duplicate_unit_names = self._duplicate_unit_names(
            unit
            for registrations in registrations_by_relation.values()
            for unit in registrations
        )

        for relation, registered_units in registrations_by_relation.items():
            if topology is None:
                assignments = self._build_default_assignments(
                    registered_units, duplicate_unit_names
                )
            else:
                assignments = self._build_topology_assignments(
                    registered_units, duplicate_unit_names, topology
                )
            relation.data[self.app][ASSIGNMENTS_KEY] = json.dumps(
                assignments, sort_keys=True
            )

    def _load_role_assignment_topology(
        self,
    ) -> tuple[dict[str, dict[str, Any]] | None, str | None]:
        """Return configured topology, or ``None`` for default assignment mode."""
        raw_topology = str(self.config.get("role-assignments") or "").strip()
        if not raw_topology:
            return None, self._validate_default_assignment_config()

        try:
            parsed = json.loads(raw_topology)
        except json.JSONDecodeError as exc:
            return None, f"role-assignments is not valid JSON: {exc.msg}"

        if not isinstance(parsed, dict):
            return None, "role-assignments must be a JSON object"

        if "units" in parsed or "machines" in parsed:
            units = parsed.get("units", {})
            machines = parsed.get("machines", {})
        else:
            # Convenience form: {"app/0": {"roles": [...]}}
            units = parsed
            machines = {}

        if not isinstance(units, dict):
            return None, "role-assignments.units must be a JSON object"
        if not isinstance(machines, dict):
            return None, "role-assignments.machines must be a JSON object"

        return {"units": units, "machines": machines}, None

    def _validate_default_assignment_config(self) -> str | None:
        """Return a message when the default assignment config is invalid."""
        try:
            self._default_assignment_limit()
            self._default_assignment_roles()
            self._default_assignment_workload_params()
        except ValueError as exc:
            return str(exc)
        return None

    def _get_registered_units(self, relation) -> list[RegisteredUnit]:
        """Read registered requirer units from a role-assignment relation."""
        if relation.app is None:
            model_name = ""
            application_name = ""
        else:
            app_data = relation.data[relation.app]
            model_name = app_data.get("model-name", "")
            application_name = app_data.get("application-name") or relation.app.name

        registered_units: list[RegisteredUnit] = []
        for unit in sorted(relation.units, key=lambda unit: unit.name):
            unit_data = relation.data[unit]
            unit_name = unit_data.get("unit-name")
            if not unit_name:
                continue
            registered_units.append(
                RegisteredUnit(
                    unit_name=unit_name,
                    model_name=model_name,
                    application_name=application_name,
                    machine_id=unit_data.get("machine-id"),
                )
            )
        return registered_units

    def _build_default_assignments(
        self,
        registered_units: list[RegisteredUnit],
        duplicate_unit_names: set[str],
    ) -> dict[str, dict[str, Any]]:
        """Assign the configured default roles to the first configured units."""
        roles = self._default_assignment_roles()
        workload_params = self._default_assignment_workload_params()
        assignment_limit = self._default_assignment_limit()

        assignments: dict[str, dict[str, Any]] = {}
        for index, registered_unit in enumerate(
            sorted(registered_units, key=self._registered_unit_sort_key)
        ):
            if registered_unit.unit_name in duplicate_unit_names:
                assignments[registered_unit.unit_name] = self._error_assignment(
                    "duplicate unit-name registered across role-assignment relations"
                )
            elif index < assignment_limit:
                assignments[registered_unit.unit_name] = self._assigned_assignment(
                    roles, workload_params
                )
            else:
                assignments[registered_unit.unit_name] = {"status": "pending"}
        return assignments

    def _build_topology_assignments(
        self,
        registered_units: list[RegisteredUnit],
        duplicate_unit_names: set[str],
        topology: dict[str, dict[str, Any]],
    ) -> dict[str, dict[str, Any]]:
        """Resolve configured unit/machine topology for registered units."""
        assignments: dict[str, dict[str, Any]] = {}
        unit_topology = topology["units"]
        machine_topology = topology["machines"]

        for registered_unit in registered_units:
            if registered_unit.unit_name in duplicate_unit_names:
                assignments[registered_unit.unit_name] = self._error_assignment(
                    "duplicate unit-name registered across role-assignment relations"
                )
                continue

            try:
                unit_config = self._assignment_config(
                    unit_topology.get(registered_unit.unit_name)
                )
                machine_config = None
                if registered_unit.machine_id:
                    machine_config = self._assignment_config(
                        machine_topology.get(registered_unit.machine_id)
                    )

                if unit_config is None and machine_config is None:
                    assignments[registered_unit.unit_name] = self._error_assignment(
                        "unit not found in topology"
                    )
                    continue

                assignments[registered_unit.unit_name] = self._resolve_assignment(
                    registered_unit, unit_config, machine_config
                )
            except ValueError as exc:
                assignments[registered_unit.unit_name] = self._error_assignment(str(exc))

        return assignments

    def _resolve_assignment(
        self,
        registered_unit: RegisteredUnit,
        unit_config: dict[str, Any] | None,
        machine_config: dict[str, Any] | None,
    ) -> dict[str, Any]:
        """Resolve one unit assignment using role-assignment precedence rules."""
        explicit_status = self._explicit_status(unit_config, machine_config)
        if explicit_status == "error":
            message = self._config_message(unit_config, machine_config)
            return self._error_assignment(message or "unit assignment is in error")
        if explicit_status == "pending":
            return {"status": "pending"}

        roles_config = None
        if unit_config and "roles" in unit_config:
            roles_config = unit_config["roles"]
        elif machine_config and "roles" in machine_config:
            roles_config = machine_config["roles"]

        if roles_config is None:
            return {"status": "pending"}

        roles = self._normalise_roles(roles_config)
        workload_params: dict[str, Any] = {}
        if machine_config:
            workload_params.update(
                self._machine_workload_params(
                    machine_config, registered_unit.application_name
                )
            )
        if unit_config:
            unit_workload_params = unit_config.get("workload-params", {})
            if unit_workload_params and not isinstance(unit_workload_params, dict):
                raise ValueError("unit workload-params must be a JSON object")
            workload_params.update(unit_workload_params)

        return self._assigned_assignment(roles, workload_params)

    def _explicit_status(
        self,
        unit_config: dict[str, Any] | None,
        machine_config: dict[str, Any] | None,
    ) -> str | None:
        """Return an explicit pending/error status from config, if present."""
        if unit_config and unit_config.get("status") in {"pending", "error"}:
            return unit_config["status"]
        if machine_config and machine_config.get("status") in {"pending", "error"}:
            return machine_config["status"]
        return None

    def _config_message(
        self,
        unit_config: dict[str, Any] | None,
        machine_config: dict[str, Any] | None,
    ) -> str | None:
        """Return a configured message from unit config before machine config."""
        if unit_config and isinstance(unit_config.get("message"), str):
            return unit_config["message"]
        if machine_config and isinstance(machine_config.get("message"), str):
            return machine_config["message"]
        return None

    def _assignment_config(self, value: Any) -> dict[str, Any] | None:
        """Return an assignment config object, or None when absent."""
        if value is None:
            return None
        if not isinstance(value, dict):
            raise ValueError("assignment topology entries must be JSON objects")
        return value

    def _machine_workload_params(
        self, machine_config: dict[str, Any], application_name: str
    ) -> dict[str, Any]:
        """Return the app-scoped machine-level workload params for one unit."""
        workload_params = machine_config.get("workload-params", {})
        if workload_params and not isinstance(workload_params, dict):
            raise ValueError("machine workload-params must be a JSON object")
        if not workload_params:
            return {}

        if application_name and application_name in workload_params:
            app_params = workload_params[application_name]
            if not isinstance(app_params, dict):
                raise ValueError(
                    "machine workload-params application entries must be JSON objects"
                )
            return dict(app_params)

        # The spec scopes machine-level workload params by application name. For
        # small test topologies, also accept an unscoped object when it does not
        # look like an app-to-params map.
        if all(isinstance(value, dict) for value in workload_params.values()):
            return {}
        return dict(workload_params)

    def _default_assignment_limit(self) -> int:
        """Return how many units get default assignments."""
        assignment_limit = self.config.get("default-assignment-limit")
        if not isinstance(assignment_limit, int):
            raise ValueError("default-assignment-limit must be an integer")
        if assignment_limit < 0:
            raise ValueError(
                "default-assignment-limit must be greater than or equal to 0"
            )
        return assignment_limit

    def _default_assignment_roles(self) -> tuple[str, ...]:
        """Return configured default roles."""
        return self._normalise_roles(self.config.get("default-assignment-roles"))

    def _default_assignment_workload_params(self) -> dict[str, Any]:
        """Return configured default workload params."""
        raw_params = str(self.config.get("default-assignment-workload-params") or "{}")
        try:
            workload_params = json.loads(raw_params)
        except json.JSONDecodeError as exc:
            raise ValueError(
                f"default-assignment-workload-params is not valid JSON: {exc.msg}"
            ) from exc
        if not isinstance(workload_params, dict):
            raise ValueError("default-assignment-workload-params must be a JSON object")
        return workload_params

    def _normalise_roles(self, roles: Any) -> tuple[str, ...]:
        """Return role config as a tuple of strings."""
        if isinstance(roles, str):
            normalised_roles = tuple(
                role.strip() for role in roles.split(",") if role.strip()
            )
        elif isinstance(roles, list):
            normalised_roles = tuple(roles)
        else:
            raise ValueError("roles must be a comma-separated string or list of strings")

        if not all(isinstance(role, str) for role in normalised_roles):
            raise ValueError("roles must contain only strings")
        return normalised_roles

    def _assigned_assignment(
        self, roles: tuple[str, ...], workload_params: dict[str, Any]
    ) -> dict[str, Any]:
        """Return an assigned role-assignment payload."""
        assignment: dict[str, Any] = {"status": "assigned", "roles": list(roles)}
        if workload_params:
            assignment["workload-params"] = workload_params
        return assignment

    def _error_assignment(self, message: str) -> dict[str, str]:
        """Return an error role-assignment payload."""
        return {"status": "error", "message": message}

    def _duplicate_unit_names(self, registered_units) -> set[str]:
        """Return unit names that appear more than once."""
        counts: dict[str, int] = {}
        for registered_unit in registered_units:
            counts[registered_unit.unit_name] = (
                counts.get(registered_unit.unit_name, 0) + 1
            )
        return {unit_name for unit_name, count in counts.items() if count > 1}

    def _registered_unit_sort_key(self, registered_unit: RegisteredUnit):
        """Sort app/N unit names numerically by unit number when possible."""
        match = re.match(r"^(?P<app>.+)/(?P<number>\d+)$", registered_unit.unit_name)
        if match:
            return (match.group("app"), int(match.group("number")))
        return (registered_unit.unit_name, -1)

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
