# Copyright European Organization for Nuclear Research (CERN) since 2012
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""
Network circuits (e.g. SENSE paths) provisioned for the transfers of a rule.

Rucio and the circuit provider (e.g. the SENSE Data Movement Manager, DMM) only talk
through the message broker:

* Rucio -> provider: ``circuit-request`` and ``circuit-release`` events, queued in the
  messages table in the same transaction as the state change and delivered by hermes.
* provider -> Rucio: ``circuit-provisioning``, ``circuit-active``, ``circuit-failed`` and
  ``circuit-released`` events, consumed by the conveyor-circuit-receiver daemon and
  applied with :func:`handle_circuit_message`.

Provider messages use the same envelope as hermes::

    {"event_type": "circuit-active",
     "payload": {"circuit_id": "...", "sequence": 3, "external_id": "...",
                 "src_endpoint": "host:port", "dst_endpoint": "host:port",
                 "bandwidth": 10000, "expires_at": "2026-12-09T12:00:00Z", "reason": "..."}}

Delivery is at least once and unordered, so every provider message carries a sequence
number which must grow with each message the provider sends for a circuit; Rucio drops
any message whose sequence is not above the last one it applied, and any message which
would move the circuit backwards (see ALLOWED_TRANSITIONS).

The endpoints of an active circuit are where FTS will be told to move data, so Rucio only
accepts endpoints allowed by the ``sense_endpoints`` attribute of the RSE at that end.
"""

import ipaddress
import logging
import uuid
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any, Optional
from urllib.parse import urlsplit

from sqlalchemy import and_, or_, select, update

from rucio.common.constants import RseAttr
from rucio.common.exception import CircuitNotFound, InvalidObject
from rucio.core.message import add_message
from rucio.core.rse import get_rse_attribute, get_rse_name
from rucio.db.sqla import models
from rucio.db.sqla.constants import CircuitState
from rucio.db.sqla.session import read_session, transactional_session

if TYPE_CHECKING:
    from collections.abc import Iterable, Iterator

    from sqlalchemy.orm import Session

    from rucio.common.types import LoggerFunction

DEFAULT_PROVIDER = 'sense'

# Events sent by Rucio
EVENT_REQUEST = 'circuit-request'
EVENT_RELEASE = 'circuit-release'

# Events sent by the provider, and the state each one moves the circuit to
PROVIDER_EVENTS = {
    'circuit-provisioning': CircuitState.PROVISIONING,
    'circuit-active': CircuitState.ACTIVE,
    'circuit-failed': CircuitState.FAILED,
    'circuit-released': CircuitState.RELEASED,
}

# States in which a rule's circuit still counts as wanted: no second one is requested meanwhile
OPEN_STATES = (CircuitState.REQUESTED, CircuitState.PROVISIONING, CircuitState.ACTIVE)

# The states a provider message may move a circuit to, from each state. ACTIVE -> ACTIVE renews
# the circuit (or moves its endpoints). REQUESTED and RELEASING are only ever set by Rucio, so a
# late circuit-active for a circuit Rucio already gave up on is dropped.
ALLOWED_TRANSITIONS = {
    CircuitState.REQUESTED: {CircuitState.PROVISIONING, CircuitState.ACTIVE, CircuitState.FAILED, CircuitState.RELEASED},
    CircuitState.PROVISIONING: {CircuitState.PROVISIONING, CircuitState.ACTIVE, CircuitState.FAILED, CircuitState.RELEASED},
    CircuitState.ACTIVE: {CircuitState.ACTIVE, CircuitState.FAILED, CircuitState.RELEASED},
    CircuitState.RELEASING: {CircuitState.FAILED, CircuitState.RELEASED},
    CircuitState.RELEASED: set(),
    CircuitState.FAILED: set(),
}


def _utcnow() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _circuit_payload(circuit: models.TransferCircuit, *, session: "Session") -> dict[str, Any]:
    return {
        'circuit_id': circuit.id,
        'provider': circuit.provider,
        'rule_id': circuit.rule_id,
        'src_rse': get_rse_name(circuit.src_rse_id, session=session),
        'src_rse_id': circuit.src_rse_id,
        'dst_rse': get_rse_name(circuit.dst_rse_id, session=session),
        'dst_rse_id': circuit.dst_rse_id,
    }


@transactional_session
def request_circuit(
        rule_id: str,
        src_rse_id: str,
        dst_rse_id: str,
        *,
        provider: str = DEFAULT_PROVIDER,
        activity: Optional[str] = None,
        priority: Optional[int] = None,
        bytes_: Optional[int] = None,
        session: "Session",
        logger: "LoggerFunction" = logging.log,
) -> dict[str, Any]:
    """
    Return the open circuit of the rule between the two RSEs, or request a new one from the provider.

    :param rule_id:    The rule the circuit carries the transfers of.
    :param src_rse_id: The RSE the circuit starts at.
    :param dst_rse_id: The RSE the circuit ends at.
    :param provider:   Which circuit provider to ask.
    :param activity:   Passed on to the provider, to size and prioritise the circuit.
    :param priority:   Passed on to the provider, to size and prioritise the circuit.
    :param bytes_:     Passed on to the provider, to size and prioritise the circuit.
    :returns:          The circuit, as a dictionary.
    """
    circuit = _get_open_circuit(rule_id, src_rse_id, dst_rse_id, provider=provider, session=session)
    if circuit:
        return circuit.to_dict()

    circuit = models.TransferCircuit(rule_id=rule_id, src_rse_id=src_rse_id, dst_rse_id=dst_rse_id,
                                     provider=provider, state=CircuitState.REQUESTED, sequence=0)
    circuit.save(session=session)

    payload = _circuit_payload(circuit, session=session)
    payload.update({'activity': activity, 'priority': priority, 'bytes': bytes_})
    add_message(EVENT_REQUEST, payload, session=session)
    logger(logging.INFO, 'Requested %s circuit %s for rule %s: %s -> %s',
           provider, circuit.id, rule_id, payload['src_rse'], payload['dst_rse'])
    return circuit.to_dict()


def _get_open_circuit(
        rule_id: str,
        src_rse_id: str,
        dst_rse_id: str,
        *,
        provider: str,
        session: "Session",
) -> Optional[models.TransferCircuit]:
    now = _utcnow()
    stmt = select(
        models.TransferCircuit
    ).where(
        and_(models.TransferCircuit.rule_id == rule_id,
             models.TransferCircuit.src_rse_id == src_rse_id,
             models.TransferCircuit.dst_rse_id == dst_rse_id,
             models.TransferCircuit.provider == provider,
             models.TransferCircuit.state.in_(OPEN_STATES),
             # An expired circuit can't carry transfers any more, even before expire_circuits() catches up with it
             or_(models.TransferCircuit.state != CircuitState.ACTIVE,
                 models.TransferCircuit.expires_at.is_(None),
                 models.TransferCircuit.expires_at > now))
    ).order_by(
        models.TransferCircuit.created_at.desc()
    )
    return session.execute(stmt).scalars().first()


@read_session
def get_circuit(circuit_id: str, *, session: "Session") -> dict[str, Any]:
    """
    :param circuit_id: The circuit's id.
    :returns:          The circuit, as a dictionary.
    :raises CircuitNotFound: If there is no such circuit.
    """
    circuit = session.get(models.TransferCircuit, circuit_id)
    if not circuit:
        raise CircuitNotFound(f'Transfer circuit {circuit_id} does not exist')
    return circuit.to_dict()


@read_session
def list_circuits(
        rule_id: Optional[str] = None,
        states: "Optional[Iterable[CircuitState]]" = None,
        *,
        session: "Session",
) -> "Iterator[dict[str, Any]]":
    """
    List circuits, newest first.

    :param rule_id: Only the circuits of this rule.
    :param states:  Only the circuits in one of these states.
    """
    stmt = select(models.TransferCircuit)
    if rule_id:
        stmt = stmt.where(models.TransferCircuit.rule_id == rule_id)
    if states is not None:
        stmt = stmt.where(models.TransferCircuit.state.in_(list(states)))
    stmt = stmt.order_by(models.TransferCircuit.created_at.desc())
    for circuit in session.execute(stmt).scalars():
        yield circuit.to_dict()


@read_session
def get_usable_circuit(
        rule_id: str,
        src_rse_id: str,
        dst_rse_id: str,
        *,
        provider: str = DEFAULT_PROVIDER,
        session: "Session",
) -> Optional[dict[str, Any]]:
    """
    The circuit transfers of the rule between the two RSEs should go over right now, if there is one:
    active, not expired, and with both endpoints known.
    """
    circuit = _get_open_circuit(rule_id, src_rse_id, dst_rse_id, provider=provider, session=session)
    if circuit and circuit.state == CircuitState.ACTIVE and circuit.src_endpoint and circuit.dst_endpoint:
        return circuit.to_dict()
    return None


def _release(circuit: models.TransferCircuit, reason: str, *, session: "Session") -> None:
    circuit.state = CircuitState.RELEASING
    payload = _circuit_payload(circuit, session=session)
    payload.update({'external_id': circuit.external_id, 'reason': reason})
    add_message(EVENT_RELEASE, payload, session=session)


@transactional_session
def release_circuits(
        rule_id: str,
        reason: str,
        *,
        session: "Session",
        logger: "LoggerFunction" = logging.log,
) -> int:
    """
    Ask the provider to tear down every open circuit of the rule.

    :param rule_id: The rule which no longer needs its circuits.
    :param reason:  Why, passed on to the provider (e.g. 'rule ok', 'rule deleted').
    :returns:       How many circuits were released.
    """
    stmt = select(
        models.TransferCircuit
    ).where(
        and_(models.TransferCircuit.rule_id == rule_id,
             models.TransferCircuit.state.in_(OPEN_STATES))
    ).with_for_update()
    circuits = session.execute(stmt).scalars().all()
    for circuit in circuits:
        _release(circuit, reason, session=session)
        logger(logging.INFO, 'Releasing circuit %s of rule %s: %s', circuit.id, rule_id, reason)
    return len(circuits)


@transactional_session
def expire_circuits(
        *,
        session: "Session",
        logger: "LoggerFunction" = logging.log,
) -> int:
    """
    Release the active circuits whose lease ran out without the provider renewing it.

    :returns: How many circuits were released.
    """
    stmt = select(
        models.TransferCircuit
    ).where(
        and_(models.TransferCircuit.state == CircuitState.ACTIVE,
             models.TransferCircuit.expires_at <= _utcnow())
    ).with_for_update(skip_locked=True)
    circuits = session.execute(stmt).scalars().all()
    for circuit in circuits:
        _release(circuit, 'expired', session=session)
        logger(logging.INFO, 'Circuit %s of rule %s expired at %s', circuit.id, circuit.rule_id, circuit.expires_at)
    return len(circuits)


def _allowed_endpoint_entries(rse_id: str, *, session: "Session") -> list[str]:
    # Uncached: removing an endpoint from the attribute has to take effect at once
    value = get_rse_attribute(rse_id, RseAttr.SENSE_ENDPOINTS, use_cache=False, session=session)
    if not value:
        return []
    return [entry.strip().lower() for entry in str(value).split(',') if entry.strip()]


def _endpoint_host(endpoint: str) -> str:
    """
    The host of an endpoint given as host, host:port or [ipv6]:port; raises InvalidObject otherwise.
    """
    if not endpoint or any(c in endpoint for c in '/?#@ \t\r\n'):
        raise InvalidObject(f'Invalid circuit endpoint {endpoint!r}: expected host, host:port or [ipv6]:port')
    try:
        parsed = urlsplit('//' + endpoint)
        _ = parsed.port  # raises ValueError for an invalid port
    except ValueError as error:
        raise InvalidObject(f'Invalid circuit endpoint {endpoint!r}: {error}')
    if not parsed.hostname:
        raise InvalidObject(f'Invalid circuit endpoint {endpoint!r}: no host')
    return parsed.hostname.lower()


def _endpoint_allowed(host: str, entries: "Iterable[str]") -> bool:
    try:
        address = ipaddress.ip_address(host)
    except ValueError:
        address = None

    for entry in entries:
        if address is not None:
            try:
                if address in ipaddress.ip_network(entry, strict=False):
                    return True
            except ValueError:
                pass  # The entry is a host name
        elif entry.startswith('*.'):
            if host.endswith(entry[1:]):
                return True
        elif host == entry:
            return True
    return False


@read_session
def validate_endpoint(endpoint: str, rse_id: str, *, session: "Session") -> None:
    """
    Check that a circuit endpoint is well formed and allowed by the RSE's sense_endpoints attribute.

    The attribute is a comma-separated list of IP networks (CIDR), IP addresses, host names, and
    host name wildcards of the form *.domain. An RSE without the attribute allows no endpoint.

    :raises InvalidObject: If it isn't.
    """
    host = _endpoint_host(endpoint)
    if not _endpoint_allowed(host, _allowed_endpoint_entries(rse_id, session=session)):
        raise InvalidObject(f'Circuit endpoint {endpoint!r} is not allowed by the {RseAttr.SENSE_ENDPOINTS} '
                            f'attribute of RSE {get_rse_name(rse_id, session=session)}')


def _parse_datetime(value: Any, field: str) -> Optional[datetime]:
    if value is None:
        return None
    if not isinstance(value, str):
        raise InvalidObject(f'{field} must be an ISO 8601 string, got {value!r}')
    try:
        parsed = datetime.fromisoformat(value[:-1] + '+00:00' if value.endswith('Z') else value)
    except ValueError as error:
        raise InvalidObject(f'{field}: {error}')
    if parsed.tzinfo is not None:
        parsed = parsed.astimezone(timezone.utc).replace(tzinfo=None)
    return parsed


def _optional_str(payload: dict[str, Any], field: str) -> Optional[str]:
    value = payload.get(field)
    if value is not None and not isinstance(value, str):
        raise InvalidObject(f'{field} must be a string, got {value!r}')
    return value


@transactional_session
def apply_circuit_update(
        circuit_id: str,
        state: CircuitState,
        sequence: int,
        *,
        external_id: Optional[str] = None,
        src_endpoint: Optional[str] = None,
        dst_endpoint: Optional[str] = None,
        bandwidth: Optional[int] = None,
        expires_at: Optional[datetime] = None,
        err_msg: Optional[str] = None,
        session: "Session",
        logger: "LoggerFunction" = logging.log,
) -> bool:
    """
    Apply a state change reported by the circuit provider.

    Fields left as None keep their current value, so that a renewal only has to carry expires_at.

    :returns: Whether the change was applied: False when the message is stale, a duplicate,
              or would move the circuit backwards.
    :raises CircuitNotFound: If there is no such circuit.
    :raises InvalidObject:   If the circuit would become active without valid, allowed endpoints.
    """
    stmt = select(
        models.TransferCircuit
    ).where(
        models.TransferCircuit.id == circuit_id
    ).with_for_update()
    circuit = session.execute(stmt).scalar_one_or_none()
    if not circuit:
        raise CircuitNotFound(f'Transfer circuit {circuit_id} does not exist')

    if sequence <= circuit.sequence:
        logger(logging.DEBUG, 'Dropping %s for circuit %s: sequence %d is not above %d',
               state.name, circuit_id, sequence, circuit.sequence)
        return False
    if state not in ALLOWED_TRANSITIONS[circuit.state]:
        logger(logging.INFO, 'Dropping %s for circuit %s: it is %s', state.name, circuit_id, circuit.state.name)
        return False

    values: dict[str, Any] = {'state': state, 'sequence': sequence}
    if external_id is not None:
        values['external_id'] = external_id
    if bandwidth is not None:
        values['bandwidth'] = bandwidth
    if expires_at is not None:
        values['expires_at'] = expires_at
    if err_msg is not None:
        values['err_msg'] = err_msg[:4000]

    if state == CircuitState.ACTIVE:
        src_endpoint = src_endpoint or circuit.src_endpoint
        dst_endpoint = dst_endpoint or circuit.dst_endpoint
        if not src_endpoint or not dst_endpoint:
            raise InvalidObject(f'Circuit {circuit_id} cannot become active without both endpoints')
        validate_endpoint(src_endpoint, circuit.src_rse_id, session=session)
        validate_endpoint(dst_endpoint, circuit.dst_rse_id, session=session)
        values['src_endpoint'] = src_endpoint
        values['dst_endpoint'] = dst_endpoint

    session.execute(
        update(models.TransferCircuit).where(models.TransferCircuit.id == circuit_id).values(values)
    )
    logger(logging.INFO, 'Circuit %s of rule %s: %s -> %s (sequence %d)',
           circuit_id, circuit.rule_id, circuit.state.name, state.name, sequence)
    return True


@transactional_session
def handle_circuit_message(
        message: Any,
        *,
        session: "Session",
        logger: "LoggerFunction" = logging.log,
) -> bool:
    """
    Validate a message from the circuit provider and apply it.

    :param message: The decoded JSON body of the message.
    :returns:       Whether it changed the circuit (see apply_circuit_update).
    :raises InvalidObject:   If the message is malformed or carries endpoints which aren't allowed.
    :raises CircuitNotFound: If it names a circuit which doesn't exist.
    """
    if not isinstance(message, dict) or not isinstance(message.get('payload'), dict):
        raise InvalidObject('Circuit message must be a JSON object with a payload object')

    event_type = str(message.get('event_type', '')).lower()
    state = PROVIDER_EVENTS.get(event_type)
    if state is None:
        raise InvalidObject(f'Unknown circuit event type {event_type!r}')

    payload = message['payload']
    try:
        circuit_id = uuid.UUID(payload.get('circuit_id')).hex
    except (TypeError, ValueError, AttributeError):
        raise InvalidObject(f"circuit_id must be a UUID, got {payload.get('circuit_id')!r}")

    sequence = payload.get('sequence')
    if isinstance(sequence, bool) or not isinstance(sequence, int) or sequence < 1:
        raise InvalidObject(f'sequence must be a positive integer, got {sequence!r}')

    bandwidth = payload.get('bandwidth')
    if bandwidth is not None and (isinstance(bandwidth, bool) or not isinstance(bandwidth, int) or bandwidth < 0):
        raise InvalidObject(f'bandwidth must be a non-negative integer (Mb/s), got {bandwidth!r}')

    return apply_circuit_update(
        circuit_id,
        state,
        sequence,
        external_id=_optional_str(payload, 'external_id'),
        src_endpoint=_optional_str(payload, 'src_endpoint'),
        dst_endpoint=_optional_str(payload, 'dst_endpoint'),
        bandwidth=bandwidth,
        expires_at=_parse_datetime(payload.get('expires_at'), 'expires_at'),
        err_msg=_optional_str(payload, 'reason'),
        session=session,
        logger=logger,
    )
