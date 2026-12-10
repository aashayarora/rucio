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

import json
from datetime import datetime, timedelta
from unittest import mock

import pytest
from sqlalchemy import select

from rucio.common.constants import RseAttr
from rucio.common.exception import CircuitNotFound, InvalidObject
from rucio.common.utils import generate_uuid
from rucio.core import circuit as circuit_core
from rucio.core.rse import add_rse_attribute
from rucio.daemons.conveyor.circuit_receiver import CircuitListener
from rucio.db.sqla import models
from rucio.db.sqla.constants import CircuitState, DatabaseOperationType
from rucio.db.sqla.session import db_session


def _messages(event_type, circuit_id):
    with db_session(DatabaseOperationType.READ) as session:
        stmt = select(models.Message).where(models.Message.event_type == event_type)
        payloads = [json.loads(m.payload) for m in session.execute(stmt).scalars()]
    return [p for p in payloads if p.get('circuit_id') == circuit_id]


def _message(event_type, circuit_id, sequence, **payload):
    return {'event_type': event_type, 'payload': {'circuit_id': circuit_id, 'sequence': sequence, **payload}}


@pytest.fixture
def rses(rse_factory):
    _, src_rse_id = rse_factory.make_mock_rse()
    _, dst_rse_id = rse_factory.make_mock_rse()
    add_rse_attribute(src_rse_id, RseAttr.SENSE_ENDPOINTS, '10.1.0.0/16, src.sense.example.org')
    add_rse_attribute(dst_rse_id, RseAttr.SENSE_ENDPOINTS, '2001:db8::/32,*.sense.example.net')
    return src_rse_id, dst_rse_id


@pytest.fixture
def circuit(rses):
    src_rse_id, dst_rse_id = rses
    return circuit_core.request_circuit(generate_uuid(), src_rse_id, dst_rse_id, activity='Data Challenge', bytes_=10)


def test_request_circuit_is_queued_once(rses):
    """ CIRCUIT (CORE): asking twice for a rule's circuit sends one circuit-request """
    src_rse_id, dst_rse_id = rses
    rule_id = generate_uuid()

    first = circuit_core.request_circuit(rule_id, src_rse_id, dst_rse_id, activity='Data Challenge')
    second = circuit_core.request_circuit(rule_id, src_rse_id, dst_rse_id)

    assert first['id'] == second['id']
    assert first['state'] == CircuitState.REQUESTED
    [request] = _messages('circuit-request', first['id'])
    assert request['rule_id'] == rule_id
    assert request['src_rse_id'] == src_rse_id
    assert request['activity'] == 'Data Challenge'


def test_circuit_lifecycle(circuit):
    """ CIRCUIT (CORE): provider messages move the circuit to active, release sends circuit-release """
    circuit_id = circuit['id']
    assert circuit_core.get_usable_circuit(circuit['rule_id'], circuit['src_rse_id'], circuit['dst_rse_id']) is None

    assert circuit_core.handle_circuit_message(_message('circuit-provisioning', circuit_id, 1, external_id='sense-1'))
    assert circuit_core.handle_circuit_message(_message(
        'circuit-active', circuit_id, 2,
        src_endpoint='10.1.2.3:1094', dst_endpoint='[2001:db8::7]:1094',
        bandwidth=10000, expires_at=(datetime.utcnow() + timedelta(hours=1)).isoformat() + 'Z'))

    usable = circuit_core.get_usable_circuit(circuit['rule_id'], circuit['src_rse_id'], circuit['dst_rse_id'])
    assert usable['id'] == circuit_id
    assert usable['external_id'] == 'sense-1'
    assert (usable['src_endpoint'], usable['dst_endpoint'], usable['bandwidth']) == ('10.1.2.3:1094', '[2001:db8::7]:1094', 10000)

    assert circuit_core.release_circuits(circuit['rule_id'], 'rule ok') == 1
    assert circuit_core.get_circuit(circuit_id)['state'] == CircuitState.RELEASING
    [release] = _messages('circuit-release', circuit_id)
    assert (release['external_id'], release['reason']) == ('sense-1', 'rule ok')

    # A renewal sent before the provider saw the release must not revive the circuit
    assert not circuit_core.handle_circuit_message(_message('circuit-active', circuit_id, 3))
    assert circuit_core.handle_circuit_message(_message('circuit-released', circuit_id, 4))
    assert circuit_core.get_circuit(circuit_id)['state'] == CircuitState.RELEASED


def test_stale_and_duplicate_messages_are_dropped(circuit):
    """ CIRCUIT (CORE): messages at or below the last sequence are ignored """
    circuit_id = circuit['id']
    active = _message('circuit-active', circuit_id, 5, src_endpoint='src.sense.example.org', dst_endpoint='a.sense.example.net:2811')

    assert circuit_core.handle_circuit_message(active)
    assert not circuit_core.handle_circuit_message(active)
    assert not circuit_core.handle_circuit_message(_message('circuit-provisioning', circuit_id, 4))

    stored = circuit_core.get_circuit(circuit_id)
    assert (stored['state'], stored['sequence']) == (CircuitState.ACTIVE, 5)


def test_renewal_keeps_endpoints(circuit):
    """ CIRCUIT (CORE): a circuit-active without endpoints only extends the lease """
    circuit_id = circuit['id']
    circuit_core.handle_circuit_message(_message('circuit-active', circuit_id, 1, src_endpoint='10.1.0.1', dst_endpoint='b.sense.example.net'))
    circuit_core.handle_circuit_message(_message('circuit-active', circuit_id, 2, expires_at='2099-01-01T00:00:00+02:00'))

    stored = circuit_core.get_circuit(circuit_id)
    assert (stored['src_endpoint'], stored['dst_endpoint']) == ('10.1.0.1', 'b.sense.example.net')
    assert stored['expires_at'] == datetime(2098, 12, 31, 22, 0, 0)


@pytest.mark.parametrize('src_endpoint, dst_endpoint', [
    ('10.2.0.1:1094', 'a.sense.example.net'),        # outside the source network
    ('10.1.0.1', 'sense.example.net'),               # the wildcard only covers sub-domains
    ('10.1.0.1', 'evil.example.org'),
    ('user@10.1.0.1', 'a.sense.example.net'),        # no user info
    ('10.1.0.1/path', 'a.sense.example.net'),
    ('10.1.0.1:notaport', 'a.sense.example.net'),
    (None, 'a.sense.example.net'),                   # both endpoints are needed
])
def test_active_circuit_endpoints_are_validated(circuit, src_endpoint, dst_endpoint):
    """ CIRCUIT (CORE): a circuit only becomes active with endpoints its RSEs allow """
    message = _message('circuit-active', circuit['id'], 1, src_endpoint=src_endpoint, dst_endpoint=dst_endpoint)
    with pytest.raises(InvalidObject):
        circuit_core.handle_circuit_message(message)
    assert circuit_core.get_circuit(circuit['id'])['state'] == CircuitState.REQUESTED


def test_rse_without_attribute_allows_no_endpoint(rse_factory):
    """ CIRCUIT (CORE): endpoints are refused unless the RSE lists them """
    _, src_rse_id = rse_factory.make_mock_rse()
    _, dst_rse_id = rse_factory.make_mock_rse()
    circuit = circuit_core.request_circuit(generate_uuid(), src_rse_id, dst_rse_id)
    with pytest.raises(InvalidObject):
        circuit_core.handle_circuit_message(_message('circuit-active', circuit['id'], 1, src_endpoint='10.0.0.1', dst_endpoint='10.0.0.2'))


@pytest.mark.parametrize('message', [
    'not a dict',
    {'event_type': 'circuit-active'},
    {'event_type': 'circuit-bogus', 'payload': {}},
    {'event_type': 'circuit-failed', 'payload': {'circuit_id': 'not-a-uuid', 'sequence': 1}},
    {'event_type': 'circuit-failed', 'payload': {'circuit_id': generate_uuid(), 'sequence': 0}},
    {'event_type': 'circuit-failed', 'payload': {'circuit_id': generate_uuid(), 'sequence': True}},
    {'event_type': 'circuit-failed', 'payload': {'circuit_id': generate_uuid(), 'sequence': 1, 'expires_at': 'tomorrow'}},
])
def test_malformed_messages_are_refused(message):
    """ CIRCUIT (CORE): malformed provider messages raise InvalidObject """
    with pytest.raises(InvalidObject):
        circuit_core.handle_circuit_message(message)


def test_unknown_circuit():
    """ CIRCUIT (CORE): a message for a circuit Rucio never asked for raises CircuitNotFound """
    with pytest.raises(CircuitNotFound):
        circuit_core.handle_circuit_message(_message('circuit-failed', generate_uuid(), 1))


def test_failed_circuit_is_terminal(circuit):
    """ CIRCUIT (CORE): a failed circuit stays failed, and the next request opens a new one """
    circuit_core.handle_circuit_message(_message('circuit-failed', circuit['id'], 1, reason='no path'))
    assert not circuit_core.handle_circuit_message(_message('circuit-active', circuit['id'], 2, src_endpoint='10.1.0.1', dst_endpoint='a.sense.example.net'))

    stored = circuit_core.get_circuit(circuit['id'])
    assert (stored['state'], stored['err_msg']) == (CircuitState.FAILED, 'no path')
    again = circuit_core.request_circuit(circuit['rule_id'], circuit['src_rse_id'], circuit['dst_rse_id'])
    assert again['id'] != circuit['id']


def test_expired_circuits_are_released(circuit):
    """ CIRCUIT (CORE): an active circuit whose lease ran out is unusable and gets released """
    circuit_core.handle_circuit_message(_message(
        'circuit-active', circuit['id'], 1, src_endpoint='10.1.0.1', dst_endpoint='a.sense.example.net',
        expires_at=(datetime.utcnow() - timedelta(minutes=1)).isoformat()))
    assert circuit_core.get_usable_circuit(circuit['rule_id'], circuit['src_rse_id'], circuit['dst_rse_id']) is None

    assert circuit_core.expire_circuits() >= 1
    assert circuit_core.get_circuit(circuit['id'])['state'] == CircuitState.RELEASING
    [release] = _messages('circuit-release', circuit['id'])
    assert release['reason'] == 'expired'


def test_listener_acknowledges_after_applying(circuit):
    """ CIRCUIT (DAEMON): applied and refused messages are acked, failures are nacked for redelivery """
    conn = mock.Mock()
    listener = CircuitListener(broker='broker', conn=conn, logger=mock.Mock())

    def frame(body):
        return mock.Mock(headers={'message-id': 'm1', 'subscription': 's1'}, body=body)

    listener.on_message(frame(json.dumps(_message('circuit-provisioning', circuit['id'], 1))))
    conn.ack.assert_called_once_with('m1', 's1')
    assert circuit_core.get_circuit(circuit['id'])['state'] == CircuitState.PROVISIONING

    conn.reset_mock()
    listener.on_message(frame('{not json'))
    conn.ack.assert_called_once_with('m1', 's1')

    conn.reset_mock()
    with mock.patch('rucio.daemons.conveyor.circuit_receiver.handle_circuit_message', side_effect=RuntimeError('database down')):
        listener.on_message(frame(json.dumps(_message('circuit-active', circuit['id'], 2))))
    conn.nack.assert_called_once_with('m1', 's1')
    conn.ack.assert_not_called()
