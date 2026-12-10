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
Conveyor-circuit-receiver keeps Rucio's view of network circuits (e.g. SENSE paths) up to date
by consuming the circuit provider's messages, and releases circuits whose lease ran out.

See rucio.core.circuit for the message format.
"""

import json
import logging
import threading
import time
from typing import TYPE_CHECKING, Optional

import rucio.db.sqla.util
from rucio.common import exception
from rucio.common.config import config_get, config_get_bool, config_get_int, config_get_list
from rucio.common.exception import CircuitNotFound, InvalidObject
from rucio.common.logging import setup_logging
from rucio.common.stomp_utils import StompConnectionManager
from rucio.core.circuit import expire_circuits, handle_circuit_message
from rucio.core.monitor import MetricManager
from rucio.daemons.common import HeartbeatHandler

if TYPE_CHECKING:
    from types import FrameType

    from stomp import Connection
    from stomp.utils import Frame

    from rucio.common.types import LoggerFunction

logging.getLogger("stomp").setLevel(logging.CRITICAL)

METRICS = MetricManager(module=__name__)
GRACEFUL_STOP = threading.Event()
DAEMON_NAME = 'conveyor-circuit-receiver'
CONFIG_SECTION = 'messaging-circuits'
SUBSCRIPTION_ID = 'rucio-messaging-circuits'


class CircuitListener:
    """
    Applies each provider message and acknowledges it only once it is committed, so that a
    message is redelivered when the database is unavailable. Malformed messages, and messages
    Rucio refuses (unknown circuit, endpoints not allowed), are acknowledged and dropped:
    redelivering them would not change the outcome.
    """

    def __init__(self, broker: str, conn: "Connection", logger: "LoggerFunction"):
        self.__broker = broker
        self.__conn = conn
        self.__logger = logger

    @METRICS.count_it
    def on_heartbeat_timeout(self) -> None:
        self.__conn.disconnect()

    @METRICS.count_it
    def on_error(self, frame: "Frame") -> None:
        self.__logger(logging.ERROR, 'Message receive error: [%s] %s', self.__broker, frame.body)

    def on_message(self, frame: "Frame") -> None:
        message_id = frame.headers.get('message-id')
        subscription = frame.headers.get('subscription')
        try:
            message = json.loads(frame.body)  # type: ignore
            changed = handle_circuit_message(message, logger=self.__logger)
            METRICS.counter('messages.{outcome}').labels(outcome='applied' if changed else 'ignored').inc()
        except (ValueError, InvalidObject, CircuitNotFound) as error:
            METRICS.counter('messages.{outcome}').labels(outcome='rejected').inc()
            self.__logger(logging.WARNING, 'Dropping circuit message from %s: %s. Message: %s', self.__broker, error, frame.body)
        except Exception:
            METRICS.counter('messages.{outcome}').labels(outcome='error').inc()
            self.__logger(logging.ERROR, 'Could not apply circuit message from %s, asking for redelivery. Message: %s',
                          self.__broker, frame.body, exc_info=True)
            self.__conn.nack(message_id, subscription)
            return
        self.__conn.ack(message_id, subscription)


def circuit_receiver(once: bool = False) -> None:
    """
    Main loop: consume the provider's messages and periodically release expired circuits.
    """
    brokers = config_get_list(CONFIG_SECTION, 'brokers')
    port = config_get_int(CONFIG_SECTION, 'port')
    destination = config_get(CONFIG_SECTION, 'destination')
    vhost = config_get(CONFIG_SECTION, 'broker_virtual_host', raise_exception=False)
    reconnect_attempts = config_get_int(CONFIG_SECTION, 'reconnect_attempts', default=100)
    use_ssl = config_get_bool(CONFIG_SECTION, 'use_ssl', default=True, raise_exception=False)
    ssl_key_file = config_get(CONFIG_SECTION, 'ssl_key_file', raise_exception=False)
    ssl_cert_file = config_get(CONFIG_SECTION, 'ssl_cert_file', raise_exception=False)
    if not use_ssl:
        username = config_get(CONFIG_SECTION, 'username')
        password = config_get(CONFIG_SECTION, 'password')
    expire_interval = config_get_int(CONFIG_SECTION, 'expire_interval', default=60, raise_exception=False)

    stomp_conn_mngr = StompConnectionManager()
    last_expiry = 0.0

    with HeartbeatHandler(executable=DAEMON_NAME, renewal_interval=30) as heartbeat_handler:
        _, _, logger = heartbeat_handler.live()
        conns, _ = stomp_conn_mngr.re_configure(
            brokers=brokers,
            port=port,
            use_ssl=use_ssl,
            vhost=vhost,
            reconnect_attempts=reconnect_attempts,
            ssl_key_file=ssl_key_file,
            ssl_cert_file=ssl_cert_file,
            timeout=None,
            logger=logger,
        )
        logger(logging.INFO, 'circuit receiver started')

        while not GRACEFUL_STOP.is_set():
            _, _, logger = heartbeat_handler.live()

            for conn in conns:
                if not conn.is_connected():
                    host_port = conn.transport._Transport__host_and_ports[0]
                    logger(logging.INFO, 'connecting to %s', host_port[0])
                    METRICS.counter('reconnect.{host}').labels(host=host_port[0].split('.')[0]).inc()
                    conn.set_listener(SUBSCRIPTION_ID, CircuitListener(broker=host_port[0], conn=conn, logger=logger))
                    if use_ssl:
                        conn.connect(wait=True)
                    else:
                        conn.connect(username, password, wait=True)
                    conn.subscribe(destination=destination, id=SUBSCRIPTION_ID, ack='client-individual')

            if time.monotonic() - last_expiry >= expire_interval:
                last_expiry = time.monotonic()
                try:
                    expired = expire_circuits(logger=logger)
                    if expired:
                        METRICS.counter('expired').inc(expired)
                except Exception:
                    logger(logging.ERROR, 'Could not release expired circuits', exc_info=True)

            if once:
                break
            GRACEFUL_STOP.wait(1)

        logger(logging.INFO, 'graceful stop requested')
        stomp_conn_mngr.disconnect()
        logger(logging.INFO, 'graceful stop done')


def stop(signum: Optional[int] = None, frame: Optional["FrameType"] = None) -> None:
    """
    Graceful exit.
    """
    GRACEFUL_STOP.set()


def run(once: bool = False) -> None:
    """
    Starts up the circuit receiver thread.
    """
    setup_logging(process_name=DAEMON_NAME)

    if rucio.db.sqla.util.is_old_db():
        raise exception.DatabaseException('Database was not updated, daemon won\'t start')

    thread = threading.Thread(target=circuit_receiver, kwargs={'once': once})
    thread.start()
    logging.info('waiting for interrupts')

    # Interruptible joins require a timeout.
    while thread.is_alive():
        thread.join(timeout=3.14)
