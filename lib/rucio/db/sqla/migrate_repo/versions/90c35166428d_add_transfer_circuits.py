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

"""Add transfer_circuits table and circuit_id to requests"""  # noqa: D400, D415

import sqlalchemy as sa
from alembic import context, op

from rucio.db.sqla.constants import CircuitState
from rucio.db.sqla.types import GUID

# Alembic revision identifiers
revision = '90c35166428d'
down_revision = '3b943000da18'


def upgrade():
    """Upgrade the database to this revision."""
    if context.get_context().dialect.name in ['oracle', 'mysql', 'postgresql']:
        schema = context.get_context().version_table_schema if context.get_context().version_table_schema else ''

        op.create_table(
            'transfer_circuits',
            sa.Column('id', GUID(), nullable=False),
            sa.Column('rule_id', GUID(), nullable=False),
            sa.Column('src_rse_id', GUID(), nullable=False),
            sa.Column('dst_rse_id', GUID(), nullable=False),
            sa.Column('provider', sa.String(64), nullable=False),
            sa.Column('state', sa.Enum(CircuitState, name='TRANSFER_CIRCUITS_STATE_CHK',
                                       create_constraint=True,
                                       values_callable=lambda obj: [e.value for e in obj]),
                      nullable=False, default=CircuitState.REQUESTED),
            sa.Column('external_id', sa.String(255)),
            sa.Column('src_endpoint', sa.String(255)),
            sa.Column('dst_endpoint', sa.String(255)),
            sa.Column('bandwidth', sa.BigInteger),
            sa.Column('sequence', sa.BigInteger, nullable=False, server_default='0'),
            sa.Column('err_msg', sa.String(4000)),
            sa.Column('expires_at', sa.DateTime),
            sa.Column('created_at', sa.DateTime, default=sa.func.now()),
            sa.Column('updated_at', sa.DateTime, default=sa.func.now(), onupdate=sa.func.now()),
            sa.PrimaryKeyConstraint('id', name='TRANSFER_CIRCUITS_PK'),
            sa.ForeignKeyConstraint(['src_rse_id'], ['rses.id'], name='TRANSFER_CIRCUITS_SRC_RSE_FK'),
            sa.ForeignKeyConstraint(['dst_rse_id'], ['rses.id'], name='TRANSFER_CIRCUITS_DST_RSE_FK'),
            sa.CheckConstraint('RULE_ID IS NOT NULL', name='TRANSFER_CIRCUITS_RULE_ID_NN'),
            sa.CheckConstraint('PROVIDER IS NOT NULL', name='TRANSFER_CIRCUITS_PROVIDER_NN'),
            sa.CheckConstraint('STATE IS NOT NULL', name='TRANSFER_CIRCUITS_STATE_NN'),
            sa.CheckConstraint('SEQUENCE IS NOT NULL', name='TRANSFER_CIRCUITS_SEQUENCE_NN'),
            sa.CheckConstraint('CREATED_AT IS NOT NULL', name='TRANSFER_CIRCUITS_CREATED_NN'),
            sa.CheckConstraint('UPDATED_AT IS NOT NULL', name='TRANSFER_CIRCUITS_UPDATED_NN'),
            schema=schema,
        )
        op.create_index('TRANSFER_CIRCUITS_RULE_IDX', 'transfer_circuits', ['rule_id', 'src_rse_id', 'dst_rse_id'], schema=schema)
        op.create_index('TRANSFER_CIRCUITS_STATE_IDX', 'transfer_circuits', ['state', 'updated_at'], schema=schema)

        op.add_column('requests', sa.Column('circuit_id', GUID()), schema=schema)
        op.add_column('requests_history', sa.Column('circuit_id', GUID()), schema=schema)


def downgrade():
    """Downgrade the database to the previous revision."""
    if context.get_context().dialect.name in ['oracle', 'mysql', 'postgresql']:
        schema = context.get_context().version_table_schema if context.get_context().version_table_schema else ''

        op.drop_column('requests_history', 'circuit_id', schema=schema)
        op.drop_column('requests', 'circuit_id', schema=schema)

        op.drop_index('TRANSFER_CIRCUITS_STATE_IDX', table_name='transfer_circuits', schema=schema)
        op.drop_index('TRANSFER_CIRCUITS_RULE_IDX', table_name='transfer_circuits', schema=schema)
        op.drop_table('transfer_circuits', schema=schema)

        if context.get_context().dialect.name == 'postgresql':
            sa.Enum(name='TRANSFER_CIRCUITS_STATE_CHK').drop(op.get_bind(), checkfirst=True)
