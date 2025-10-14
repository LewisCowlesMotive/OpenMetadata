"""
Unit tests for DQ as Code TestRunner
"""
from tempfile import NamedTemporaryFile
from typing import Generator
from unittest.mock import MagicMock, create_autospec, patch
from uuid import uuid4

import pytest

from metadata.generated.schema.entity.data.table import Column, DataType, Table
from metadata.generated.schema.entity.services.connections.database.mysqlConnection import (
    MysqlConnection,
)
from metadata.generated.schema.entity.services.databaseService import DatabaseService
from metadata.generated.schema.tests.testDefinition import TestDefinition
from metadata.generated.schema.type.basic import (
    EntityName,
    FullyQualifiedEntityName,
    Markdown,
    TestCaseEntityName,
)
from metadata.generated.schema.type.entityReference import EntityReference
from metadata.sdk import OpenMetadata
from metadata.sdk.data_quality import (
    ColumnValuesToBeNotNull,
    TableColumnCountToBeBetween,
    TestRunner,
)


@pytest.fixture
def mock_table():
    """Mock table entity"""
    return Table.model_construct(
        id=uuid4(),
        name=EntityName("test_table"),
        fullyQualifiedName=FullyQualifiedEntityName("MySQL.default.test_db.test_table"),
        description=Markdown("Test table"),
        columns=[
            Column.model_construct(
                name=EntityName("id"),
                dataType=DataType.INT,
            ),
            Column.model_construct(
                name=EntityName("email"),
                dataType=DataType.VARCHAR,
            ),
        ],
        serviceType="Mysql",
        service=EntityReference.model_construct(
            id=uuid4(),
            name="MySQL",
            type="databaseService",
        ),
        database=EntityReference.model_construct(
            id=uuid4(),
            name="test_db",
            type="database",
        ),
    )


@pytest.fixture
def mock_connection():
    """Mock database connection"""
    return MysqlConnection.model_construct(
        type="Mysql",
        username="test_user",
        hostPort="localhost:3306",
    )


@pytest.fixture
def mock_service(mock_connection):
    """Mock database service"""
    return DatabaseService.model_construct(
        id=uuid4(),
        name=EntityName("MySQL"),
        serviceType="Mysql",
        connection=mock_connection,
    )


@pytest.fixture
def mock_client(mock_table, mock_service):
    """Mock OMeta client"""
    mock = MagicMock()
    mock.config = MagicMock()
    mock.get_by_name.return_value = mock_table
    mock.get_by_id.return_value = mock_service
    return mock


@pytest.fixture
def mock_test_definition():
    """Mock test definition"""
    return TestDefinition.model_construct(
        id=uuid4(),
        name=TestCaseEntityName(root="tableColumnCountToBeBetween"),
        fullyQualifiedName=FullyQualifiedEntityName(root="tableColumnCountToBeBetween"),
    )


@pytest.fixture
def mock_metadata(mock_client) -> MagicMock:
    """Mock metadata"""
    metadata = create_autospec(OpenMetadata, instance=True)
    metadata.ometa = mock_client
    return metadata


@pytest.fixture
def mock_get_client(mock_metadata) -> Generator[MagicMock, None, None]:
    """Mock get client"""
    with patch("metadata.sdk.data_quality.runner.get_client") as get_client_mock:
        get_client_mock.return_value = mock_metadata
        yield get_client_mock


def test_test_definition_creation():
    """Test that test definitions are created correctly"""
    test_def = TableColumnCountToBeBetween(min_count=10, max_count=20)
    assert test_def.test_definition_name == "tableColumnCountToBeBetween"
    assert len(test_def.parameters) == 2
    assert test_def.parameters[0].name == "minColValue"
    assert test_def.parameters[0].value == "10"


def test_test_definition_with_column():
    """Test column-level test definition"""
    test_def = ColumnValuesToBeNotNull(column="email")
    assert test_def.column_name == "email"
    assert test_def.test_definition_name == "columnValuesToBeNotNull"


def test_test_definition_fluent_api():
    """Test fluent API for test definitions"""
    test_def = (
        TableColumnCountToBeBetween(min_count=5)
        .with_name("custom_test_name")
        .with_description("Custom test description")
        .with_compute_row_count(True)
    )
    assert test_def.name == "custom_test_name"
    assert test_def.description == "Custom test description"
    assert test_def.compute_passed_failed_row_count is True


def test_runner_initialization(mock_get_client):
    """Test TestRunner initialization"""

    runner = TestRunner.for_table("MySQL.default.test_db.test_table")

    assert runner.table_fqn == "MySQL.default.test_db.test_table"
    assert runner.table_entity is not None
    assert runner.service_connection is not None


@pytest.mark.parametrize("mock_table", (None,))
def test_runner_table_not_found(mock_get_client):
    with pytest.raises(ValueError, match="not found in OpenMetadata"):
        TestRunner.for_table("NonExistent.table.fqn")


def test_add_test(mock_get_client):
    """Test adding tests to runner"""
    runner = TestRunner.for_table("MySQL.default.test_db.test_table")
    runner.add_test(TableColumnCountToBeBetween(min_count=10))

    assert len(runner.test_definitions) == 1


def test_run_without_tests(mock_get_client):
    """Test error when running without tests"""
    runner = TestRunner.for_table("MySQL.default.test_db.test_table")

    with pytest.raises(ValueError, match="No tests added"):
        runner.run()


def test_build_test_case(
    mock_get_client, mock_client, mock_table, mock_test_definition
):
    """Test building TestCase from TestCaseDefinition"""
    mock_client.get_by_name.side_effect = [mock_table, mock_test_definition]

    runner = TestRunner.for_table("MySQL.default.test_db.test_table")
    test_def = TableColumnCountToBeBetween(min_count=10)
    test_def.name = "custom_test"

    test_case_def = test_def.to_test_case_definition()
    test_case = runner._build_test_case(test_case_def)

    assert test_case.name.root == "custom_test"
    assert test_case.testDefinition.fullyQualifiedName == "tableColumnCountToBeBetween"
    assert len(test_case.parameterValues) == 1


def test_for_service_alias(mock_get_client):
    """Test that for_service is an alias for for_table"""
    runner = TestRunner.for_service("MySQL.default.test_db.test_table")

    assert runner.table_fqn == "MySQL.default.test_db.test_table"


@pytest.fixture
def workflow_yaml() -> str:
    """Return test workflow yaml"""
    return """
source:
  type: TestSuite
  serviceName: MySQL
  sourceConfig:
    config:
      type: TestSuite
      entityFullyQualifiedName: MySQL.default.test_db.test_table
processor:
  type: orm-test-runner
  config:
    testCases:
      - name: test_column_count
        testDefinitionName: tableColumnCountToBeBetween
        parameterValues:
          - name: minColValue
            value: "5"
          - name: maxColValue
            value: "10"
workflowConfig:
  loggerLevel: INFO
  openMetadataServerConfig:
    hostPort: http://localhost:8585/api
    authProvider: basic
"""


def test_from_yaml_string(mock_get_client, workflow_yaml):
    """Test creating TestRunner from YAML string"""

    runner = TestRunner.from_yaml_string(workflow_yaml)

    assert runner.table_fqn == "MySQL.default.test_db.test_table"
    assert len(runner.test_definitions) == 1
    assert runner.test_definitions[0].name == "test_column_count"


def test_from_yaml_file(mock_get_client, workflow_yaml):
    """Test creating TestRunner from YAML file"""

    with NamedTemporaryFile("w") as f:
        f.write(workflow_yaml)
        f.flush()

        runner = TestRunner.from_yaml_file(f.file.name)

    assert runner.table_fqn == "MySQL.default.test_db.test_table"
    assert len(runner.test_definitions) == 1
    assert runner.test_definitions[0].name == "test_column_count"


def test_to_test_case_definition():
    """Test converting BaseTest to TestCaseDefinition"""
    test_def = TableColumnCountToBeBetween(min_count=10, max_count=20)
    test_def.name = "custom_test"
    test_def.description = "Test description"

    test_case_def = test_def.to_test_case_definition()

    assert test_case_def.name == "custom_test"
    assert test_case_def.testDefinitionName == "tableColumnCountToBeBetween"
    assert test_case_def.description == "Test description"
    assert len(test_case_def.parameterValues) == 2


def test_column_test_to_test_case_definition():
    """Test converting ColumnTest to TestCaseDefinition"""
    test_def = ColumnValuesToBeNotNull(column="email")
    test_def.name = "email_not_null_test"

    test_case_def = test_def.to_test_case_definition()

    assert test_case_def.name == "email_not_null_test"
    assert test_case_def.columnName == "email"
    assert test_case_def.testDefinitionName == "columnValuesToBeNotNull"
