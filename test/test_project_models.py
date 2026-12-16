from models.models.project import (
    DataManagerRoles,
    FullWriteAccessRoles,
    ProjectMemberRole,
    ReadAccessRoles,
    project_member_role_names,
)


def test_data_manager_role_is_defined():
    assert ProjectMemberRole.data_manager == 'data_manager'


def test_data_manager_role_is_in_read_and_write_sets():
    assert ProjectMemberRole.data_manager in ReadAccessRoles
    assert ProjectMemberRole.data_manager in FullWriteAccessRoles


def test_data_manager_roles_set_contains_only_data_manager():
    assert DataManagerRoles == {ProjectMemberRole.data_manager}


def test_data_manager_role_name_is_in_role_names_list():
    assert 'data_manager' in project_member_role_names
