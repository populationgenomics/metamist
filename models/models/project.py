from enum import StrEnum
from typing import Any

from models.base import SMBase


ProjectId = int

ProjectMemberRole = StrEnum(
    'ProjectMemberRole',
    [
        'reader',
        'contributor',
        'writer',
        'data_manager',
        'project_admin',
        'project_member_admin',
    ],
)


# These roles have read access to a project
ReadAccessRoles = {
    ProjectMemberRole.reader,
    ProjectMemberRole.contributor,
    ProjectMemberRole.writer,
    ProjectMemberRole.data_manager,
}

# Full write access roles include writer and data_manager
FullWriteAccessRoles = {ProjectMemberRole.writer, ProjectMemberRole.data_manager}

# Data manager role gates specific entity status update actions
DataManagerRoles = {ProjectMemberRole.data_manager}

project_member_role_names = [r.name for r in ProjectMemberRole]


class Project(SMBase):
    """Row for project in 'project' table"""

    id: ProjectId
    name: str
    dataset: str
    meta: dict[str, Any] | None = None
    roles: set[ProjectMemberRole]
    """The roles that the current user has within the project"""

    @property
    def is_test_project(self):
        """Returns whether this is a main or a test project"""
        return self.name.endswith('-test')


class ProjectMemberUpdate(SMBase):
    """Item included in list of project member updates"""

    member: str
    roles: list[str]
