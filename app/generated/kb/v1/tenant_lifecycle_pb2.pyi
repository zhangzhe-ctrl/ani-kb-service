import datetime

from google.protobuf import timestamp_pb2 as _timestamp_pb2
from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class DataDisposition(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    DATA_DISPOSITION_UNSPECIFIED: _ClassVar[DataDisposition]
    DATA_DISPOSITION_RETAIN: _ClassVar[DataDisposition]
    DATA_DISPOSITION_PURGE: _ClassVar[DataDisposition]

class ComponentPhase(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    COMPONENT_PHASE_UNSPECIFIED: _ClassVar[ComponentPhase]
    COMPONENT_PHASE_ACCEPTED: _ClassVar[ComponentPhase]
    COMPONENT_PHASE_RUNNING: _ClassVar[ComponentPhase]
    COMPONENT_PHASE_SUCCEEDED: _ClassVar[ComponentPhase]
    COMPONENT_PHASE_BLOCKED: _ClassVar[ComponentPhase]
    COMPONENT_PHASE_REVIEW: _ClassVar[ComponentPhase]
    COMPONENT_PHASE_CANCELLED: _ClassVar[ComponentPhase]
    COMPONENT_PHASE_TERMINATED: _ClassVar[ComponentPhase]

class ComponentEffect(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    COMPONENT_EFFECT_UNSPECIFIED: _ClassVar[ComponentEffect]
    COMPONENT_EFFECT_PREPARED: _ClassVar[ComponentEffect]
    COMPONENT_EFFECT_FENCED: _ClassVar[ComponentEffect]
    COMPONENT_EFFECT_DRAINED: _ClassVar[ComponentEffect]
    COMPONENT_EFFECT_RETAINED: _ClassVar[ComponentEffect]
    COMPONENT_EFFECT_RETIRED: _ClassVar[ComponentEffect]
    COMPONENT_EFFECT_SETTLED: _ClassVar[ComponentEffect]

class RetirementEffect(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    RETIREMENT_EFFECT_UNSPECIFIED: _ClassVar[RetirementEffect]
    RETIREMENT_EFFECT_DELETED: _ClassVar[RetirementEffect]
    RETIREMENT_EFFECT_HANDED_OFF: _ClassVar[RetirementEffect]
    RETIREMENT_EFFECT_NOT_CREATED: _ClassVar[RetirementEffect]
DATA_DISPOSITION_UNSPECIFIED: DataDisposition
DATA_DISPOSITION_RETAIN: DataDisposition
DATA_DISPOSITION_PURGE: DataDisposition
COMPONENT_PHASE_UNSPECIFIED: ComponentPhase
COMPONENT_PHASE_ACCEPTED: ComponentPhase
COMPONENT_PHASE_RUNNING: ComponentPhase
COMPONENT_PHASE_SUCCEEDED: ComponentPhase
COMPONENT_PHASE_BLOCKED: ComponentPhase
COMPONENT_PHASE_REVIEW: ComponentPhase
COMPONENT_PHASE_CANCELLED: ComponentPhase
COMPONENT_PHASE_TERMINATED: ComponentPhase
COMPONENT_EFFECT_UNSPECIFIED: ComponentEffect
COMPONENT_EFFECT_PREPARED: ComponentEffect
COMPONENT_EFFECT_FENCED: ComponentEffect
COMPONENT_EFFECT_DRAINED: ComponentEffect
COMPONENT_EFFECT_RETAINED: ComponentEffect
COMPONENT_EFFECT_RETIRED: ComponentEffect
COMPONENT_EFFECT_SETTLED: ComponentEffect
RETIREMENT_EFFECT_UNSPECIFIED: RetirementEffect
RETIREMENT_EFFECT_DELETED: RetirementEffect
RETIREMENT_EFFECT_HANDED_OFF: RetirementEffect
RETIREMENT_EFFECT_NOT_CREATED: RetirementEffect

class BaseRef(_message.Message):
    __slots__ = ("cluster_id", "namespace_name", "namespace_uid")
    CLUSTER_ID_FIELD_NUMBER: _ClassVar[int]
    NAMESPACE_NAME_FIELD_NUMBER: _ClassVar[int]
    NAMESPACE_UID_FIELD_NUMBER: _ClassVar[int]
    cluster_id: str
    namespace_name: str
    namespace_uid: str
    def __init__(self, cluster_id: _Optional[str] = ..., namespace_name: _Optional[str] = ..., namespace_uid: _Optional[str] = ...) -> None: ...

class TenantComponentCommand(_message.Message):
    __slots__ = ("resource_tenant_id", "command_id", "component_code", "scope_key", "target_revision", "base_space", "disposition", "retention_ref", "retention_until", "operation_id")
    RESOURCE_TENANT_ID_FIELD_NUMBER: _ClassVar[int]
    COMMAND_ID_FIELD_NUMBER: _ClassVar[int]
    COMPONENT_CODE_FIELD_NUMBER: _ClassVar[int]
    SCOPE_KEY_FIELD_NUMBER: _ClassVar[int]
    TARGET_REVISION_FIELD_NUMBER: _ClassVar[int]
    BASE_SPACE_FIELD_NUMBER: _ClassVar[int]
    DISPOSITION_FIELD_NUMBER: _ClassVar[int]
    RETENTION_REF_FIELD_NUMBER: _ClassVar[int]
    RETENTION_UNTIL_FIELD_NUMBER: _ClassVar[int]
    OPERATION_ID_FIELD_NUMBER: _ClassVar[int]
    resource_tenant_id: str
    command_id: str
    component_code: str
    scope_key: str
    target_revision: int
    base_space: BaseRef
    disposition: DataDisposition
    retention_ref: str
    retention_until: _timestamp_pb2.Timestamp
    operation_id: str
    def __init__(self, resource_tenant_id: _Optional[str] = ..., command_id: _Optional[str] = ..., component_code: _Optional[str] = ..., scope_key: _Optional[str] = ..., target_revision: _Optional[int] = ..., base_space: _Optional[_Union[BaseRef, _Mapping]] = ..., disposition: _Optional[_Union[DataDisposition, str]] = ..., retention_ref: _Optional[str] = ..., retention_until: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., operation_id: _Optional[str] = ...) -> None: ...

class TenantComponentResult(_message.Message):
    __slots__ = ("command_id", "resource_tenant_id", "owner_operation_id", "phase", "applied_revision", "reason_code", "reason_message", "retryable", "result_ref", "observed_at", "effect", "retry_after_seconds", "owner_phase", "retirement_effect", "closed_by_operation_id")
    COMMAND_ID_FIELD_NUMBER: _ClassVar[int]
    RESOURCE_TENANT_ID_FIELD_NUMBER: _ClassVar[int]
    OWNER_OPERATION_ID_FIELD_NUMBER: _ClassVar[int]
    PHASE_FIELD_NUMBER: _ClassVar[int]
    APPLIED_REVISION_FIELD_NUMBER: _ClassVar[int]
    REASON_CODE_FIELD_NUMBER: _ClassVar[int]
    REASON_MESSAGE_FIELD_NUMBER: _ClassVar[int]
    RETRYABLE_FIELD_NUMBER: _ClassVar[int]
    RESULT_REF_FIELD_NUMBER: _ClassVar[int]
    OBSERVED_AT_FIELD_NUMBER: _ClassVar[int]
    EFFECT_FIELD_NUMBER: _ClassVar[int]
    RETRY_AFTER_SECONDS_FIELD_NUMBER: _ClassVar[int]
    OWNER_PHASE_FIELD_NUMBER: _ClassVar[int]
    RETIREMENT_EFFECT_FIELD_NUMBER: _ClassVar[int]
    CLOSED_BY_OPERATION_ID_FIELD_NUMBER: _ClassVar[int]
    command_id: str
    resource_tenant_id: str
    owner_operation_id: str
    phase: ComponentPhase
    applied_revision: int
    reason_code: str
    reason_message: str
    retryable: bool
    result_ref: str
    observed_at: _timestamp_pb2.Timestamp
    effect: ComponentEffect
    retry_after_seconds: int
    owner_phase: str
    retirement_effect: RetirementEffect
    closed_by_operation_id: str
    def __init__(self, command_id: _Optional[str] = ..., resource_tenant_id: _Optional[str] = ..., owner_operation_id: _Optional[str] = ..., phase: _Optional[_Union[ComponentPhase, str]] = ..., applied_revision: _Optional[int] = ..., reason_code: _Optional[str] = ..., reason_message: _Optional[str] = ..., retryable: _Optional[bool] = ..., result_ref: _Optional[str] = ..., observed_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., effect: _Optional[_Union[ComponentEffect, str]] = ..., retry_after_seconds: _Optional[int] = ..., owner_phase: _Optional[str] = ..., retirement_effect: _Optional[_Union[RetirementEffect, str]] = ..., closed_by_operation_id: _Optional[str] = ...) -> None: ...

class CheckTenantKBDispositionRequest(_message.Message):
    __slots__ = ("resource_tenant_id", "scope_key", "disposition", "retention_ref")
    RESOURCE_TENANT_ID_FIELD_NUMBER: _ClassVar[int]
    SCOPE_KEY_FIELD_NUMBER: _ClassVar[int]
    DISPOSITION_FIELD_NUMBER: _ClassVar[int]
    RETENTION_REF_FIELD_NUMBER: _ClassVar[int]
    resource_tenant_id: str
    scope_key: str
    disposition: DataDisposition
    retention_ref: str
    def __init__(self, resource_tenant_id: _Optional[str] = ..., scope_key: _Optional[str] = ..., disposition: _Optional[_Union[DataDisposition, str]] = ..., retention_ref: _Optional[str] = ...) -> None: ...

class CheckTenantKBDispositionResponse(_message.Message):
    __slots__ = ("supported", "reason_code", "asset_count", "unknown", "checked_at")
    SUPPORTED_FIELD_NUMBER: _ClassVar[int]
    REASON_CODE_FIELD_NUMBER: _ClassVar[int]
    ASSET_COUNT_FIELD_NUMBER: _ClassVar[int]
    UNKNOWN_FIELD_NUMBER: _ClassVar[int]
    CHECKED_AT_FIELD_NUMBER: _ClassVar[int]
    supported: bool
    reason_code: str
    asset_count: int
    unknown: bool
    checked_at: _timestamp_pb2.Timestamp
    def __init__(self, supported: _Optional[bool] = ..., reason_code: _Optional[str] = ..., asset_count: _Optional[int] = ..., unknown: _Optional[bool] = ..., checked_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ...) -> None: ...

class FenceTenantKBRequest(_message.Message):
    __slots__ = ("command",)
    COMMAND_FIELD_NUMBER: _ClassVar[int]
    command: TenantComponentCommand
    def __init__(self, command: _Optional[_Union[TenantComponentCommand, _Mapping]] = ...) -> None: ...

class DrainTenantKBRequest(_message.Message):
    __slots__ = ("command",)
    COMMAND_FIELD_NUMBER: _ClassVar[int]
    command: TenantComponentCommand
    def __init__(self, command: _Optional[_Union[TenantComponentCommand, _Mapping]] = ...) -> None: ...

class DisposeTenantKBRequest(_message.Message):
    __slots__ = ("command",)
    COMMAND_FIELD_NUMBER: _ClassVar[int]
    command: TenantComponentCommand
    def __init__(self, command: _Optional[_Union[TenantComponentCommand, _Mapping]] = ...) -> None: ...

class GetComponentCommandRequest(_message.Message):
    __slots__ = ("resource_tenant_id", "command_id")
    RESOURCE_TENANT_ID_FIELD_NUMBER: _ClassVar[int]
    COMMAND_ID_FIELD_NUMBER: _ClassVar[int]
    resource_tenant_id: str
    command_id: str
    def __init__(self, resource_tenant_id: _Optional[str] = ..., command_id: _Optional[str] = ...) -> None: ...
