from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from typing import ClassVar as _ClassVar, Optional as _Optional

DESCRIPTOR: _descriptor.FileDescriptor

class ResolveInternalEndpointRequest(_message.Message):
    __slots__ = ("inference_service_id",)
    INFERENCE_SERVICE_ID_FIELD_NUMBER: _ClassVar[int]
    inference_service_id: str
    def __init__(self, inference_service_id: _Optional[str] = ...) -> None: ...

class ResolveInternalEndpointResponse(_message.Message):
    __slots__ = ("base_url", "served_model_name", "inference_service_id", "model_version_id")
    BASE_URL_FIELD_NUMBER: _ClassVar[int]
    SERVED_MODEL_NAME_FIELD_NUMBER: _ClassVar[int]
    INFERENCE_SERVICE_ID_FIELD_NUMBER: _ClassVar[int]
    MODEL_VERSION_ID_FIELD_NUMBER: _ClassVar[int]
    base_url: str
    served_model_name: str
    inference_service_id: str
    model_version_id: str
    def __init__(self, base_url: _Optional[str] = ..., served_model_name: _Optional[str] = ..., inference_service_id: _Optional[str] = ..., model_version_id: _Optional[str] = ...) -> None: ...
