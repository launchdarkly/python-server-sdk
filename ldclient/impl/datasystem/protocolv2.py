"""
This module contains the protocol definitions and data types for the
LaunchDarkly data system version 2 (FDv2).
"""

from dataclasses import dataclass
from typing import Optional

from ldclient.interfaces import EventName, ObjectKind

_SUPPORTED_KINDS = tuple(kind.value for kind in ObjectKind)


def has_unsupported_kind(data: dict) -> bool:
    """
    Returns True if a put-object or delete-object payload names a kind this
    SDK does not support. Such objects should be ignored so that new kinds can
    be added to the protocol without breaking older SDKs.

    The caller must first check that the payload's kind is a string.
    """
    return data["kind"] not in _SUPPORTED_KINDS


@dataclass(frozen=True)
class DeleteObject:
    """
    Specifies the deletion of a particular object.
    """

    version: int
    kind: ObjectKind
    key: str

    def name(self) -> str:
        """
        Event method.
        """
        return EventName.DELETE_OBJECT

    def to_dict(self) -> dict:
        """
        Serializes the DeleteObject to a JSON-compatible dictionary.
        """
        return {
            "version": self.version,
            "kind": self.kind.value,
            "key": self.key,
        }

    @staticmethod
    def from_dict(data: dict) -> "DeleteObject":
        """
        Deserializes a DeleteObject from a JSON-compatible dictionary.
        """
        version = data.get("version")
        kind = data.get("kind")
        key = data.get("key")

        if version is None or kind is None or key is None:
            raise ValueError("Missing required fields in DeleteObject JSON.")

        return DeleteObject(version=version, kind=ObjectKind(kind), key=key)


@dataclass(frozen=True)
class PutObject:
    """
    Specifies the addition of a particular object with upsert semantics.
    """

    version: int
    kind: ObjectKind
    key: str
    object: dict

    def name(self) -> str:
        """
        Event method.
        """
        return EventName.PUT_OBJECT

    def to_dict(self) -> dict:
        """
        Serializes the PutObject to a JSON-compatible dictionary.
        """
        return {
            "version": self.version,
            "kind": self.kind.value,
            "key": self.key,
            "object": self.object,
        }

    @staticmethod
    def from_dict(data: dict) -> "PutObject":
        """
        Deserializes a PutObject from a JSON-compatible dictionary.
        """
        version = data.get("version")
        kind = data.get("kind")
        key = data.get("key")
        object_data = data.get("object")

        if version is None or kind is None or key is None or object_data is None:
            raise ValueError("Missing required fields in PutObject JSON.")

        return PutObject(
            version=version, kind=ObjectKind(kind), key=key, object=object_data
        )


@dataclass(frozen=True)
class Goodbye:
    """
    Goodbye represents a goodbye event.
    """

    reason: str
    # True if the goodbye carries the FDv1 Fallback Directive in its protocolFallbackTTL field.
    fallback_to_fdv1: bool = False
    # The directive's Fallback TTL in seconds, or None if the field is not a number.
    fallback_ttl: Optional[float] = None

    def to_dict(self) -> dict:
        """
        Serializes the Goodbye to a JSON-compatible dictionary.
        """
        return {
            "reason": self.reason,
        }

    @staticmethod
    def from_dict(data: dict) -> "Goodbye":
        """
        Deserializes a Goodbye event from a JSON-compatible dictionary.
        """
        reason = data.get("reason")

        if reason is None:
            raise ValueError("Missing required fields in Goodbye JSON.")

        ttl = data.get("protocolFallbackTTL")
        if ttl is None:
            return Goodbye(reason=reason)
        is_number = isinstance(ttl, (int, float)) and not isinstance(ttl, bool)
        return Goodbye(reason=reason, fallback_to_fdv1=True, fallback_ttl=ttl if is_number else None)


@dataclass(frozen=True)
class Error:
    """
    Error represents an error event.
    """

    payload_id: str
    reason: str

    def to_dict(self) -> dict:
        """
        Serializes the Error to a JSON-compatible dictionary.
        """
        return {
            "payloadId": self.payload_id,
            "reason": self.reason,
        }

    @staticmethod
    def from_dict(data: dict) -> "Error":
        """
        Deserializes an Error from a JSON-compatible dictionary.
        """
        payload_id = data.get("payloadId")
        reason = data.get("reason")

        if payload_id is None or reason is None:
            raise ValueError("Missing required fields in Error JSON.")

        return Error(payload_id=payload_id, reason=reason)
