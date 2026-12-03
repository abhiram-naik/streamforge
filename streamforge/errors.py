"""Domain errors. The HTTP layer maps each one to a status code and error code."""


class StreamForgeError(Exception):
    status_code = 400
    code = "BAD_REQUEST"

    def __init__(self, message: str, **details: object) -> None:
        super().__init__(message)
        self.message = message
        self.details = details


class TopicNotFound(StreamForgeError):
    status_code = 404
    code = "UNKNOWN_TOPIC"


class TopicAlreadyExists(StreamForgeError):
    status_code = 409
    code = "TOPIC_ALREADY_EXISTS"


class PartitionNotFound(StreamForgeError):
    status_code = 404
    code = "UNKNOWN_PARTITION"


class InvalidRequest(StreamForgeError):
    status_code = 422
    code = "INVALID_REQUEST"


class OffsetOutOfRange(StreamForgeError):
    status_code = 416
    code = "OFFSET_OUT_OF_RANGE"


class RecordTooLarge(StreamForgeError):
    status_code = 413
    code = "RECORD_TOO_LARGE"


class UnknownMember(StreamForgeError):
    """The member was never in the group or was kicked out (session timeout)."""

    status_code = 404
    code = "UNKNOWN_MEMBER"


class IllegalGeneration(StreamForgeError):
    """The member is acting on an old assignment. It must re-sync (heartbeat)."""

    status_code = 409
    code = "ILLEGAL_GENERATION"


class NotPartitionOwner(StreamForgeError):
    """Commit for a partition this member is not assigned in the current generation."""

    status_code = 409
    code = "NOT_PARTITION_OWNER"


class GroupNotFound(StreamForgeError):
    status_code = 404
    code = "UNKNOWN_GROUP"


class Forbidden(StreamForgeError):
    status_code = 403
    code = "FORBIDDEN"
