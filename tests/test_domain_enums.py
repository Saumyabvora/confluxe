import re

from src.agent.schemas import SUGGESTED_ACTIONS
from src.domain.enums import ActionType, ErrorCode, ExceptionState, ExceptionType


def _assert_snake_case_values(enum_type):
    for member in enum_type:
        assert re.fullmatch(r"[a-z]+(?:_[a-z0-9]+)*", member.value)


class TestAgentTaxonomyEnums:
    def test_error_code_values_preserve_exception_taxonomy(self):
        assert {member.name: member.value for member in ErrorCode} == {
            member.name: member.value for member in ExceptionType
        }

    def test_exception_state_values_are_stable_snake_case(self):
        assert [member.value for member in ExceptionState] == ["open", "resolved"]
        _assert_snake_case_values(ExceptionState)

    def test_action_type_values_are_stable_snake_case(self):
        assert [member.value for member in ActionType] == [
            "retry_with_backoff",
            "flag_for_manual_review",
            "compare_source_and_unified_data",
            "retry_fulfillment_sync",
            "retry_handoff",
            "investigate_manually",
        ]
        _assert_snake_case_values(ActionType)

    def test_suggested_actions_use_action_type_taxonomy(self):
        assert set(SUGGESTED_ACTIONS.values()) == {
            ActionType.RETRY_WITH_BACKOFF,
            ActionType.FLAG_FOR_MANUAL_REVIEW,
            ActionType.COMPARE_SOURCE_AND_UNIFIED_DATA,
            ActionType.RETRY_FULFILLMENT_SYNC,
            ActionType.RETRY_HANDOFF,
        }
