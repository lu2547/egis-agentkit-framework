"""Associate file observations with dispatched calls, independent of hook order."""

TOOL_LOOP_STATE = "egis_tool_loop"


def record_project_change(state, call_id, changed):
    """Only annotate the matching call in this reply. Never retain file paths."""
    current = getattr(state, "middle_context", {}).get(TOOL_LOOP_STATE)
    if current and current["reply_id"] == state.reply_id:
        for row in reversed(current["history"]):
            if row["call_id"] == call_id:
                row["project_changed"] = changed
                break
