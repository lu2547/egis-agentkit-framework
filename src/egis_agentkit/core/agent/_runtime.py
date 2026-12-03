"""AgentKit runtime defaults for time and team reporting."""

from contextlib import aclosing

from agentscope.agent import Agent, InjectionConfig
from agentscope.app._tool import TeamSay
from agentscope.app.middleware import TeamMemberLoopMiddleware
from agentscope.event import (
    DataBlockEndEvent,
    DataBlockStartEvent,
    ModelCallEndEvent,
    ModelCallStartEvent,
    ReplyEndEvent,
    TextBlockDeltaEvent,
    TextBlockEndEvent,
    TextBlockStartEvent,
    ThinkingBlockEndEvent,
    ThinkingBlockStartEvent,
    ToolCallEndEvent,
    ToolCallStartEvent,
    ToolResultEndEvent,
    ToolResultStartEvent,
)
from agentscope.message import DataBlock, Msg, TextBlock, ToolResultState
from agentscope.model import FinishedReason
from agentscope.types import ReplyFinishedReason

from egis_agentkit.client._model_gateway import ModelReplyFailure, guard_chat_model
from egis_agentkit.core.agent._image_review import PRESENTED_IMAGE, prepare_image_batch
from egis_agentkit.core.session._context import session_execution_context
from egis_agentkit.tool._team_say import WorkerTeamSay

DEFAULT_TIMEZONE = "Asia/Shanghai"
_BLOCK_END = {
    TextBlockStartEvent: TextBlockEndEvent,
    ThinkingBlockStartEvent: ThinkingBlockEndEvent,
    DataBlockStartEvent: DataBlockEndEvent,
}
_END_EVENTS = tuple(_BLOCK_END.values())


class _IncompleteModelCallEnd(ModelCallEndEvent):
    # Native 2.0.12 supports completed/interrupted; preserve the precise reason on the wire.
    provider_finish_reason: str


class AgentKitAgent(Agent):
    """Bind the runtime clock and the worker's reporting destination at assembly."""

    def __init__(
        self, *args, injection_config: InjectionConfig | None = None, **kwargs
    ):
        if injection_config is None:
            # Adding the offset also refreshes timestamps from older UTC contexts.
            injection_config = InjectionConfig(
                timezone=DEFAULT_TIMEZONE,
                time_format="%Y-%m-%dT%H:%M:%S%z",
            )
        super().__init__(*args, injection_config=injection_config, **kwargs)
        scope = session_execution_context.get()
        config = scope.configuration if scope is not None else None
        self._image_review_batch_size = (
            config.agent.image_review_batch_size if config else None
        )
        policy = config.model.gateway if config else None
        revision = config.revision if config else 0
        self.model = guard_chat_model(
            self.model, policy, revision=revision, agent_reply=True
        )
        if self.model_config.fallback_model is not None:
            self.model_config = self.model_config.model_copy(
                update={
                    "fallback_model": guard_chat_model(
                        self.model_config.fallback_model,
                        policy,
                        revision=revision,
                        agent_reply=True,
                    )
                }
            )
        # The SDK installs this middleware only on workers, with the resolved leader.
        for middleware in self._reply_middlewares:
            if isinstance(middleware, TeamMemberLoopMiddleware):
                for group in self.toolkit.tool_groups:
                    for index, tool in enumerate(group.tools):
                        if type(tool) is TeamSay:
                            group.tools[index] = WorkerTeamSay(
                                tool, middleware._leader_name
                            )
                break

    async def _reply_impl(self, *args, **kwargs):
        model_running = False
        open_blocks = {}
        open_tools = {}
        try:
            async with aclosing(super()._reply_impl(*args, **kwargs)) as reply:
                async for event in reply:
                    if isinstance(event, ModelCallStartEvent):
                        model_running = True
                    elif isinstance(event, ModelCallEndEvent):
                        model_running = False
                    elif type(event) in _BLOCK_END:
                        open_blocks[event.block_id] = _BLOCK_END[type(event)]
                    elif isinstance(event, _END_EVENTS):
                        open_blocks.pop(event.block_id, None)
                    elif isinstance(event, ToolCallStartEvent):
                        open_tools[event.tool_call_id] = event.tool_call_name
                    elif isinstance(event, ToolCallEndEvent):
                        open_tools.pop(event.tool_call_id, None)
                    yield event
        except ModelReplyFailure as failure:
            # Internal compression/structured calls never publish model output to the chat.
            if not model_running:
                raise
            for block_id, end_type in open_blocks.items():
                yield end_type(reply_id=self.state.reply_id, block_id=block_id)
            for tool_id, name in open_tools.items():
                ids = {"reply_id": self.state.reply_id, "tool_call_id": tool_id}
                yield ToolCallEndEvent(**ids)
                yield ToolResultStartEvent(**ids, tool_call_name=name)
                yield ToolResultEndEvent(**ids, state=ToolResultState.INTERRUPTED)
            # Store only usable text. A partial tool call must never enter ReAct state.
            blocks = [TextBlock(text=failure.text)] if failure.text else []
            self._save_to_context(blocks, failure.usage)
            if blocks and not failure.published:
                block = blocks[0]
                ids = {"reply_id": self.state.reply_id, "block_id": block.id}
                yield TextBlockStartEvent(**ids)
                yield TextBlockDeltaEvent(**ids, delta=block.text)
                yield TextBlockEndEvent(**ids)
            usage = failure.usage
            yield _IncompleteModelCallEnd(
                reply_id=self.state.reply_id,
                finished_reason=FinishedReason.INTERRUPTED,
                provider_finish_reason=failure.finish_reason,
                input_tokens=usage.input_tokens if usage else 0,
                output_tokens=usage.output_tokens if usage else 0,
                cache_input_tokens=usage.cache_input_tokens or 0 if usage else 0,
                cache_creation_input_tokens=usage.cache_creation_input_tokens or 0
                if usage
                else 0,
            )
            end = ReplyEndEvent(
                session_id=self.state.session_id,
                reply_id=self.state.reply_id,
                finished_reason=ReplyFinishedReason.ERROR,
                error=failure.info,
            )
            yield end
            yield Msg(
                id=self.state.reply_id,
                role="assistant",
                name=self.name,
                content=blocks,
                usage=self._get_reply_usage(),
                finished_reason=end.finished_reason,
                error=end.error,
            )

    async def _limit_context_images(self, cfg):
        reply = self.state.get_reply_message(self.name)
        limit = cfg.max_image_num
        if self._image_review_batch_size is not None:
            limit = min(limit, self._image_review_batch_size)
        selected = prepare_image_batch(reply, limit)
        await super()._limit_context_images(cfg)
        for block, image_version in selected:
            if isinstance(block.output[0], DataBlock):
                block.metadata[PRESENTED_IMAGE] = image_version
