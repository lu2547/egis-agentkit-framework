"""手动指定一位专家时，主对话只负责投递和转达。"""

import json
from unittest.mock import AsyncMock

import pytest
from agentscope.app._tool import TeamCreate, TeamSay
from agentscope.app.message_bus import InMemoryMessageBus, MessageBusKeys
from agentscope.app.middleware import InboxMiddleware
from agentscope.message import HintBlock, UserMsg
from agentscope.middleware import SteeringInput, SteeringMiddleware
from agentscope.tool import Read, Toolkit
from test_collaboration import ref, setup_task
from test_domain import expert
from test_tool_loop import ScriptedModel

from egis_agentkit.bootstrap._middlewares import (
    build_team_prompt_middleware,
    build_tool_access_middleware,
)
from egis_agentkit.core.agent._runtime import AgentKitAgent
from egis_agentkit.errors import Forbidden
from egis_agentkit.service.access._permission import PermissionService
from egis_agentkit.service.agent._agent_manager import AgentManager
from egis_agentkit.service.session._message_bus_override import SessionMessageBus
from egis_agentkit.service.session._preparation import SessionPreparationService
from egis_agentkit.service.team._collaboration import TeamCollaborationService


async def turn(
    storage, root, bus, task, user, message, *, extra=(), authorize_tools=None
):
    """每次按主会话重新装配，确保委托保存在会话里。"""
    sid = task["session_id"]
    async with SessionPreparationService(storage, root).bind(sid) as scope:
        args = storage, bus, None, user.user_id, sid, scope.agent_id
        model = ScriptedModel([])
        agent = AgentKitAgent(
            name="personal",
            system_prompt="你是个人助理。",
            state=scope.session_record.state.model_copy(deep=True),
            model=model,
            toolkit=Toolkit(
                tools=[TeamCreate(*args), TeamSay(*args), Read(model_input_types=[])]
            ),
            middlewares=[
                *extra,
                InboxMiddleware(bus),
                build_tool_access_middleware(
                    user,
                    scope,
                    PermissionService(storage),
                    authorize_tools=authorize_tools,
                ),
                build_team_prompt_middleware(scope),
            ],
        )
        response = await agent.reply(message)
        await storage.update_session_state(
            user.user_id, task["agent_id"], sid, agent.state
        )
        members = agent.state.middle_context["egis_agentkit"]["collaboration"][
            "members"
        ]
        return model.rounds, response.get_text_content(), members


async def test_selected_expert_owns_first_task_and_reports_without_leader_execution(
    storage, tmp_path
):
    user, writer, tasks, task = await setup_task(storage, tmp_path)
    sid = task["session_id"]
    async with InMemoryMessageBus() as bus:
        await TeamCollaborationService.stage_collaborators(
            tasks, user, sid, bus, "select", [ref(writer)]
        )
        message = UserMsg(name="user", content="写一份年度报告")
        rounds, text, (member,) = await turn(
            storage, tmp_path, bus, task, user, message
        )
        worker_id = member["worker_session_id"]
        (first,) = await bus.queue_drain(MessageBusKeys.inbox(worker_id))
        assert "写一份年度报告" in str(first)
        assert rounds == 0 and writer["agent_display_name"] in text
        assert "独立完成" in str(first)
        send = TeamSay(
            storage,
            bus,
            None,
            user.user_id,
            worker_id,
            member["native_agent_id"],
            role="worker",
        )
        await send(
            to="personal", content="报告已完成，详见 [报告](artifacts/报告.md)。"
        )
        rounds, text, _ = await turn(storage, tmp_path, bus, task, user, None)
        assert rounds == 0 and text == "报告已完成，详见 [报告](artifacts/报告.md)。"
        assert await bus.queue_drain(MessageBusKeys.inbox(worker_id)) == []


async def test_followup_stays_with_expert_until_replaced_or_removed(storage, tmp_path):
    user, writer, tasks, task = await setup_task(storage, tmp_path)
    other = await AgentManager(storage).add_definition(user, expert(name="editor"))
    sid = task["session_id"]
    async with InMemoryMessageBus() as bus:

        async def send(message):
            return await turn(storage, tmp_path, bus, task, user, message)

        await TeamCollaborationService.stage_collaborators(
            tasks, user, sid, bus, "first", [ref(writer)]
        )
        original = UserMsg(name="user", content="整理材料")
        _, _, (first,) = await send(original)
        old_inbox = MessageBusKeys.inbox(first["worker_session_id"])
        await bus.queue_drain(old_inbox)
        await send(original)
        assert not await bus.queue_drain(old_inbox)
        await TeamCollaborationService.stage_collaborators(
            tasks, user, sid, bus, "reselect", [ref(writer)]
        )
        await send(original)
        assert not await bus.queue_drain(old_inbox)
        followup = UserMsg(name="user", content="改成一页")
        rounds, _, _ = await send(followup)
        (delivery,) = await bus.queue_drain(old_inbox)
        assert "改成一页" in str(delivery) and rounds == 0
        await send(followup)
        assert not await bus.queue_drain(old_inbox)

        await TeamCollaborationService.stage_collaborators(
            tasks, user, sid, bus, "switch", [ref(other)]
        )
        late = TeamSay(
            storage,
            bus,
            None,
            user.user_id,
            first["worker_session_id"],
            first["native_agent_id"],
            role="worker",
        )
        await late(to="personal", content="旧专家迟到的报告")
        rounds, text, members = await send(UserMsg(name="user", content="现在校对"))
        assert rounds == 0 and "已交给" in text and "旧专家" not in text
        await late(to="personal", content="另一份旧报告")
        rounds, text, _ = await send(None)
        assert rounds == 0 and "另一份旧报告" not in text
        second = next(m for m in members if m["definition_id"] == other["id"])
        new_inbox = MessageBusKeys.inbox(second["worker_session_id"])
        await send(UserMsg(name="user", content="检查错字"))
        assert not await bus.queue_drain(old_inbox)
        a, b = await bus.queue_drain(new_inbox)
        assert "现在校对" in str(a) and "检查错字" in str(b)
        await TeamCollaborationService.remove_collaborator(
            tasks, user, sid, second["worker_session_id"], bus
        )
        rounds, _, _ = await send(UserMsg(name="user", content="普通对话"))
        assert rounds == 1 and not await bus.queue_drain(old_inbox)


async def test_same_named_previous_worker_cannot_answer_for_replacement(
    storage, tmp_path
):
    user, writer, tasks, task = await setup_task(storage, tmp_path)
    sid = task["session_id"]
    async with SessionMessageBus(deployment_mode="standalone") as bus:
        await TeamCollaborationService.stage_collaborators(
            tasks, user, sid, bus, "select", [ref(writer)]
        )
        args = storage, tmp_path, bus, task, user
        _, _, (first,) = await turn(*args, UserMsg(name="user", content="起草"))
        old_sid = first["worker_session_id"]
        async with SessionPreparationService(storage, tmp_path).bind(old_sid) as worker:
            say = TeamSay(
                storage,
                bus,
                None,
                user.user_id,
                old_sid,
                worker.agent_id,
                role="worker",
            )
            await say(to="personal", content="旧版本的报告")
        await TeamCollaborationService.remove_collaborator(
            tasks, user, sid, old_sid, bus
        )
        await TeamCollaborationService.stage_collaborators(
            tasks, user, sid, bus, "again", [ref(writer)]
        )
        rounds, text, _ = await turn(*args, UserMsg(name="user", content="重写"))
        assert rounds == 0 and "已交给" in text and "旧版本" not in text


async def test_followup_cannot_bypass_disabled_team_say(storage, tmp_path):
    user, writer, tasks, task = await setup_task(storage, tmp_path)
    async with InMemoryMessageBus() as bus:
        await TeamCollaborationService.stage_collaborators(
            tasks, user, task["session_id"], bus, "select", [ref(writer)]
        )
        args = storage, tmp_path, bus, task, user
        _, _, (member,) = await turn(*args, UserMsg(name="user", content="排版"))
        inbox = MessageBusKeys.inbox(member["worker_session_id"])
        await bus.queue_drain(inbox)

        async def deny_team_say(agent, tools):
            return [tool for tool in tools if tool.name != "TeamSay"]

        with pytest.raises(Forbidden):
            await turn(
                *args,
                UserMsg(name="user", content="禁止转发"),
                authorize_tools=deny_team_say,
            )
        assert not await bus.queue_drain(inbox)


@pytest.mark.parametrize("delivered", [False, True])
async def test_recovered_invitation_preserves_new_input_and_ids(
    storage, tmp_path, delivered
):
    user, writer, tasks, task = await setup_task(storage, tmp_path)
    sid = task["session_id"]
    async with InMemoryMessageBus() as bus:
        await TeamCollaborationService.stage_collaborators(
            tasks, user, sid, bus, "select", [ref(writer)]
        )
        args = storage, tmp_path, bus, task, user
        original = UserMsg(name="user", content="首条任务")
        extra = UserMsg(name="user", content="补充预算")
        _, _, (member,) = await turn(*args, original)
        inbox = MessageBusKeys.inbox(member["worker_session_id"])
        await bus.queue_drain(inbox)
        async with SessionPreparationService(storage, tmp_path).bind(sid) as scope:
            journal = scope.binding["collaboration"]
            request = journal["requests"][0]
            request["completed"] = False
            if not delivered:
                request.pop("delivered")
                member = journal["members"][0]
                member.pop("delivered_inputs")
                member.pop("worker_session_id")
                member["status"] = "pending"
            await storage.sessions.save_state(scope.session_record)
        await turn(*args, extra)
        queued = str(await bus.queue_drain(inbox))
        assert queued.count("补充预算") == 1
        assert queued.count("首条任务") == int(not delivered)
        await turn(*args, original)
        await turn(*args, extra)
        assert not await bus.queue_drain(inbox)


async def test_steering_is_forwarded_to_the_assigned_worker(storage, tmp_path):
    user, writer, tasks, task = await setup_task(storage, tmp_path)
    sid = task["session_id"]
    async with InMemoryMessageBus() as bus:
        await TeamCollaborationService.stage_collaborators(
            tasks, user, sid, bus, "select", [ref(writer)]
        )
        source = AsyncMock()
        source.read.side_effect = [
            [
                SteeringInput(
                    id="extra", messages=[UserMsg(name="user", content="保留原图")]
                )
            ],
            [],
        ]
        rounds, _, (member,) = await turn(
            storage,
            tmp_path,
            bus,
            task,
            user,
            UserMsg(name="user", content="排版"),
            extra=[SteeringMiddleware(source, hint_source="chat_input_steering")],
        )
        assert rounds == 0
        first, second = await bus.queue_drain(
            MessageBusKeys.inbox(member["worker_session_id"])
        )
        assert "排版" in str(first) and "保留原图" in str(second)


async def test_report_and_failure_arriving_before_leader_reasoning_are_not_lost(
    storage, tmp_path
):
    user, writer, tasks, task = await setup_task(storage, tmp_path)
    sid = task["session_id"]
    async with InMemoryMessageBus() as bus:
        await TeamCollaborationService.stage_collaborators(
            tasks, user, sid, bus, "select", [ref(writer)]
        )

        async def reply_with_notice(source, hint):
            await bus.queue_push(
                MessageBusKeys.inbox(sid),
                HintBlock(source=json.dumps(source), hint=hint).model_dump(mode="json"),
            )
            return await turn(
                storage, tmp_path, bus, task, user, UserMsg(name="user", content="排版")
            )

        rounds, text, _ = await reply_with_notice(
            {"label": "team", "sublabel": "writer"},
            '<team-message from="writer">\n报告已完成\n</team-message>',
        )
        assert rounds == 0 and text == "报告已完成"
        rounds, text, _ = await reply_with_notice(
            {"label": "System", "sublabel": "Reminder"},
            "<system-reminder>Team member 'writer' was interrupted mid-task and has stopped. Someone cancelled that run deliberately.</system-reminder>",
        )
        assert rounds == 0 and "中断" in text and "已交给" not in text
        rounds, text, _ = await reply_with_notice(
            {"label": "System", "sublabel": "Reminder"},
            "<system-reminder>Team member 'writer' hit an error while running, "
            "so it never called TeamSay to report. Error: 配额不足。 "
            "Judge from the error type whether to retry.</system-reminder>",
        )
        assert rounds == 0 and text == "专家执行失败。配额不足。"


async def test_steering_after_a_report_does_not_replay_it(storage, tmp_path):
    user, writer, tasks, task = await setup_task(storage, tmp_path)
    sid = task["session_id"]
    async with InMemoryMessageBus() as bus:
        await TeamCollaborationService.stage_collaborators(
            tasks, user, sid, bus, "select", [ref(writer)]
        )
        await bus.queue_push(
            MessageBusKeys.inbox(sid),
            HintBlock(
                source=json.dumps({"label": "team", "sublabel": "writer"}),
                hint='<team-message from="writer">\n上一份报告\n</team-message>',
            ).model_dump(mode="json"),
        )
        source = AsyncMock()
        source.read.side_effect = [
            [],
            [
                SteeringInput(
                    id="extra", messages=[UserMsg(name="user", content="改成一页")]
                )
            ],
            [],
            [],
        ]
        rounds, text, _ = await turn(
            storage,
            tmp_path,
            bus,
            task,
            user,
            UserMsg(name="user", content="排版"),
            extra=[SteeringMiddleware(source, hint_source="chat_input_steering")],
        )
        assert rounds == 0 and "已交给" in text and "上一份报告" not in text


async def test_multiple_manual_experts_still_use_the_leader(storage, tmp_path):
    user, writer, tasks, task = await setup_task(storage, tmp_path)
    other = await AgentManager(storage).add_definition(user, expert(name="editor"))
    async with InMemoryMessageBus() as bus:
        await TeamCollaborationService.stage_collaborators(
            tasks, user, task["session_id"], bus, "pair", [ref(writer), ref(other)]
        )
        rounds, _, members = await turn(
            storage,
            tmp_path,
            bus,
            task,
            user,
            UserMsg(name="user", content="共同写报告"),
        )
        assert rounds == 1 and len(members) == 2
        for member in members:
            (item,) = await bus.queue_drain(
                MessageBusKeys.inbox(member["worker_session_id"])
            )
            assert "与你专长相关的部分" in str(item)
