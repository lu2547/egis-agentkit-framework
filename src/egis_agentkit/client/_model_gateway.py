"""OpenAI-compatible model calls with one retry budget and verified stream completion."""

import asyncio
import logging
import math
import random
import re
from contextlib import aclosing, asynccontextmanager
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from weakref import WeakValueDictionary

import httpx
import openai
from agentscope.message import TextBlock
from agentscope.model import ChatResponse, OpenAIChatModel
from agentscope.types import ErrorInfo, ErrorType

from egis_agentkit.client.nacos._settings import ModelGatewayConfig

logger = logging.getLogger(__name__)
# Active calls retain the semaphore. Separate event loops never share asyncio primitives.
_gates = WeakValueDictionary()

_LENGTH = "模型输出达到长度上限，已保留本次生成的内容。"
_REPEAT = "模型持续重复同一段文字，已停止生成并保留已有内容。"
_CONNECTION = "模型连接中断，已保留本次收到的内容。"
_LIMIT = "模型网关当前请求过多，请稍后再试。"


class ModelReplyFailure(Exception):
    def __init__(
        self, kind, message, *, retryable=False, retry_after=0, finish_reason=None
    ):
        super().__init__(message)
        self.info = ErrorInfo(type=kind, message=message)
        self.finish_reason = finish_reason or kind.value
        self.retryable = retryable
        self.retry_after = retry_after
        self.text = ""
        self.usage = None
        self.published = False


class _BadModelRequest(ModelReplyFailure):
    """Retain the SDK's alternate strategies for unsupported structured-output APIs."""


class _Admission:
    def __init__(self):
        self.changed = asyncio.Condition()
        self.active = 0
        self.limit = 0
        self.revision = -1
        self.resume_at = 0.0
        self.timer = None

    def defer(self, delay):
        loop = asyncio.get_running_loop()
        deadline = loop.time() + delay
        if delay <= 0 or deadline <= self.resume_at:
            return
        self.resume_at = deadline
        if self.timer:
            self.timer.cancel()
        # Retain the gate in the weak cache during a provider-directed cooldown.
        self.timer = loop.call_at(deadline, self._resume)

    def _resume(self):
        self.timer = None

    @asynccontextmanager
    async def acquire(self, policy, revision):
        async with self.changed:
            if revision >= self.revision:
                self.revision = revision
                if self.limit != policy.max_concurrent_calls:
                    self.limit = policy.max_concurrent_calls
                    self.changed.notify_all()
            await self.changed.wait_for(lambda: self.active < self.limit)
            self.active += 1
        try:
            while (delay := self.resume_at - asyncio.get_running_loop().time()) > 0:
                if delay > policy.max_retry_after_seconds:
                    raise ModelReplyFailure(ErrorType.RATE_LIMIT, _LIMIT)
                await asyncio.sleep(delay)
            yield
        finally:
            async with self.changed:
                self.active -= 1
                self.changed.notify(1)


class _RepeatedProse:
    """Recognize consecutive identical prose sentences/lines, ignoring Markdown structure."""

    def __init__(self, limit):
        self.limit = limit
        self.tail = ""
        self.line_start = True
        self.skip_line = False
        self.fence = ""
        self.previous = ""
        self.count = 0

    def feed(self, text):
        carried = len(self.tail)
        self.tail += text
        pos = 0
        for match in re.finditer(r"[\n。！？!?.]", self.tail):
            part = self.tail[pos : match.end()].rstrip("\n")
            pos = match.end()
            if self.line_start and part:
                stripped = part.lstrip()
                fence = re.match(r"^(`{3,}|~{3,})", stripped)
                self.skip_line = bool(
                    self.fence
                    or fence
                    or part.startswith("    ")
                    or re.match(r"^(?:[-*+#>|]|\d+[.)](?:\s|$))", stripped)
                )
                if fence and (not self.fence or fence[1].startswith(self.fence)):
                    self.fence = "" if self.fence else fence[1]
            self.line_start = match.group().endswith("\n")
            if self.skip_line:
                self.count = 0
            elif sentence := part.strip():
                if (
                    len(sentence) > 512
                    or sentence[-1] not in "。！？!?."
                    or not any(char.isalpha() for char in sentence)
                ):
                    self.count = 0
                else:
                    self.count = self.count + 1 if sentence == self.previous else 1
                    self.previous = sentence
                    if self.count >= self.limit:
                        return pos - carried
        self.tail = self.tail[pos:]
        # A long unfinished line can contain minified code or binary data.
        if len(self.tail) > 1024:
            self.tail = ""
            self.skip_line = True
            self.line_start = False
            self.count = 0
        return 0


def _retry_after(headers):
    value = headers.get("retry-after")
    if not value:
        return 0
    try:
        seconds = float(value)
        return max(0, seconds) if math.isfinite(seconds) else 0
    except ValueError:
        try:
            return max(
                0,
                (
                    parsedate_to_datetime(value) - datetime.now(timezone.utc)
                ).total_seconds(),
            )
        except (ValueError, TypeError, OverflowError):
            return 0


def _provider_failure(exc, policy):
    status = getattr(exc, "status_code", None)
    code = str(getattr(exc, "code", "") or "")
    headers = exc.response.headers if isinstance(exc, openai.APIStatusError) else {}
    if status == 429 or code in policy.rate_limit_codes:
        failure = ModelReplyFailure(
            ErrorType.RATE_LIMIT,
            _LIMIT,
            retryable=True,
            retry_after=_retry_after(headers),
        )
    elif status == 403:
        failure = ModelReplyFailure(
            ErrorType.PERMISSION, "模型服务拒绝了此次请求，请检查模型访问权限。"
        )
    elif status == 401:
        failure = ModelReplyFailure(
            ErrorType.AUTHENTICATION, "模型服务认证失败，请检查模型凭证。"
        )
    elif isinstance(exc, (openai.APIConnectionError, httpx.TransportError)):
        failure = ModelReplyFailure(ErrorType.CONNECTION, _CONNECTION, retryable=True)
    elif status and (status >= 500 or status in (408, 409)):
        failure = ModelReplyFailure(
            ErrorType.UPSTREAM,
            "模型服务暂时不可用。",
            retryable=True,
            retry_after=_retry_after(headers),
        )
    elif status:
        failure_type = _BadModelRequest if status == 400 else ModelReplyFailure
        failure = failure_type(ErrorType.INVALID_REQUEST, "模型服务拒绝了请求参数。")
    else:
        failure = ModelReplyFailure(ErrorType.UPSTREAM, "模型服务返回异常响应。")
    request_id = str(getattr(exc, "request_id", "") or "")
    logger.warning(
        "model.gateway_error",
        extra={
            "context": {
                "status": status,
                "error_type": failure.info.type.value,
                "provider_code": code if re.fullmatch(r"[0-9]{1,12}", code) else None,
                "provider_request_id": request_id
                if re.fullmatch(r"[\w:.\-]{1,100}", request_id, re.ASCII)
                else None,
            }
        },
    )
    return failure


class _GatewayChatModel(OpenAIChatModel):
    """Delegate native model configuration and parsing; retain its resolved formatter and HTTP pool."""

    def __init__(self, native, policy, revision, agent_reply):
        self._native = native
        self.policy = policy
        self.policy_revision = revision
        self.agent_reply = agent_reply
        self.max_retries = 0
        self.client = native.client.with_options(max_retries=0)

    def __getattr__(self, name):
        return getattr(object.__getattribute__(self, "_native"), name)

    @classmethod
    def _get_structured_output_fallback_exceptions(cls):
        return (*super()._get_structured_output_fallback_exceptions(), _BadModelRequest)

    @classmethod
    def list_models(cls, custom_yaml_dir=None):
        return OpenAIChatModel.list_models(custom_yaml_dir)

    async def __call__(self, *args, **kwargs):
        try:
            result = await super().__call__(*args, **kwargs)
            if not self.stream or not hasattr(result, "aclose"):
                return result
            ready_stream = self._deliver(result)
            await anext(ready_stream)
            return ready_stream
        except ModelReplyFailure as failure:
            if not (self.agent_reply and failure.text and not failure.published):
                raise
            # Return the partial answer across AgentScope's model-selection
            # boundary, before reporting its failure. Otherwise fallback replaces
            # even a non-streamed answer that already contains usable text.
            return self._partial_answer(failure)

    @staticmethod
    async def _deliver(result):
        # Let AgentScope choose its fallback while no data has escaped.
        # Prime this generator so even aclose() before first consumption
        # releases the provider response and its admission slot.
        async with aclosing(result):
            first = await anext(result)
            yield None
            yield first
            async for chunk in result:
                yield chunk

    @staticmethod
    async def _partial_answer(failure):
        failure.published = True
        yield ChatResponse(content=[TextBlock(text=failure.text)], is_last=False)
        raise failure

    def _parse_completion_response(self, start_datetime, response, audio_format="wav"):
        parsed = super()._parse_completion_response(
            start_datetime, response, audio_format
        )
        text = "".join(b.text for b in parsed.content if isinstance(b, TextBlock))
        message = None
        if response.choices and response.choices[0].finish_reason == "length":
            message = _LENGTH
        elif _RepeatedProse(self.policy.repeat_sentence_limit).feed(text + "\n"):
            message = _REPEAT
        if message:
            failure = ModelReplyFailure(
                ErrorType.UPSTREAM,
                message,
                finish_reason="length" if message == _LENGTH else "repetition",
            )
            failure.text = text
            failure.usage = parsed.usage
            raise failure
        return parsed

    async def _parse_stream_response(self, start_datetime, response):
        finish = None

        async def observed(stream):
            nonlocal finish
            async for chunk in stream:
                if chunk.choices:
                    finish = chunk.choices[0].finish_reason or finish
                yield chunk

        @asynccontextmanager
        async def tracking():
            async with response as stream:
                async with aclosing(observed(stream)) as chunks:
                    yield chunks

        try:
            async with aclosing(
                super()._parse_stream_response(start_datetime, tracking())
            ) as parsed:
                async for delta in parsed:
                    yield delta
        except (openai.APIConnectionError, httpx.TransportError):
            # A trailing usage frame may be lost after an explicit terminal choice.
            if not finish:
                raise
        if finish == "length":
            raise ModelReplyFailure(ErrorType.UPSTREAM, _LENGTH, finish_reason="length")
        if not finish:
            raise ModelReplyFailure(
                ErrorType.CONNECTION,
                _CONNECTION,
                retryable=True,
                finish_reason="incomplete_stream",
            )

    async def _call_api(self, *args, **kwargs):
        attempts = self._attempts(args, kwargs)
        if self.stream:
            return attempts
        async with aclosing(attempts):
            return await anext(attempts)

    async def _attempts(self, args, kwargs):
        origin = self.client.base_url
        key = (asyncio.get_running_loop(), origin.scheme, origin.host, origin.port)
        gate = _gates.get(key)
        if gate is None:
            gate = _gates[key] = _Admission()
        for attempt in range(self.policy.max_retries + 1):
            emitted = False
            prose = _RepeatedProse(self.policy.repeat_sentence_limit)
            text = []
            usage = None
            try:
                async with gate.acquire(self.policy, self.policy_revision):
                    result = await super()._call_api(*args, **kwargs)
                    if not self.stream:
                        yield result
                        return
                    async with aclosing(result):
                        async for chunk in result:
                            usage = chunk.usage or usage
                            for block in chunk.content:
                                if isinstance(block, TextBlock):
                                    if stop := prose.feed(block.text):
                                        failure = ModelReplyFailure(
                                            ErrorType.UPSTREAM,
                                            _REPEAT,
                                            finish_reason="repetition",
                                        )
                                        failure.text = block.text[:stop]
                                        raise failure
                                    text.append(block.text)
                            emitted |= bool(chunk.content)
                            yield chunk
                    return
            except ModelReplyFailure as exc:
                failure = exc
            except (openai.APIError, httpx.TransportError) as exc:
                native_error = self._native._normalize_exception(exc)
                if native_error is not exc:
                    raise native_error from None
                failure = _provider_failure(exc, self.policy)
            if emitted:
                failure.text = "".join(text)
                failure.published = True
                failure.usage = usage
            delay = random.uniform(0.5, 1.5) * self.retry_delay * (2**attempt)
            if failure.info.type == ErrorType.RATE_LIMIT and failure.retryable:
                gate.defer(max(failure.retry_after, delay))
            if (
                emitted
                or not failure.retryable
                or attempt == self.policy.max_retries
                or failure.retry_after > self.policy.max_retry_after_seconds
            ):
                raise failure from None
            await asyncio.sleep(failure.retry_after + delay)


def guard_chat_model(model, policy=None, *, revision=0, agent_reply=False):
    # Provider subclasses can implement different parsers and termination contracts.
    if type(model) is OpenAIChatModel:
        return _GatewayChatModel(
            model, policy or ModelGatewayConfig(), revision, agent_reply
        )
    return model
