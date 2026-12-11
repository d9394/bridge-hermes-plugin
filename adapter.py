from __future__ import annotations

import asyncio
import re
import base64
import json
import logging
import mimetypes
import os
import uuid
from pathlib import Path
from typing import Any, Dict, Optional

logger = logging.getLogger(__name__)

try:
    import aiohttp
    AIOHTTP_AVAILABLE = True
except ImportError:
    aiohttp = None
    AIOHTTP_AVAILABLE = False

from gateway.config import Platform, PlatformConfig
from gateway.platforms.base import (
    BasePlatformAdapter,
    MessageEvent,
    MessageType,
    SendResult,
    cache_image_from_url,
    safe_url_for_log,
)


def _load_dotenv():
    from pathlib import Path
    env_path = Path.home() / ".hermes" / ".env"
    if not env_path.exists():
        return
    with open(env_path) as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, _, val = line.partition("=")
            key = key.strip()
            val = val.strip().strip('"').strip("'")
            if key not in os.environ:
                os.environ[key] = val


def check_bridge_requirements() -> bool:
    if not AIOHTTP_AVAILABLE:
        return False
    _load_dotenv()
    return bool(os.getenv("BRIDGE_TOKEN"))


def _apply_yaml_config(yaml_cfg: dict, platform_cfg: PlatformConfig) -> Optional[dict]:
    extra_updates = {}
    bridge_cfg = yaml_cfg.get("bridge", {})
    
    if "token" in bridge_cfg and not os.getenv("BRIDGE_TOKEN"):
        os.environ["BRIDGE_TOKEN"] = str(bridge_cfg["token"])
        
    if "ws_url" in bridge_cfg and not os.getenv("BRIDGE_WS_URL"):
        os.environ["BRIDGE_WS_URL"] = str(bridge_cfg["ws_url"])
        extra_updates["ws_url"] = bridge_cfg["ws_url"]
        
    if "app_id" in bridge_cfg and not os.getenv("BRIDGE_APP_ID"):
        os.environ["BRIDGE_APP_ID"] = str(bridge_cfg["app_id"])
        extra_updates["app_id"] = bridge_cfg["app_id"]
        
    if "allow_all_users" in bridge_cfg and not os.getenv("BRIDGE_ALLOW_ALL_USERS"):
        os.environ["BRIDGE_ALLOW_ALL_USERS"] = str(bridge_cfg["allow_all_users"]).lower()
        
    return extra_updates


def _is_connected(adapter: BridgeAdapter) -> bool:
    return adapter._ws is not None and not adapter._ws.closed


class BridgeAdapter(BasePlatformAdapter):
    _MAX_RECONNECT_ATTEMPTS = 50
    _BASE_DELAY = 1.0
    _MAX_DELAY = 30.0
    _SLOW_DELAY_BASE = 30.0
    _SLOW_DELAY_MAX = 86400.0

    def __init__(self, config: PlatformConfig):
        # 【关键修复 2026-11-16】平台身份必须是真正的 Platform 枚举成员。
        # 旧代码用 PlatformFakeEnum("bridge") 伪装：与真 Platform 成员既不相等也
        # 不哈希相同 → gateway 升级后 session_ingress_context._binding() 以真枚举
        # 查 runner.adapters 落空 → 每条 bridge 入站消息 RuntimeStoreError('not_found')。
        # Platform._missing_ + platform_registry 为已注册插件平台生成稳定伪成员。
        if hasattr(Platform, "BRIDGE"):
            platform_identity = Platform.BRIDGE
        else:
            platform_identity = Platform("bridge")
        super().__init__(config, platform_identity)
        self.platform = platform_identity

        ws_url = (config.extra.get("ws_url") or os.getenv("BRIDGE_WS_URL", "")).rstrip("/")
        if not ws_url:
            ws_url = "ws://localhost:8765/ws/downstream"
        
        if not ws_url.startswith("ws://") and not ws_url.startswith("wss://"):
            ws_url = f"ws://{ws_url}"
        
        self._ws_url = ws_url
        self._token: str = config.token or os.getenv("BRIDGE_TOKEN", "")
        self._app_id: str = config.extra.get("app_id") or os.getenv("BRIDGE_APP_ID", "hermes_k30")
        
        self._session: Optional[aiohttp.ClientSession] = None
        self._ws: Optional[aiohttp.ClientWebSocketResponse] = None
        self._receive_task: Optional[asyncio.Task] = None
        self._heartbeat_task: Optional[asyncio.Task] = None
        self._reconnect_attempts: int = 0
        self._slow_reconnect_attempts: int = 0
        self._conn = False

    async def connect(self, *, is_reconnect: bool = False) -> bool:
        if not self._token:
            logger.error("[bridge] Cannot connect: BRIDGE_TOKEN is missing.")
            return False
        try:
            if self._session is None or self._session.closed:
                self._session = aiohttp.ClientSession()

            logger.info("[bridge] Connecting to %s", safe_url_for_log(self._ws_url))
            self._ws = await self._session.ws_connect(self._ws_url, heartbeat=50)

            connect_msg = {
                "type": "connect",
                "app_id": self._app_id,
                "app_secret": self._token,
            }
            await self._ws.send_json(connect_msg)

            resp = await self._ws.receive(timeout=10)
            if resp.type == aiohttp.WSMsgType.TEXT:
                data = json.loads(resp.data)
                if data.get("type") in ("connect_ack", "connect.ok"):
                    session_id = data.get("session_id", "")
                    logger.info("[bridge] Connected successfully, session=%s", session_id)
                    self._reconnect_attempts = 0
                    self._slow_reconnect_attempts = 0
                    self._conn = True
                    self._receive_task = asyncio.create_task(self._receive_loop())
                    self._heartbeat_task = asyncio.create_task(self._heartbeat_loop())
                    return True
                else:
                    logger.error("[bridge] Unexpected response: %s", data)
                    return False
            else:
                logger.error("[bridge] Unexpected message type: %s", resp.type)
                return False

        except Exception as exc:
            logger.error("[bridge] Connection failed: %s", exc)
            return False

    async def disconnect(self) -> None:
        self._conn = False
        for task in [self._receive_task, self._heartbeat_task]:
            if task and not task.done():
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
        if self._ws and not self._ws.closed:
            await self._ws.close()
        if self._session and not self._session.closed:
            await self._session.close()
        logger.info("[bridge] Disconnected")

    async def _receive_loop(self) -> None:
        try:
            async for msg in self._ws:
                if msg.type == aiohttp.WSMsgType.TEXT:
                    data = json.loads(msg.data)
                    msg_type = data.get("type", "")
                    if msg_type == "ping":
                        await self._ws.send_json({"type": "pong"})
                        continue
                    if msg_type == "pong":
                        continue
                    if msg_type in ("message.received", "message.receive", "message"):
                        asyncio.create_task(self._handle_message(data))
                elif msg.type in (aiohttp.WSMsgType.ERROR, aiohttp.WSMsgType.CLOSED):
                    break
        except asyncio.CancelledError:
            pass
        except Exception as exc:
            logger.error("[bridge] Receive loop error: %s", exc)
        finally:
            if self._conn:
                logger.warning("[bridge] Connection lost, scheduling reconnect")
                asyncio.create_task(self._reconnect())

    async def _heartbeat_loop(self) -> None:
        try:
            while self._conn and self._ws and not self._ws.closed:
                await asyncio.sleep(30)
                await self._ws.send_json({"type": "ping"})
        except asyncio.CancelledError:
            pass
        except Exception:
            pass

    async def _handle_message(self, payload: dict) -> None:
        from_user = payload.get("from", "")
        content = payload.get("content", "")
        sender_name = payload.get("sender_name", "")
        message_id = payload.get("message_id", "")
        context_token = payload.get("context_token", "")
        msg_type = payload.get("message_type", "text")

        if not from_user or not content:
            return

        if content.startswith("(") and ")" in content:
            idx = content.index(")") + 1
            content = content[idx:].strip()

        chat_type = "group" if "@" in from_user and len(from_user) > 20 else "dm"
        
        media_urls = []
        media_types = []
        
        if msg_type == "image":
            media_url = payload.get("media_url", "")
            if media_url:
                try:
                    cached = await cache_image_from_url(media_url, ext=".jpg")
                    media_urls.append(cached)
                    media_types.append("image/jpg")
                except Exception as exc:
                    logger.warning("[bridge] Failed to cache media: %s", exc)

        if msg_type == "file":
            file_data = payload.get("file_data", "")
            file_name = payload.get("file_name", "file")
            if file_data:
                try:
                    import tempfile
                    suffix = os.path.splitext(file_name)[1] or ""
                    with tempfile.NamedTemporaryFile(delete=False, suffix=suffix) as tmp:
                        tmp.write(base64.b64decode(file_data))
                        cached = tmp.name
                    media_urls.append(cached)
                    media_types.append(payload.get("mime_type", "application/octet-stream"))
                except Exception as exc:
                    logger.warning("[bridge] Failed to cache file: %s", exc)

        source = self.build_source(
            chat_id=from_user,
            chat_type=chat_type,
            user_id=from_user,
        )
        
        event = MessageEvent(
            text=content,
            message_type=MessageType.PHOTO if media_urls else MessageType.TEXT,
            source=source,
            raw_message=payload,
            message_id=message_id,
            media_urls=media_urls,
            media_types=media_types,
        )
        await self.handle_message(event)

    _MEDIA_PREFIX_RE = re.compile(r"^MEDIA:\s*(.+)$", re.IGNORECASE)

    async def send(
        self,
        chat_id: str,
        content: str,
        reply_to: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> SendResult:
        if not self._ws or self._ws.closed:
            return SendResult(success=False, error="WebSocket not connected", retryable=True)

        metadata = metadata or {}

        import logging as _dbg
        _dbg.getLogger("bridge_debug").warning("[ADAPTER_SEND] chat_id=%s content=%s metadata=%s", chat_id, content[:100] if content else None, list(metadata.keys()) if metadata else None)

        media_files = metadata.get("media_files") or []
        if media_files:
            _dbg.getLogger("bridge_debug").warning("[ADAPTER_SEND] media_files=%s", [(m, v) for m, v in media_files])
            last_result = None
            for media_path, _is_voice in media_files:
                expanded = os.path.expanduser(media_path)
                if os.path.isfile(expanded):
                    result = await self.send_file(chat_id, expanded, reply_to=reply_to, metadata=metadata)
                    last_result = result
                else:
                    logger.warning("[bridge] Media file not found: %s", media_path)
            if content.strip() and last_result and last_result.success:
                return await self._send_text(chat_id, content, metadata)
            if last_result:
                return last_result
            return SendResult(success=False, error="No valid media files", retryable=False)

        media_match = self._MEDIA_PREFIX_RE.match(content.strip())
        if media_match:
            file_path = media_match.group(1).strip().strip(chr(96) + chr(34) + chr(39))
            expanded = os.path.expanduser(file_path)
            if os.path.isfile(expanded):
                return await self.send_file(chat_id, expanded, reply_to=reply_to, metadata=metadata)

        file_path = self._detect_file_path(content)
        if file_path:
            return await self.send_file(chat_id, file_path, reply_to=reply_to, metadata=metadata)

        return await self._send_text(chat_id, content, metadata)

    async def _send_text(
        self,
        chat_id: str,
        content: str,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> SendResult:
        try:
            chunks = self.truncate_message(content, max_length=4096)
            last_req_id = ""
            for chunk in chunks:
                req_id = f"r_{uuid.uuid4().hex[:8]}"
                await self._ws.send_json({
                    "type": "message.send",
                    "request_id": req_id,
                    "to": chat_id,
                    "content": chunk,
                })
                last_req_id = req_id
            return SendResult(success=True, message_id=last_req_id)
        except Exception as exc:
            logger.error("[bridge] Send failed: %s", exc)
            return SendResult(success=False, error=str(exc), retryable=True)

    @staticmethod
    def _detect_file_path(content: str) -> Optional[str]:
        stripped = content.strip()
        if not stripped or len(stripped) > 512:
            return None
        expanded = os.path.expanduser(stripped)
        if os.path.isfile(expanded):
            return expanded
        return None

    async def send_typing(self, chat_id: str, metadata=None) -> None:
        if self._ws and not self._ws.closed:
            try:
                await self._ws.send_json({
                    "type": "typing",
                    "to": chat_id,
                })
            except Exception:
                pass

    async def send_image(
        self,
        chat_id: str,
        image_url: str,
        caption: Optional[str] = None,
        reply_to: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> SendResult:
        if image_url.startswith(("http://", "https://")):
            text = f"![image]({image_url})"
            if caption:
                text = f"{caption}\n{text}"
            return await self.send(chat_id, text, reply_to=reply_to, metadata=metadata)

        local_path = os.path.expanduser(image_url)
        if os.path.isfile(local_path):
            return await self.send_file(chat_id, local_path, reply_to=reply_to, metadata=metadata)

        text = f"![image]({image_url})"
        if caption:
            text = f"{caption}\n{text}"
        return await self.send(chat_id, text, reply_to=reply_to, metadata=metadata)

    async def send_file(
        self,
        chat_id: str,
        file_path: str,
        file_name: Optional[str] = None,
        reply_to: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> SendResult:
        if not self._ws or self._ws.closed:
            return SendResult(success=False, error="WebSocket not connected", retryable=True)

        expanded = os.path.expanduser(file_path)
        if not os.path.isfile(expanded):
            return await self.send(chat_id, f"⚠️ 文件不存在: {file_path}", reply_to=reply_to, metadata=metadata)

        try:
            file_size = os.path.getsize(expanded)
            max_inline = 4 * 1024 * 1024
            if file_size > max_inline:
                return await self.send(
                    chat_id,
                    f"⚠️ 文件过大 ({file_size / 1024 / 1024:.1f}MB)，无法通过消息发送",
                    reply_to=reply_to,
                    metadata=metadata,
                )

            name = file_name or os.path.basename(expanded)
            mime_type = mimetypes.guess_type(expanded)[0] or "application/octet-stream"

            with open(expanded, "rb") as f:
                raw = f.read()
            b64 = base64.b64encode(raw).decode("ascii")

            req_id = f"f_{uuid.uuid4().hex[:8]}"
            await self._ws.send_json({
                "type": "file.send",
                "request_id": req_id,
                "to": chat_id,
                "file_data": b64,
                "file_name": name,
                "mime_type": mime_type,
            })
            logger.info("[bridge] Sent file: %s (%d bytes, %s)", name, file_size, mime_type)
            return SendResult(success=True, message_id=req_id)
        except Exception as exc:
            logger.error("[bridge] Send file failed: %s", exc)
            return SendResult(success=False, error=str(exc), retryable=True)

    async def get_chat_info(self, chat_id: str) -> Dict[str, Any]:
        return {"name": chat_id, "type": "dm", "chat_id": chat_id}

    async def _reconnect(self) -> None:
        if self._reconnect_attempts >= self._MAX_RECONNECT_ATTEMPTS:
            # Exhausted fast retries: keep trying forever with exponential slow backoff
            # (30s doubling up to one day), otherwise a temporary outage (e.g. DNS/bridge
            # restart) would kill the link for good.
            self._slow_reconnect_attempts += 1
            delay = min(
                self._SLOW_DELAY_BASE * (2 ** (self._slow_reconnect_attempts - 1)),
                self._SLOW_DELAY_MAX,
            )
            logger.warning(
                "[bridge] Reconnect attempts exhausted (%d), slow retry #%d in %.0fs",
                self._MAX_RECONNECT_ATTEMPTS, self._slow_reconnect_attempts, delay,
            )
            await asyncio.sleep(delay)
            if await self.connect():
                return
            asyncio.create_task(self._reconnect())
            return

        self._reconnect_attempts += 1
        delay = min(self._BASE_DELAY * (2 ** (self._reconnect_attempts - 1)), self._MAX_DELAY)
        logger.warning(
            "[bridge] Reconnecting in %.0fs (attempt %d/%d)",
            delay, self._reconnect_attempts, self._MAX_RECONNECT_ATTEMPTS,
        )
        await asyncio.sleep(delay)
        success = await self.connect()
        if not success:
            asyncio.create_task(self._reconnect())


def register(ctx: Any) -> None:
    ctx.register_platform(
        name="bridge",
        label="iLink Bridge",
        adapter_factory=BridgeAdapter,
        check_fn=check_bridge_requirements,
        is_connected=_is_connected,
        required_env=["BRIDGE_TOKEN"],
        apply_yaml_config_fn=_apply_yaml_config,
        allow_all_env="BRIDGE_ALLOW_ALL_USERS",
        cron_deliver_env_var="BRIDGE_HOME_CHANNEL",
        max_message_length=4096,
        emoji="🔗",
        allow_update_command=True,
    )
