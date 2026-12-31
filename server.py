# -*- coding: utf-8 -*-
import sys, subprocess, os
try:
    from aiohttp import web
except ImportError:
    print("未检测到 aiohttp，正在自动安装...")
    subprocess.check_call([sys.executable, "-m", "pip", "install", "aiohttp"])
    from aiohttp import web

import json, uuid, socket, logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(message)s')
log = logging.getLogger("screen-share")

BASE = os.path.dirname(os.path.abspath(__file__))

class Signaling:
    def __init__(self):
        self.sender = None          # 投屏端 ws（全局唯一）
        self.receivers = {}         # receiver_id -> ws

    async def _safe_send(self, ws, obj):
        try:
            if ws and not ws.closed:
                await ws.send_str(json.dumps(obj))
        except Exception as e:
            log.warning("发送失败: %s", e)

    async def handle_sender(self, ws):
        if self.sender is not None:
            await self._safe_send(ws, {"type": "error", "msg": "已有一台设备正在投屏"})
            await ws.close(); return
        self.sender = ws
        log.info("投屏端 (Sender) 已连接")
        # 把当前已经在等待的接收端补发给投屏端
        for rid in self.receivers:
            await self._safe_send(ws, {"type": "receiver_joined", "receiver_id": rid})
        try:
            async for msg in ws:
                if msg.type != web.WSMsgType.TEXT:
                    continue
                data = json.loads(msg.data)
                rid = data.get("target")
                if rid in self.receivers:
                    await self._safe_send(self.receivers[rid], data)
        finally:
            self.sender = None
            log.info("投屏端 (Sender) 已断开")
            for r_ws in self.receivers.values():
                await self._safe_send(r_ws, {"type": "sender_left"})

    async def handle_receiver(self, ws, rid):
        self.receivers[rid] = ws
        log.info("接收端 (Receiver) %s 已连接", rid)
        # 关键：把服务器分配的 rid 也告诉接收端，接收端回包时带上，避免路由错位
        await self._safe_send(ws, {"type": "welcome", "you_id": rid})
        if self.sender:
            await self._safe_send(self.sender, {"type": "receiver_joined", "receiver_id": rid})
        else:
            await self._safe_send(ws, {"type": "wait_sender"})
        try:
            async for msg in ws:
                if msg.type != web.WSMsgType.TEXT:
                    continue
                data = json.loads(msg.data)
                data["from"] = rid           # 盖上来源戳，sender 用 from 路由
                await self._safe_send(self.sender, data)
        finally:
            self.receivers.pop(rid, None)
            log.info("接收端 (Receiver) %s 已断开", rid)
            await self._safe_send(self.sender, {"type": "receiver_left", "receiver_id": rid})

    async def ws_handler(self, request):
        ws = web.WebSocketResponse(max_msg_size=10 * 1024 * 1024)
        await ws.prepare(request)
        role = request.query.get("role")
        if role == "sender":
            await self.handle_sender(ws)
        elif role == "receiver":
            await self.handle_receiver(ws, str(uuid.uuid4()))
        else:
            await ws.close()
        return ws

sg = Signaling()

async def index(request):
    return web.FileResponse(os.path.join(BASE, "static", "sender.html"))

async def receive(request):
    return web.FileResponse(os.path.join(BASE, "static", "receiver.html"))

app = web.Application()
app.router.add_get("/", index)
app.router.add_get("/receive", receive)
app.router.add_get("/ws", sg.ws_handler)

if __name__ == "__main__":
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80)); local_ip = s.getsockname()[0]; s.close()
    except Exception:
        local_ip = "127.0.0.1"
    print("=" * 52)
    print(" 投屏端请访问: http://%s:8080" % local_ip)
    print(" 接收端请访问: http://%s:8080/receive" % local_ip)
    print("=" * 52)
    web.run_app(app, host="0.0.0.0", port=8080)
