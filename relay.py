#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
LiveCast 公网中转（零依赖，只用 Python 标准库）

  POST /push/<房间号>?title=房间名&src=camera|screen   主播推一帧 JPEG
  GET  /stream/<房间号>    MJPEG 实时画面
  GET  /rooms?q=关键词      正在直播的房间列表（搜索用）
  GET  /                   统一观看端（搜索 + 列表 + 播放，一个页面搞定）
  GET  /w/<房间号>          同一个页面，直接进某个房间
  GET  /health            健康检查

部署到免费平台（Render 等）时，平台用环境变量 PORT 指定端口。
"""

import os
import base64
import hashlib
import json
import queue
import socket
import struct
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, unquote, urlparse

ROOM_TTL = 180          # 多少秒没收到帧算下线（还在被观看的房间不算）
MAX_ROOM = 200
MAX_BODY = 3 * 1024 * 1024


WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"


def ws_accept(key):
    return base64.b64encode(hashlib.sha1((key + WS_GUID).encode()).digest()).decode()


def ws_read_frame(rfile):
    """读一个 WebSocket 帧，返回 (opcode, payload)；连接断开返回 (None, None)。"""
    hdr = rfile.read(2)
    if not hdr or len(hdr) < 2:
        return None, None
    b1, b2 = hdr[0], hdr[1]
    opcode = b1 & 0x0F
    masked = b2 & 0x80
    ln = b2 & 0x7F
    if ln == 126:
        ext = rfile.read(2)
        if len(ext) < 2:
            return None, None
        ln = struct.unpack(">H", ext)[0]
    elif ln == 127:
        ext = rfile.read(8)
        if len(ext) < 8:
            return None, None
        ln = struct.unpack(">Q", ext)[0]
    if ln > 8 * 1024 * 1024:
        return None, None
    mask = rfile.read(4) if masked else None
    data = rfile.read(ln) if ln else b""
    if len(data) < ln:
        return None, None
    if mask:
        data = bytes(d ^ mask[i % 4] for i, d in enumerate(data))
    return opcode, data


def ws_read_frame_conn(conn):
    """直接从 socket 读一帧。信令握手后 rfile 缓冲不可靠，只能自己读。"""
    def rx(n):
        buf = b""
        while len(buf) < n:
            try:
                c = conn.recv(n - len(buf))
            except Exception:
                return None
            if not c:
                return None
            buf += c
        return buf

    hdr = rx(2)
    if not hdr:
        return None, None
    b1, b2 = hdr[0], hdr[1]
    opcode = b1 & 0x0F
    masked = b2 & 0x80
    ln = b2 & 0x7F
    if ln == 126:
        ext = rx(2)
        if ext is None:
            return None, None
        ln = struct.unpack(">H", ext)[0]
    elif ln == 127:
        ext = rx(8)
        if ext is None:
            return None, None
        ln = struct.unpack(">Q", ext)[0]
    if ln > 8 * 1024 * 1024:
        return None, None
    mask = rx(4) if masked else None
    if masked and mask is None:
        return None, None
    data = rx(ln) if ln else b""
    if data is None:
        return None, None
    if mask:
        data = bytes(d ^ mask[i % 4] for i, d in enumerate(data))
    return opcode, data


class Room(object):
    def __init__(self, name):
        self.name = name
        self.cond = threading.Condition()
        self.frame = None
        self.version = 0
        self.updated = time.time()
        self.started = time.time()
        self.title = ""
        self.src = "camera"
        self.viewers = 0
        self.total = 0
        self.dms = []          # [{seq, text, t}]，只留最近 60 条
        self.dm_seq = 0
        self.last_dm_at = 0.0
        self.seen = {}         # ip -> 最后取帧时间，用来算"多少人在看"
        self.ws_viewers = []   # WebSocket 观众
        self.vcfg = None       # H.264 SPS/PPS
        self.acfg = None       # AAC AudioSpecificConfig
        self.last_key = None   # 最近一个关键帧，新观众先补这个


    def push(self, jpeg, title=None, src=None):
        with self.cond:
            self.frame = jpeg
            self.version += 1
            self.total += 1
            self.updated = time.time()
            if title:
                self.title = title
            if src in ("camera", "screen"):
                self.src = src
            self.cond.notify_all()

    def mark_push(self, msg=None, title=None, src=None):
        """WS 推流每帧都调用：刷新活跃时间与帧计数，房间才会被判为在线。"""
        with self.cond:
            if msg is not None:
                self.version += 1
            self.total += 1
            self.updated = time.time()
            if title:
                self.title = title
            if src in ("camera", "screen"):
                self.src = src

    def add_ws_viewer(self, h):
        with self.cond:
            self.ws_viewers.append(h)

    def del_ws_viewer(self, h):
        self.cond.acquire()
        try:
            if h in self.ws_viewers:
                self.ws_viewers.remove(h)
        finally:
            self.cond.release()

    def broadcast(self, msg):
        """推给所有 WS 观众；发不出去的顺手清掉。"""
        dead = []
        self.cond.acquire()
        try:
            viewers = list(self.ws_viewers)
        finally:
            self.cond.release()
        for h in viewers:
            q = getattr(h, "ws_q", None)
            if q is None:
                continue
            try:
                q.put_nowait(msg)
            except Exception:
                # 队列满说明这个观众跟不上了，丢最旧的保最新
                try:
                    q.get_nowait()
                    q.put_nowait(msg)
                except Exception:
                    dead.append(h)
        for h in dead:
            self.del_ws_viewer(h)

    def remember(self, msg):
        """缓存视频参数、音频参数和最近关键帧，新观众进来先补这些。"""
        if not msg:
            return
        t = msg[0]
        if t == 0x01:
            self.vcfg = msg
        elif t == 0x02:
            flags = msg[1] if len(msg) > 1 else 0
            if flags & 0x01:
                self.last_key = msg
        elif t == 0x03:
            if len(msg) > 1 and (msg[1] & 0x01):
                self.acfg = msg

    def touch_viewer(self, ip):
        now = time.time()
        with self.cond:
            self.seen[ip] = now
            for k in [k for k, t in self.seen.items() if now - t > 8]:
                self.seen.pop(k, None)
            self.viewers = len(self.seen)

    def wait_frame(self, last, timeout=2.0):
        with self.cond:
            if self.version == last:
                self.cond.wait(timeout)
            return self.version, self.frame

    def info(self):
        with self.cond:
            return {
                "room": self.name,
                "title": self.title or ("房间 " + self.name),
                "src": self.src,
                "viewers": self.viewers,
                "frames": self.total,
                "live": (time.time() - self.updated) < ROOM_TTL,
                "age": int(time.time() - self.started),
            }

    # ---------------- 弹幕 ----------------
    def add_dm(self, text):
        now = time.time()
        with self.cond:
            # 每 1.2 秒最多一条，防止刷屏
            if now - self.last_dm_at < 1.2:
                return None
            self.last_dm_at = now
            self.dm_seq += 1
            item = {"seq": self.dm_seq, "text": text, "t": int(now)}
            self.dms.append(item)
            if len(self.dms) > 60:
                del self.dms[:len(self.dms) - 60]
            return item

    def dms_since(self, since):
        with self.cond:
            if since <= 0:
                # 刚打开页面时只回放最近 15 秒，避免一次性飘出一堆旧弹幕
                cut = time.time() - 15
                items = [d for d in self.dms if d["t"] >= cut][:20]
            else:
                items = [d for d in self.dms if d["seq"] > since][:40]
            return items, self.dm_seq


ROOMS = {}
ROOMS_LOCK = threading.Lock()

# ── 邀请码 / 设备归属 ──
# CODES:  邀请码 -> 首次注册时间（观看端生成后注册，主播端填它才能进）
# DEVS:   邀请码 -> {设备ID: {"name": 设备名, "t": 最后绑定时间}}
CODES = {}
DEVS = {}
DEV_LOCK = threading.Lock()


def get_room(name):
    with ROOMS_LOCK:
        room = ROOMS.get(name)
        if room is None:
            if len(ROOMS) >= MAX_ROOM:
                # 先清掉明显过期的
                now = time.time()
                for k, v in list(ROOMS.items()):
                    if now - v.updated <= ROOM_TTL:
                        continue
                    # 还有人挂在看：先别删，否则观众会永远停在旧对象上黑屏
                    if getattr(v, "ws_viewers", None):
                        v.updated = now
                        continue
                    ROOMS.pop(k, None)
            if len(ROOMS) >= MAX_ROOM:
                return None
            room = Room(name)
            ROOMS[name] = room
        return room


def list_rooms(keyword=""):
    now = time.time()
    kw = (keyword or "").strip().lower()
    out = []
    with ROOMS_LOCK:
        items = list(ROOMS.values())
    for r in items:
        info = r.info()
        if not info["live"]:
            continue
        if kw and kw not in info["room"].lower() and kw not in info["title"].lower():
            continue
        out.append(info)
    out.sort(key=lambda x: (-x["viewers"], -x["frames"]))
    return out


# ----------------------------------------------------------------------
# 页面
# ----------------------------------------------------------------------
SHELL = """<!doctype html><html lang="zh-CN"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1,viewport-fit=cover">
<title>LiveCast 观看</title>
<style>
:root{--bg:#070a12;--card:#101627;--line:#1d2740;--text:#eef1ff;--dim:#8d99b8;
--teal:#2ee6c5;--red:#ff2d55;--blue:#3b82f6}
*{box-sizing:border-box;-webkit-tap-highlight-color:transparent}
html,body{margin:0;height:100%;background:var(--bg);color:var(--text);
font-family:system-ui,-apple-system,'PingFang SC','Noto Sans SC',sans-serif}
body{overflow:hidden}
#app{height:100%;display:flex;flex-direction:column}
header{padding:18px 18px 12px;flex:0 0 auto}
.brand{display:flex;align-items:center;gap:8px;font-size:20px;font-weight:700;letter-spacing:.3px}
.brand i{width:10px;height:10px;border-radius:50%;background:var(--teal);
box-shadow:0 0 12px rgba(46,230,197,.8);display:block}
.sub{margin-top:4px;font-size:12px;color:var(--dim)}
.search{margin-top:14px;display:flex;gap:8px}
.search input{flex:1;min-width:0;padding:13px 14px;border-radius:12px;border:1px solid var(--line);
background:#0c1120;color:var(--text);font-size:14px;outline:none}
.search input:focus{border-color:#2b3a5e}
.search button{padding:0 16px;border:0;border-radius:12px;background:var(--blue);color:#fff;
font-size:14px;font-weight:600}
.list{flex:1;overflow-y:auto;padding:6px 18px 24px}
.grid{display:grid;gap:10px}
@media(min-width:760px){.grid{grid-template-columns:1fr 1fr}}
.card{display:flex;align-items:center;gap:12px;padding:14px;border-radius:14px;
background:var(--card);border:1px solid var(--line)}
.card .ic{width:42px;height:42px;border-radius:12px;display:flex;align-items:center;
justify-content:center;font-size:19px;background:rgba(59,130,246,.14);flex:0 0 auto}
.card .mid{flex:1;min-width:0}
.card .t{font-size:15px;font-weight:600;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.card .m{margin-top:3px;font-size:12px;color:var(--dim);display:flex;gap:8px;flex-wrap:wrap}
.card .dot{width:6px;height:6px;border-radius:50%;background:var(--red);display:inline-block;
vertical-align:1px;margin-right:4px}
.empty{padding:40px 10px;text-align:center;color:var(--dim);font-size:13px;line-height:1.9}
.empty b{display:block;font-size:15px;color:#c9cfe8;margin-bottom:6px}
.player{flex:1;display:none;flex-direction:column;min-height:0}
.player.on{display:flex}
.pbar{display:flex;align-items:center;gap:10px;padding:12px 16px;flex:0 0 auto}
.back{border:0;background:#131a2c;color:var(--text);width:36px;height:36px;border-radius:10px;
font-size:16px}
.ptitle{font-size:14px;font-weight:600;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.pmeta{margin-left:auto;font-size:12px;color:var(--dim);white-space:nowrap}
.stage{flex:1;position:relative;background:#000;display:flex;align-items:center;
justify-content:center;overflow:hidden;min-height:0}
#v{max-width:100%;max-height:100%;display:block;transition:opacity .25s}
#cv{width:100%;height:100%;object-fit:contain}
.loading{position:absolute;inset:0;display:flex;align-items:center;justify-content:center;
font-size:13px;color:var(--dim);background:#000}
.loading.hide{display:none}
.mini{position:absolute;right:12px;bottom:12px;padding:7px 13px;border-radius:999px;border:0;
background:rgba(255,255,255,.14);color:#fff;font-size:12px;backdrop-filter:blur(6px)}
.ptip{padding:10px 16px;font-size:12px;color:var(--dim);text-align:center;flex:0 0 auto}
.dm{position:absolute;inset:0;overflow:hidden;pointer-events:none}
.dm span{position:absolute;white-space:nowrap;font-size:15px;font-weight:600;color:#fff;
text-shadow:0 1px 5px rgba(0,0,0,.95),0 0 2px rgba(0,0,0,.9);animation-name:fly;
animation-timing-function:linear;animation-fill-mode:forwards;will-change:transform}
@keyframes fly{from{transform:translateX(0)}to{transform:translateX(-120vw)}}
.dbar{display:flex;gap:8px;padding:8px 16px 4px;flex:0 0 auto}
.dbar input{flex:1;min-width:0;padding:11px 13px;border-radius:11px;border:1px solid var(--line);
background:#0c1120;color:var(--text);font-size:13px;outline:none}
.dbar input:focus{border-color:#2b3a5e}
.dbar button{padding:0 16px;border:0;border-radius:11px;background:#1f2b46;color:#dfe6ff;
font-size:13px;font-weight:600}
.foot{padding:0 18px 18px;font-size:11px;color:#5d6885;text-align:center}
</style></head><body><div id="app">
<header id="head">
  <div class="brand"><i></i>LiveCast</div>
  <div class="sub">正在直播的房间，点一个就能看</div>
  <div class="search">
    <input id="q" placeholder="搜索房间名或房间号" autocomplete="off">
    <button id="go">刷新</button>
  </div>
</header>
<div class="list" id="list"><div class="grid" id="grid"></div></div>
<div class="player" id="player">
  <div class="pbar">
    <button class="back" id="back">‹</button>
    <div class="ptitle" id="ptitle">房间</div>
    <div class="pmeta" id="pmeta"></div>
  </div>
  <div class="stage" id="stage">
    <img id="v" alt="live" style="display:none">
    <canvas id="cv" style="max-width:100%;max-height:100%;display:block;background:#000"></canvas>
    <div class="dm" id="dm"></div>
    <div class="loading" id="ld">正在连接主播…</div>
    <button class="mini" id="fs">全屏</button>
  </div>
  <div class="dbar"><input id="dtxt" placeholder="发条弹幕…" maxlength="40"><button id="dsend">发送</button></div>
  <div class="ptip" id="ptip"></div>
</div>
</div>
<script>
var grid=document.getElementById('grid'),listEl=document.getElementById('list'),
    head=document.getElementById('head'),player=document.getElementById('player'),
    v=document.getElementById('v'),ld=document.getElementById('ld'),stage=document.getElementById('stage'),
    ptitle=document.getElementById('ptitle'),pmeta=document.getElementById('pmeta'),ptip=document.getElementById('ptip'),
    q=document.getElementById('q');
var rooms=[],timer=null,room='',retry=0,last=-1,stall=0,tick=null,pumpToken=0,frameLoaded=0;
var cv=document.getElementById('cv'),ctx=cv.getContext('2d');
var dmBox=document.getElementById('dm'),dtxt=document.getElementById('dtxt'),
    dsend=document.getElementById('dsend'),dmLast=0,dmTimer=null,dmReady=0;

function fly(text){
  if(!dmBox)return;
  var s=document.createElement('span');
  s.textContent=text;
  dmBox.appendChild(s);
  var w=dmBox.clientWidth||300,h=dmBox.clientHeight||200;
  var top=Math.random()*Math.max(20,h-46);
  s.style.top=Math.max(8,Math.round(top))+'px';
  s.style.left=w+'px';
  var dur=Math.max(5,5.5+String(text).length*0.16);
  s.style.animationDuration=dur+'s';
  setTimeout(function(){if(s.parentNode)s.parentNode.removeChild(s)},(dur+0.6)*1000);
}
function pollDm(){
  if(!room)return;
  fetch('/danmaku/'+encodeURIComponent(room)+'?since='+dmLast,{cache:'no-store'})
    .then(function(r){return r.json()}).then(function(j){
      (j.items||[]).forEach(function(it){dmLast=Math.max(dmLast,it.seq);fly(it.text)});
      if(j.last>dmLast)dmLast=j.last;
    }).catch(function(){});
}
function sendDm(){
  var t=(dtxt&&dtxt.value||'').trim();
  if(!t||!room)return;
  dtxt.value='';
  fetch('/danmaku/'+encodeURIComponent(room),{method:'POST',
    headers:{'Content-Type':'text/plain;charset=UTF-8'},body:t})
    .then(function(){setTimeout(pollDm,150)})
    .catch(function(){ptip.textContent='弹幕没发出去，检查网络'});
}
if(dsend)dsend.onclick=sendDm;
if(dtxt)dtxt.addEventListener('keydown',function(e){
  if(e.key==='Enter'){e.preventDefault();sendDm()}
});

function esc(s){return String(s).replace(/[&<>"]/g,function(c){return {'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]})}
function ago(s){if(s<60)return s+' 秒';if(s<3600)return Math.floor(s/60)+' 分';return Math.floor(s/3600)+' 小时'}

function render(){
  if(!rooms.length){
    grid.innerHTML='<div class="empty"><b>还没有人在直播</b>让主播在 App 里点开播，这里几秒后就会刷出来</div>';
    return;
  }
  grid.innerHTML=rooms.map(function(r){
    return '<div class="card" data-room="'+esc(r.room)+'">'+
      '<div class="ic">'+(r.src==='screen'?'🖥':'📷')+'</div>'+
      '<div class="mid"><div class="t">'+esc(r.title)+'</div>'+
      '<div class="m"><span><span class="dot"></span>'+r.viewers+' 人在看</span>'+
      '<span>房间 '+esc(r.room)+'</span><span>已播 '+ago(r.age)+'</span></div></div>'+
      '<div style="color:#5d6885">›</div></div>';
  }).join('');
  Array.prototype.forEach.call(grid.querySelectorAll('.card'),function(el){
    el.onclick=function(){openRoom(el.getAttribute('data-room'))};
  });
}

function load(){
  var kw=q.value.trim();
  fetch('/rooms?q='+encodeURIComponent(kw),{cache:'no-store'})
    .then(function(r){return r.json()}).then(function(j){rooms=j.rooms||[];render()})
    .catch(function(){});
}

function findRoom(r){for(var i=0;i<rooms.length;i++){if(rooms[i].room===r)return rooms[i]}return null}
function applyTitle(r){
  var info=findRoom(r);
  if(info){ptitle.textContent=info.title;ptip.textContent=info.title+' · 房间 '+r;return}
  fetch('/rooms?q='+encodeURIComponent(r),{cache:'no-store'}).then(function(x){return x.json()}).then(function(j){
    var one=(j.rooms||[]).filter(function(x){return x.room===r})[0];
    if(one){ptitle.textContent=one.title;ptip.textContent=one.title+' · 房间 '+r}
  }).catch(function(){});
}
function openRoom(r){
  room=r;retry=0;last=-1;stall=0;dmLast=0;dmReady=0;
  if(dmBox)dmBox.innerHTML='';
  if(dmTimer)clearInterval(dmTimer);
  dmTimer=setInterval(pollDm,1500);setTimeout(pollDm,400);
  head.style.display='none';listEl.style.display='none';player.className='player on';
  ptitle.textContent='房间 '+r; pmeta.textContent=''; ptip.textContent='房间 '+r;
  applyTitle(r);
  pumpToken++; startPump(); ld.className='loading'; ld.textContent='正在连接主播…';
  if(timer)clearInterval(timer);
  timer=setInterval(function(){
    fetch('/health?room='+encodeURIComponent(room),{cache:'no-store'}).then(function(x){return x.json()})
      .then(function(j){
        pmeta.textContent=j.viewers+' 人在看';
        if(frameLoaded>0&&ld.className.indexOf('hide')<0){ld.className='loading hide'}
        if(j.v!==last){last=j.v;stall=0}
        else{
          if(j.v===0){stall=0;showMsg('主播还没把画面推上来…')}
          else{stall++;if(stall>=4){stall=0;reconnect('主播暂时没画面（可能锁屏或切后台了），正在等待…')}}
        }
      }).catch(function(){reconnect('网络不稳定，正在重连…')});
  },2500);
  if(location.hash!=='#'+r)history.replaceState(null,'','#/'+r);
}
function startPump(){
  var my=++pumpToken;
  (function step(){
    if(my!==pumpToken||!room) return;
    fetch('/frame/'+room+'?t='+Date.now(),{cache:'no-store'}).then(function(r){
      if(r.status!==200) throw new Error('no frame');
      return r.blob();
    }).then(function(bl){
      return createImageBitmap(bl);
    }).then(function(bm){
      if(my!==pumpToken) return;
      if(cv.width!==bm.width||cv.height!==bm.height){cv.width=bm.width;cv.height=bm.height}
      ctx.drawImage(bm,0,0);
      if(bm.close)bm.close();
      frameLoaded++;
      if(ld.className.indexOf('hide')<0){ld.className='loading hide'}
      stall=0;retry=0;
      setTimeout(step,110);
    }).catch(function(e){
      if(my!==pumpToken) return;
      if(frameLoaded===0){ld.className='loading';ld.textContent='正在连接主播…'}
      setTimeout(step,500);
    });
  })();
}
function reconnect(msg){ld.className='loading';ld.textContent=msg;startPump()}
function showMsg(m){ld.className='loading';ld.textContent=m}

function closeRoom(){
  room='';pumpToken++;if(timer)clearInterval(timer);if(dmTimer)clearInterval(dmTimer);
  if(dmBox)dmBox.innerHTML='';dmLast=0;dmReady=0;
  player.className='player';head.style.display='';listEl.style.display='';
  v.removeAttribute('src');history.replaceState(null,'','#/');
  load();
}
document.getElementById('back').onclick=closeRoom;
document.getElementById('go').onclick=load;
q.addEventListener('input',function(){clearTimeout(q._t);q._t=setTimeout(load,250)});
q.addEventListener('keydown',function(e){if(e.key==='Enter')load()});
function fs(){var d=document.documentElement;
  if(document.fullscreenElement){document.exitFullscreen&&document.exitFullscreen()}
  else{d.requestFullscreen&&d.requestFullscreen()}}
document.getElementById('fs').onclick=function(e){e.stopPropagation();fs()};
stage.onclick=fs;

var m=location.hash.match(/^#\\/?(.+)$/);
var fromPath=location.pathname.match(/^\\/w\\/([^\\/]+)\\/?$/);
var bootRoom=(m&&m[1]&&m[1]!=='/')?m[1]:(fromPath?fromPath[1]:'');
if(bootRoom){openRoom(decodeURIComponent(bootRoom).toUpperCase())}else{load();setInterval(load,4000)}
</script></body></html>"""


# ---------------- WebRTC 信令房间 ----------------
# 只转发 JSON，不碰媒体流：主播和观众自己用 STUN 打洞直连。
RELAY_VERSION = "v13-live-frame"
SHOTS = {}
SHOT_LOCK = threading.Lock()
SIG_ROOMS = {}
SIG_LOCK = threading.Lock()


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "LiveCastRelay"

    def log_message(self, fmt, *args):
        pass

    def send_body(self, code, body, ctype="text/html; charset=utf-8", extra=None):
        if isinstance(body, str):
            body = body.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("Access-Control-Allow-Origin", "*")
        if extra:
            for k, v in extra.items():
                self.send_header(k, v)
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def do_GET(self):
        u = urlparse(self.path)
        path = u.path
        qs = parse_qs(u.query)

        def q1(k, default=""):
            v = qs.get(k)
            return v[0] if v else default

        if path in ("/", "/index.html", "/watch"):
            self.send_body(200, SHELL)
            return

        if path == "/code/check":
            import json
            c = (q1("code") or "").strip().upper()
            okfmt = len(c) == 6 and c.isalnum()
            with DEV_LOCK:
                known = c in CODES
            self.send_body(200, json.dumps({"ok": True, "valid": okfmt, "known": known},
                                           ensure_ascii=False), "application/json; charset=utf-8")
            return

        if path == "/devices":
            import json
            code = (q1("code") or "").strip().upper()
            devs = []
            if len(code) == 6 and code.isalnum():
                with DEV_LOCK:
                    names = dict(DEVS.get(code, {}))
                with ROOMS_LOCK:
                    items = dict(ROOMS)
                used = set()
                # 先按绑定表里登记的真实房间名查（不管房间叫什么都能对上）
                for did, v in sorted(names.items()):
                    rn = (v.get("room") or "").strip().upper()
                    if not rn:
                        rn = code + "-" + did
                    used.add(rn)
                    r = items.get(rn)
                    info = r.info() if r is not None else None
                    devs.append({"id": did, "name": v.get("name", did), "room": rn,
                                 "online": bool(info and info.get("live")),
                                 "viewers": (info or {}).get("viewers", 0),
                                 "frames": (info or {}).get("frames", 0),
                                 "src": (info or {}).get("src", ""),
                                 "title": (info or {}).get("title", "")})
                # 再补上没登记过、但房间名符合 CODE-xxx 的（主播端刚开播还没上报）
                for rn, r in items.items():
                    if not rn.startswith(code + "-") or rn in used:
                        continue
                    info = r.info()
                    the_id = rn[len(code) + 1:]
                    devs.append({"id": the_id, "name": names.get(the_id, {}).get("name", the_id),
                                 "room": rn, "online": bool(info.get("live")),
                                 "viewers": info.get("viewers", 0), "frames": info.get("frames", 0),
                                 "src": info.get("src", "screen"), "title": info.get("title", "")})
            devs.sort(key=lambda d: (0 if d["online"] else 1, d["name"]))
            self.send_body(200, json.dumps({"ok": True, "code": code, "devs": devs},
                                           ensure_ascii=False), "application/json; charset=utf-8")
            return

        if path == "/room/del":
            name = (q1("name") or "").strip().upper()
            gone = False
            if name:
                with ROOMS_LOCK:
                    gone = ROOMS.pop(name, None) is not None
            self.send_body(200, json.dumps({"ok": gone, "room": name}),
                           "application/json; charset=utf-8")
            return

        if path == "/rooms":
            data = list_rooms(q1("q"))
            import json
            self.send_body(200, json.dumps({"rooms": data}, ensure_ascii=False),
                           "application/json; charset=utf-8")
            return

        if path == "/health":
            name = q1("room")
            room = None
            with ROOMS_LOCK:
                room = ROOMS.get(name) if name else None
            import json
            payload = {"ok": True, "ver": RELAY_VERSION, "rooms": len(ROOMS), "v": room.version if room else 0,
                       "viewers": room.viewers if room else 0}
            self.send_body(200, json.dumps(payload), "application/json; charset=utf-8")
            return

        if path.startswith("/w/"):
            self.send_body(200, SHELL)
            return

        if path.startswith("/ws/push/"):
            self.ws_push(unquote(path[9:]).strip().upper(), q1("title"), q1("src"))
            return

        if path.startswith("/ws/look/"):
            self.ws_look(unquote(path[9:]).strip().upper())
            return

        if path.startswith("/sig/"):
            name = unquote(path[5:]).strip().upper()
            with SIG_LOCK:
                r = SIG_ROOMS.get(name)
                pub = bool(r and r.get("pub") is not None)
                subs = len(r["subs"]) if r else 0
            import json
            self.send_body(200, json.dumps({"room": name, "pub": pub, "subs": subs}),
                           "application/json; charset=utf-8",
                           {"Cache-Control": "no-store"})
            return

        if path.startswith("/ws/ctl/"):
            # 远程控制：dev = 被控端（观看端），ctl = 控制端（主播端）
            rr = (q1("role") or "dev").lower()
            self.sig_peer(unquote(path[8:]).strip().upper(),
                          "pub" if rr == "dev" else "sub", q1("id") or "0")
            return

        if path.startswith("/shot/"):
            name = unquote(path[6:]).strip().upper()
            with SHOT_LOCK:
                it = SHOTS.get(name)
            if not it:
                self.send_body(204, b"", "image/jpeg")
                return
            body, w, h, ts = it
            self.send_body(200, body, "image/jpeg",
                           {"Cache-Control": "no-store, no-cache",
                            "X-W": str(w), "X-H": str(h), "X-TS": str(int(ts))})
            return

        if path.startswith("/ws/sign/"):
            self.sig_peer(unquote(path[9:]).strip().upper(),
                          (q1("role") or "pub").lower(), q1("id") or "0")
            return

        if path.startswith("/frame/"):
            name = unquote(path[7:]).strip().upper()
            room = None
            with ROOMS_LOCK:
                room = ROOMS.get(name)
            if room is None or room.frame is None:
                self.send_body(204, b"", "image/jpeg")
                return
            ip = self.client_address[0] if self.client_address else "?"
            room.touch_viewer(ip)
            self.send_body(200, room.frame, "image/jpeg",
                           {"Pragma": "no-cache", "X-Room-Version": str(room.version)})
            return

        if path.startswith("/stream/"):
            self.stream(unquote(path[8:]).strip().upper())
            return

        if path.startswith("/danmaku/"):
            import json
            name = unquote(path[9:]).strip().upper()
            room = get_room(name)
            try:
                since = int(q1("since", "0"))
            except ValueError:
                since = 0
            items, last = room.dms_since(since)
            self.send_body(200, json.dumps({"items": items, "last": last}, ensure_ascii=False),
                           "application/json; charset=utf-8")
            return

        self.send_body(404, "404 Not Found")

    def stream(self, room_name):
        room = get_room(room_name)
        if room is None:
            self.send_body(503, "busy")
            return
        with room.cond:
            room.viewers += 1
        self.send_response(200)
        self.send_header("Content-Type", "multipart/x-mixed-replace; boundary=frame")
        self.send_header("Cache-Control", "no-cache, no-store, must-revalidate")
        self.send_header("Pragma", "no-cache")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.end_headers()
        self.close_connection = True
        last = -1
        idle = time.time()
        try:
            while True:
                version, frame = room.wait_frame(last, 2.0)
                if frame is not None and version != last:
                    head = ("--frame\r\nContent-Type: image/jpeg\r\nContent-Length: %d\r\n\r\n"
                            % len(frame)).encode("ascii")
                    self.wfile.write(head)
                    self.wfile.write(frame)
                    self.wfile.write(b"\r\n")
                    self.wfile.flush()
                    last = version
                    idle = time.time()
                elif time.time() - idle > (8 if last < 0 else ROOM_TTL):
                    # 一直没帧就别死等，否则重连会堆出一堆“观众”
                    break
        except Exception:
            pass
        finally:
            with room.cond:
                room.viewers = max(0, room.viewers - 1)
            try:
                self.wfile.close()
            except Exception:
                pass

    def post_danmaku(self, u, path):
        import json
        name = unquote(path[9:]).strip().upper()
        if not name:
            self.send_body(400, "no room")
            return
        try:
            length = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            length = 0
        if length <= 0 or length > 4096:
            self.send_body(413, "bad size")
            return
        raw = self.rfile.read(length)
        try:
            text = raw.decode("utf-8", "ignore").strip()
        except Exception:
            text = ""
        text = "".join(ch for ch in text if ch >= " ")[:80]
        if not text:
            self.send_body(400, "empty")
            return
        room = get_room(name)
        item = room.add_dm(text)
        if item is None:
            self.send_body(429, json.dumps({"ok": False, "error": "too fast"}),
                           "application/json; charset=utf-8")
            return
        self.send_body(200, json.dumps({"ok": True, "seq": item["seq"]}),
                       "application/json; charset=utf-8")

    # ---------------- WebSocket ----------------
    def ws_handshake(self):
        key = self.headers.get("Sec-WebSocket-Key", "")
        if not key:
            return False
        self.send_response(101, "Switching Protocols")
        self.send_header("Upgrade", "websocket")
        self.send_header("Connection", "Upgrade")
        self.send_header("Sec-WebSocket-Accept", ws_accept(key))
        self.end_headers()
        try:
            self.wfile.flush()
        except Exception:
            pass
        self.close_connection = True
        return True

    def sig_peer(self, room, role, cid):
        """WebRTC 信令：pub 一份，sub 多份，消息带 to/from 定向转发。"""
        if not self.ws_handshake():
            return
        if not hasattr(self, "wlock"):
            self.wlock = threading.Lock()
        with SIG_LOCK:
            r = SIG_ROOMS.get(room)
            if r is None:
                r = {"pub": None, "subs": {}}
                SIG_ROOMS[room] = r
            if role == "pub":
                r["pub"] = self
            else:
                r["subs"][cid] = self
        peers = r

        def send_to(h, obj):
            if h is None:
                return
            try:
                h.ws_send_raw(json.dumps(obj, ensure_ascii=False).encode("utf-8"), 1)
            except Exception:
                pass

        if role == "sub":
            send_to(peers.get("pub"), {"t": "join", "from": cid})
        else:
            for sid in list(peers["subs"].keys()):
                send_to(self, {"t": "join", "from": sid})

        try:
            self.connection.settimeout(40)
        except Exception:
            pass
        try:
            while True:
                try:
                    op, data = ws_read_frame_conn(self.connection)
                except socket.timeout:
                    try:
                        self.ws_send_raw(b"", 9)
                    except Exception:
                        break
                    continue
                except Exception:
                    break
                if op is None or op == 8:
                    break
                if op == 9:
                    try:
                        self.ws_send_raw(data, 10)
                    except Exception:
                        break
                    continue
                if op not in (1, 2):
                    continue
                try:
                    msg = json.loads(data.decode("utf-8", "ignore"))
                except Exception:
                    continue
                msg["from"] = cid
                to = msg.get("to")
                if to is not None:
                    msg.pop("to", None)
                if role == "sub":
                    pub = peers.get("pub")
                    if pub is None:
                        # 控制端发了指令但被控端没上线：明确回执（心跳不提示，免得刷屏）
                        if msg.get("t") != "ping":
                            send_to(self, {"t": "err",
                                           "s": "主播端没在线（确认那台 App 在跑、无障碍已开）"})
                    else:
                        send_to(pub, msg)
                elif to is not None:
                    send_to(peers["subs"].get(to), msg)
        except Exception:
            pass
        finally:
            with SIG_LOCK:
                r2 = SIG_ROOMS.get(room)
                if r2 is not None:
                    if role == "pub" and r2.get("pub") is self:
                        r2["pub"] = None
                    elif role == "sub":
                        r2["subs"].pop(cid, None)
                    if r2.get("pub") is None and not r2.get("subs"):
                        SIG_ROOMS.pop(room, None)
            if role == "pub":
                for h in list(peers.get("subs", {}).values()):
                    send_to(h, {"t": "bye"})

    def ws_send_raw(self, data, opcode=2):
        n = len(data)
        head = bytearray([0x80 | opcode])
        if n < 126:
            head.append(n)
        elif n < 65536:
            head.append(126)
            head += struct.pack(">H", n)
        else:
            head.append(127)
            head += struct.pack(">Q", n)
        lock = getattr(self, "wlock", None)
        if lock is None:
            lock = threading.Lock()
            self.wlock = lock
        with lock:
            self.wfile.write(bytes(head) + data)
            self.wfile.flush()

    def ws_sender(self):
        """观众连接单独的发送线程：主播线程只管往队列塞，不会被慢观众拖住。"""
        q = self.ws_q
        while True:
            msg = q.get()
            if msg is None:
                break
            try:
                self.ws_send_raw(msg)
            except Exception:
                break
        try:
            self.connection.close()
        except Exception:
            pass

    def ws_push(self, name, title=None, src=None):
        """主播推流：一条常连接，视频/音频帧持续上传。"""
        if not self.ws_handshake():
            return
        room = get_room(name)
        if room is None:
            try:
                self.ws_send_raw(b"busy", 1)
                self.connection.close()
            except Exception:
                pass
            return
        if title or src:
            with room.cond:
                if title:
                    room.title = title
                if src in ("camera", "screen"):
                    room.src = src
        try:
            self.connection.settimeout(45)
        except Exception:
            pass
        total = 0
        idle = 0
        last_at = time.time()
        try:
            while True:
                try:
                    op, data = ws_read_frame_conn(self.connection)
                except socket.timeout:
                    # 主播端可能因为锁屏/切后台短暂停采，别急着断，发 ping 探活
                    idle += 1
                    if idle >= 4:
                        break
                    try:
                        self.ws_send_raw(b"", 9)
                    except Exception:
                        break
                    continue
                idle = 0
                if op is None or op == 8:
                    break
                if op == 9:                     # ping -> pong
                    try:
                        self.ws_send_raw(data, 10)
                    except Exception:
                        break
                    continue
                if op != 2 or len(data) < 2:
                    continue
                room.mark_push(data)
                room.remember(data)
                room.broadcast(data)
                total += 1
                last_at = time.time()
        except Exception as e:
            print("ws_push end:", repr(e), "frames=", total, flush=True)
        finally:
            print("ws_push closed after", total, "frames, idle=", idle, flush=True)
            try:
                self.connection.close()
            except Exception:
                pass

    def ws_look(self, name):
        """观众：握手后先补参数+关键帧，再持续收帧。"""
        if not self.ws_handshake():
            return
        room = get_room(name)
        if room is None:
            try:
                self.ws_send_raw(b"busy", 1)
                self.connection.close()
            except Exception:
                pass
            return
        ip = self.client_address[0] if self.client_address else "?"
        self.ws_q = queue.Queue(maxsize=16)
        room.add_ws_viewer(self)
        room.touch_viewer(ip)
        try:
            self.connection.settimeout(300)
        except Exception:
            pass
        sender = threading.Thread(target=self.ws_sender, daemon=True)
        sender.start()
        print("ws_look start", name, "vcfg", bool(room.vcfg), "key", bool(room.last_key), flush=True)
        try:
            for m in (room.vcfg, room.acfg, room.last_key):
                if m:
                    try:
                        self.ws_q.put_nowait(m)
                    except Exception:
                        pass
            while True:
                # 必须用 conn 版本：rfile 在握手后可能立刻返回 EOF，会把观众误踢
                op, data = ws_read_frame_conn(self.connection)
                if op is None or op == 8:
                    break
                if op == 9:
                    try:
                        self.ws_send_raw(data, 10)
                    except Exception:
                        break
                room.touch_viewer(ip)
        except Exception:
            pass
        finally:
            room.del_ws_viewer(self)
            try:
                self.ws_q.put_nowait(None)
            except Exception:
                pass
            try:
                self.connection.close()
            except Exception:
                pass

    def ingest(self, u, path):
        """
        常连接推流：客户端 POST /ingest/房间号，chunked 上传，
        每帧前面放 4 字节大端长度。一次连接一直推，省掉每帧的往返延迟。
        """
        name = unquote(path[8:]).strip().upper()
        if not name:
            self.send_body(400, "no room")
            return
        room = get_room(name)
        if room is None:
            self.send_body(503, "busy")
            return
        qs = parse_qs(u.query)
        title = None
        if qs.get("title"):
            try:
                title = unquote(qs["title"][0])[:40]
            except Exception:
                title = None
        src = qs.get("src", [""])[0]

        self.send_response(200)
        self.send_header("Content-Length", "0")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.end_headers()
        try:
            self.wfile.flush()
        except Exception:
            return
        try:
            self.connection.settimeout(30)
        except Exception:
            pass

        buf = b""
        try:
            while True:
                line = self.rfile.readline(64)
                if not line:
                    break
                line = line.strip()
                if b";" in line:
                    line = line.split(b";")[0]
                if not line:
                    continue
                try:
                    size = int(line, 16)
                except ValueError:
                    break
                if size == 0:
                    try:
                        self.rfile.read(2)
                    except Exception:
                        pass
                    break
                chunk = self.rfile.read(size)
                if not chunk:
                    break
                # chunk 数据后面固定跟一个 CRLF，必须按字节读，不能 readline
                try:
                    self.rfile.read(2)
                except Exception:
                    pass
                buf += chunk
                while len(buf) >= 4:
                    n = int.from_bytes(buf[:4], "big")
                    if n <= 0 or n > MAX_BODY:
                        buf = b""
                        break
                    if len(buf) < 4 + n:
                        break
                    room.push(buf[4:4 + n], title, src)
                    buf = buf[4 + n:]
        except Exception:
            pass
        finally:
            with room.cond:
                room.updated = room.updated  # 保留最后时间
            try:
                self.close_connection = True
            except Exception:
                pass

    def do_POST(self):
        u = urlparse(self.path)
        path = u.path
        if path in ("/code/new", "/code/bind", "/code/unbind"):
            import json
            try:
                n = int(self.headers.get("Content-Length") or 0)
            except ValueError:
                n = 0
            raw = self.rfile.read(n) if 0 < n < 65536 else b""
            try:
                obj = json.loads(raw.decode("utf-8", "ignore") or "{}")
            except ValueError:
                obj = {}
            code = str(obj.get("code") or "").strip().upper()
            if not (len(code) == 6 and code.isalnum()):
                self.send_body(400, json.dumps({"ok": False, "s": "邀请码要 6 位字母或数字"},
                                               ensure_ascii=False), "application/json; charset=utf-8")
                return
            with DEV_LOCK:
                if path == "/code/new":
                    if code not in CODES:
                        CODES[code] = time.time()
                    msg = {"ok": True, "code": code}
                else:
                    did = (str(obj.get("id") or "").strip().upper() or "D1")[:12]
                    m = DEVS.setdefault(code, {})
                    if path == "/code/bind":
                        m[did] = {"name": str(obj.get("name") or did)[:20],
                                  "room": str(obj.get("room") or "").strip().upper()[:40],
                                  "t": time.time()}
                        msg = {"ok": True, "code": code, "id": did}
                    else:
                        m.pop(did, None)
                        msg = {"ok": True, "code": code, "id": did}
            self.send_body(200, json.dumps(msg, ensure_ascii=False), "application/json; charset=utf-8")
            return

        if path.startswith("/danmaku/"):
            self.post_danmaku(u, path)
            return
        if path.startswith("/shot/"):
            name = unquote(path[6:]).strip().upper()
            try:
                length = int(self.headers.get("Content-Length") or 0)
            except ValueError:
                length = 0
            if length <= 0 or length > 6 * 1024 * 1024:
                self.send_body(413, "bad size")
                return
            data = self.rfile.read(length)
            try:
                w = int(self.headers.get("X-W") or 0)
                h = int(self.headers.get("X-H") or 0)
            except ValueError:
                w = h = 0
            with SHOT_LOCK:
                SHOTS[name] = (data, w, h, time.time())
            self.send_body(200, b"ok", "text/plain")
            return

        if path.startswith("/ingest/"):
            self.ingest(u, path)
            return
        if not path.startswith("/push/"):
            self.send_body(404, "404")
            return
        room_name = unquote(path[6:]).strip().upper()
        if not room_name:
            self.send_body(400, "no room")
            return
        try:
            length = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            length = 0
        if length <= 0 or length > MAX_BODY:
            self.send_body(413, "bad size")
            return
        data = self.rfile.read(length)
        room = get_room(room_name)
        if room is None:
            self.send_body(503, "busy")
            return
        qs = parse_qs(u.query)
        title = None
        if qs.get("title"):
            try:
                title = unquote(qs["title"][0])[:40]
            except Exception:
                title = None
        src = qs.get("src", [""])[0]
        room.push(data, title, src)
        self.send_body(204, b"", "text/plain")

    def do_OPTIONS(self):
        self.send_response(204)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "POST, GET, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")
        self.send_header("Content-Length", "0")
        self.end_headers()


def main():
    port = int(os.environ.get("PORT", "8000"))
    httpd = ThreadingHTTPServer(("0.0.0.0", port), Handler)
    httpd.daemon_threads = True
    print("LiveCast relay listening on 0.0.0.0:%d" % port, flush=True)
    httpd.serve_forever()


if __name__ == "__main__":
    main()