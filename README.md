# LiveCast 公网中转（relay.py）

零依赖，只用 Python 标准库。作用是给 App 一个「公网集合点」：
主播手机把画面 POST 过来，观众用浏览器在任何网络（4G / 别家 WiFi）打开观看页。

```
POST /push/<房间号>    主播推一帧 JPEG
GET  /stream/<房间号>   MJPEG 实时流（网页里的 <img> 直接吃）
GET  /w/<房间号>       观看页
GET  /                  首页（输入房间号）
GET  /health           健康检查
```

## 一、部署到 Render（免费，手机浏览器就能操作）

准备：GitHub 账号 + Render 账号（都用手机浏览器注册，免费）。

1. **上传代码到 GitHub**
   手机打开 github.com → New repository → 名字随便（如 `livecast-relay`）→ Public → Create。
   在仓库页点 **Add file → Upload files**，把本目录的 `relay.py` 和 `requirements.txt` 一起传上去 → Commit changes。

2. **在 Render 建服务**
   手机打开 render.com → 用 GitHub 登录 → **New + → Web Service** → 选刚才那个仓库。
   - Language：Python 3
   - Build Command：`pip install -r requirements.txt`
   - Start Command：`python3 relay.py`
   - Instance Type：**Free**
   点 Create Web Service，等 1~2 分钟变成 Live。

3. **拿到公网地址**，形如 `https://livecast-relay-xxxx.onrender.com`。
   把它填进 App 的「中转地址」，房间号用 App 里自动生成的那个。

4. **观众看**：浏览器打开 `https://你的地址/`，列表里点一个就能看；
   也可以直接分享 `https://你的地址/w/房间号`（如 `.../w/AB3K9Z`）给对方。

## 二、免费实例的两个坑（提前知道就不慌）

- **会休眠**：15 分钟没有请求就睡，下一次访问要等 30~60 秒冷启动。主播开播前先自己打开一次观看页唤醒它。
- **带宽有限**：免费档够一个人看 480p 左右的 MJPEG，人多或画质调高会卡。想稳就加钱或换主机。

## 三、一键部署脚本（可选）

不想手动点，设置两个 key 后跑：

```bash
export GH_TOKEN=ghp_xxx
export RENDER_API_KEY=rnd_xxx
python3 deploy/deploy.py
```

它会自动建 GitHub 公开仓库、上传代码、在 Render 建 Free 服务并打印地址。

## 四、换别的主机

任何能跑 Python 的主机都行（Railway / Koyeb / 自己的云服务器 / 群晖）：

```bash
PORT=8000 python3 relay.py     # 端口用环境变量 PORT 指定，不写默认 8000
```

反向代理到 443 并开 HTTPS 后，App 里填 `https://你的域名` 即可。

## 五、本地先试

```bash
python3 relay.py                     # 默认 8000
# 另开一个终端推一帧测试
curl -X POST --data-binary @test.jpg "http://127.0.0.1:8000/push/AB3K9Z?title=测试&src=camera"
# 浏览器打开 http://127.0.0.1:8000/ 就能在列表里看到
```

## 六、参数

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `PORT` | 8000 | 监听端口 |
| `ROOM_TTL` | 90 | 房间多少秒没收到帧算下线（代码常量） |
| `MAX_ROOM` | 200 | 同时存在的房间上限（防止被刷） |

房间号就是密码：6 位随机码，别人猜不到就能看。想更安全，把房间号换成长一点的字符串即可。