# Bridge Hermes Plugin

iLink Bridge 的 Hermes Agent 平台适配器插件。

## 功能

- 通过 WebSocket 连接到 iLink Bridge
- 接收来自微信的消息并转发给 Hermes Agent
- 将 Hermes Agent 的响应发送回微信
- 支持文件和图片传输
- 自动重连机制

## 架构

```
微信用户 ←→ iLink Bridge ←→ Hermes Agent (本插件)
```

## 安装

将插件目录复制到 Hermes 的插件目录：

```bash
cp -r bridge-hermes-plugin ~/.hermes/plugins/bridge
```

## 配置

### 方式 1: 环境变量

```bash
export BRIDGE_TOKEN="your-app-secret"
export BRIDGE_WS_URL="ws://your-bridge-host:8765/ws/downstream"
export BRIDGE_APP_ID="hermes_a30"
```

### 方式 2: config.yaml

在 Hermes 的 `config.yaml` 中添加：

```yaml
platforms:
  bridge:
    enabled: true
    token: "your-app-secret"
    extra:
      ws_url: "ws://your-bridge-host:8765/ws/downstream"
      app_id: "hermes_a30"
```

### 方式 3: 启用插件

在 `config.yaml` 的 `plugins.enabled` 列表中添加 `bridge`：

```yaml
plugins:
  enabled:
    - bridge
```

## 环境变量

| 变量 | 必需 | 说明 |
|------|------|------|
| `BRIDGE_TOKEN` | 是 | iLink Bridge App Secret |
| `BRIDGE_WS_URL` | 否 | WebSocket 地址 (默认: ws://localhost:8765/ws/downstream) |
| `BRIDGE_APP_ID` | 否 | App ID (默认: hermes_k30) |
| `BRIDGE_ALLOW_ALL_USERS` | 否 | 允许所有用户 (true/false) |
| `BRIDGE_HOME_CHANNEL` | 否 | 默认通知 Chat ID |

## Bridge 配置

在 iLink Bridge 的 `config.yaml` 中需要配置对应的 downstream：

```yaml
plugins:
  hermes_k30:
    mode: "downstream"
    type: "hermes"
    name: "Hermes Agent @ a30"
    enabled: true
    app_secret: "xxxxxxxx"
    app_version: 1
    alias: "ha30"
```

## 使用

### 启动 Hermes

```bash
hermes gateway run
```

### 在微信中使用

```
@ha30 你好，请帮我查一下天气
```

或者直接发送消息到默认下游（如果配置了）。

## 消息流程

1. 用户在微信发送消息
2. iLink Bridge 接收消息
3. Bridge 通过 WebSocket 转发给本插件
4. 插件将消息转换为 Hermes MessageEvent
5. Hermes Agent 处理消息
6. 响应通过 WebSocket 发送回 Bridge
7. Bridge 将响应发送到微信

## 重连机制

- 初始重连延迟: 1秒
- 最大重连延迟: 30秒
- 最大重连次数: 50次
- 指数退避算法

## 重要注意事项

### plugin.yaml 的 `name` 必须与 `plugins.enabled` 列表中的值匹配

Hermes 的插件发现机制使用 `plugin.yaml` 中的 `name` 字段作为查找键 (`lookup_key`)。
如果 `plugins.enabled` 列表中写的是 `bridge`，则 `plugin.yaml` 的 `name` 也必须是 `bridge`，
而不是 `bridge-platform`。否则插件虽然会被发现（found），但不会被启用（enabled）。

### `check_fn` 需要能读取到 `BRIDGE_TOKEN`

插件的 `check_fn`（`check_bridge_requirements`）通过 `os.getenv("BRIDGE_TOKEN")` 检查环境变量。
但 Hermes 的 `.env` 文件不会自动加载到 `os.environ`，需要在 `check_fn` 中手动调用 `_load_dotenv()` 
从 `~/.hermes/.env` 读取。否则插件会被判定为 disabled。

### config.yaml 结构

需要同时在 `platforms:` 下添加 `bridge` 条目（gateway 用来构建 `config.platforms` 字典），
以及在顶层添加 `bridge:` 块（供 `_apply_yaml_config_fn` 读取配置映射到环境变量）。

## 依赖

- Python 3.10+
- aiohttp
- hermes-agent (Hermes SDK)

## 文件结构

```
bridge-hermes-plugin/
├── __init__.py      # 包初始化
├── adapter.py       # 平台适配器实现
├── plugin.yaml      # 插件元数据
└── README.md        # 本文档
```

## License

AGPL-3.0