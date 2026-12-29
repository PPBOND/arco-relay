# Arco Relay

[Arco](https://github.com/PPBOND/arco) 的自建中继服务，用 Rust 编写。工作电脑和访问设备各自向中继发起出站连接，工作电脑无需开放公网端口。会话、文件和审批仍由工作电脑管理。

中继只负责匹配连接和双向转发密文，不保存聊天记录，也不持有端到端会话密钥。运营者仍能看到连接地址、时间和流量大小。请在独立可信的站点部署 [Web 客户端](https://github.com/PPBOND/arco/tree/main/apps/web/src/relay)。

**此版本使用通信协议 v3。请同时更新中继、反向代理路由、工作电脑、控制端和网页 WASM。** v2 客户端不能接入，连接失败时不会降级。邀请仍以 `ARCO1.` 开头。

## 快速开始

需要 Rust 1.100 或更高版本、一个公网可达的 HTTPS 域名、有效证书和同机 TLS 反向代理。中继只监听回环地址。以下命令从仓库根目录执行。

```sh
cargo build --locked --release -p arco-relay
target/release/arco-relay generate-key
```

请在私有终端为每台工作电脑单独生成一次密钥。命令拒绝将密钥重定向到文件或管道。输出分两段。

| 输出 | 放在哪里 |
| --- | --- |
| 第一段校验行 | 将整行追加到服务器的 `/etc/arco-relay/hosts.toml`，每台主机一行 |
| 第二段访问密钥 | 只交给对应的工作电脑，在 Arco 的「设置 → 远程访问」中粘贴完整的 `ark_` 开头的字符串 |

不要把访问密钥放进 URL、脚本、日志、截图或 Git。校验行不包含可直接使用的访问密钥。更换密钥时，先在服务器上更新校验行并重启服务，再到工作电脑上点「更换」。

## 配置与启动

将下面的配置保存为 `/etc/arco-relay/relay.toml`。示例域名须替换，HTTPS 地址不带路径或末尾斜杠。仅使用原生 App 时，`web_origins` 可设为 `[]`。

```toml
listen = "127.0.0.1:8787"
management = "127.0.0.1:8788"
public_origin = "https://relay.example.org"
web_origins = ["https://web.example.org"]
host_verifiers_file = "/etc/arco-relay/hosts.toml"
max_sockets = 96
max_circuits = 32
```

配置文件仅允许服务账户读取。使用独立的低权限账户启动，确保同机没有不可信用户。

```sh
target/release/arco-relay /etc/arco-relay/relay.toml
```

在服务器本机通过 `curl -f http://127.0.0.1:8788/ready` 和 `curl -f http://127.0.0.1:8788/live` 检查服务。省略 `management` 即可关闭探针，管理端口不应对外代理。进程定期输出汇总连接数、失败数和转发字节数。收到 SIGTERM 后停止接收新连接，最多等待 10 秒再退出。

### Nginx 示例

为中继使用独立域名。代理必须覆盖客户端地址头，保留原始 Host，并允许 WebSocket 升级。使用非默认端口时，`listen`、`public_origin`、代理校验的 Host 和客户端填写的端口必须一致。

```nginx
server {
    listen 443 ssl;
    server_name relay.example.org;
    ssl_certificate /etc/nginx/relay-fullchain.pem;
    ssl_certificate_key /etc/nginx/relay-key.pem;
    ssl_protocols TLSv1.2 TLSv1.3;
    client_header_timeout 5s;
    client_header_buffer_size 1k;
    large_client_header_buffers 2 4k;
    access_log off;
    error_log /dev/null crit;
    location ~ ^/v3/(control|connect|accept)$ {
        if ($http_host != "relay.example.org") { return 403; }
        if ($args != "") { return 400; }
        proxy_pass http://127.0.0.1:8787;
        proxy_http_version 1.1;
        proxy_set_header Host $http_host;
        proxy_set_header X-Real-IP $remote_addr;
        proxy_set_header Upgrade $http_upgrade;
        proxy_set_header Connection "upgrade";
        proxy_set_header Sec-WebSocket-Extensions "";
        proxy_buffering off;
        proxy_read_timeout 120s;
        proxy_send_timeout 120s;
    }
    location / { return 404; }
}
```

## 添加设备

1. 在工作电脑上打开 Arco 的「设置 → 远程访问」，填写中继地址（如 `relay.example.org` 或 `relay.example.org:50000`）和访问密钥，点击「连接」。默认端口是 443。
2. 在线后点击「添加设备」。手机使用 Arco 扫码，另一台电脑选择「连接另一台电脑」并粘贴邀请。浏览器使用部署在可信 HTTPS 站点的邀请链接。
3. 核对两边显示的五组配对码，完全一致才允许连接。配对邀请只能使用一次，有效期 10 分钟。离开设置页只会隐藏二维码，重新生成邀请或停用中继可提前作废。
4. 在工作电脑的设备列表中撤销不再使用的设备。在访问端删除记录不会撤销主机授权。

详见 [远程访问指南](https://github.com/PPBOND/arco/blob/main/docs/remote.md#relay) 和 [原生客户端构建说明](https://github.com/PPBOND/arco/tree/main/apps/mobile)。

## 协议和性能

- 通信子协议为 `arco.relay.v3`。主机使用 `/v3/control` 保持在线，设备通过 `/v3/connect` 申请连接，主机用一次性票据连接 `/v3/accept`。首条控制消息使用二进制格式，旧版 JSON 消息会被拒绝。
- 配对使用 Noise IKpsk1，已配对设备使用 IK。端点使用 X25519、SHA-256 和带认证的对称加密。支持 AES 加速的原生端优先使用 AES-256-GCM，其他端可使用 ChaCha20-Poly1305。中继不解密业务数据。
- 连接建立后，每个方向独立转发二进制 WebSocket 消息。主机和控制端直接加密最多 16 KiB 的单条负载。更长的消息才分片，首片额外携带 4 字节总长度。单条密文上限为 16,404 字节。
- 新版主机和控制端从 `app.hello` 开始使用二进制 RPC，需一起更新。大消息剩余超过 16 KiB 时，主机可在分片之间插入最多 4 KiB 的控制回复。中继按到达顺序转发每条密文，接收端处理控制回复后继续组装原消息。
- 中继每 25 秒探测一次两端，连续两次探测后 10 秒内都没有收到对端任何数据才断开。向一端转发时，每 32 KiB 附带一次探测。缓冲区写满后按同一规则等待对端腾出空间，没有单独的写入时限。慢速网络上的长时间上传和下载不会被当成断线。
- 慢连接通过有界写入和超时隔离。中继不解析会话 JSON，不落盘缓存消息。吞吐与延迟取决于服务器、TLS 代理、网络和设备，不能从单机回环结果推断公网表现。

## 开发

`crates/arco-relay` 是独立服务，`crates/arco-relay-wire` 定义控制消息、访问密钥格式和帧上限。Arco 的 Cargo 清单固定中继依赖版本。主机、桌面和移动端从对应的 `arco` 源码构建，二进制 RPC 编码和控制回复上限位于 `arco/crates/arco-relay-channel`。

```sh
cargo fmt --all -- --check
cargo test --locked --workspace
cargo clippy --locked --workspace --all-targets -- -D warnings
```

采用 [MIT 许可证](LICENSE)。
