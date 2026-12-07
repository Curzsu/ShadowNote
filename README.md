# 知光

知光是一个知识获取与分享社区。`zhiguang_fe` 是 React 前端，`zhiguang_be` 是 Spring Boot 后端。两边的开发历史均保留在这个仓库中。

## 用 Docker 启动

启动 Docker Desktop 或 Docker Engine，确认 `docker info` 可以访问引擎。在仓库根目录运行：

```sh
docker compose up -d --build
docker compose ps
```

前端默认在 [http://127.0.0.1:8088](http://127.0.0.1:8088) 提供页面并代理 `/api` 到后端。首次启动会拉取和构建镜像，在 MySQL 中创建 `zhiguang` 库并导入建表脚本，给 Canal 创建的数据库账号补充复制权限，以及为后端生成本地 JWT 签名密钥。ES 镜像在构建时安装与服务端版本一致的 IK 插件。

前端可访问后，用 [首页 Feed 接口](http://127.0.0.1:8088/api/v1/knowposts/feed) 验证前端代理、后端和 MySQL。新库返回空列表是正常的。

```sh
docker compose logs -f backend
docker compose down
```

`docker compose down` 保留数据卷。MySQL 数据、Redis 数据、Kafka 日志、ES 索引、Canal 位点和 JWT 密钥都保存在卷中。默认仅前端端口绑定到本机回环地址。

## 本机使用 RustFS 上传

在仓库根目录的 `.env` 中设置下面的变量，并为 RustFS 生成独立的访问密钥和秘密密钥。已有 `.env` 时只需追加这些配置。

```dotenv
COMPOSE_PATH_SEPARATOR=:
COMPOSE_FILE=compose.yaml:compose.rustfs.yaml
RUSTFS_ACCESS_KEY=替换为自定义访问密钥
RUSTFS_SECRET_KEY=替换为自定义秘密密钥
```

运行 `docker compose up -d --build`。Compose 会初始化 `zhiguang` 存储桶，并将 S3 接口绑定到本机的 `127.0.0.1:19000`。正文由知光核验查看权限后签发临时读取地址，头像和文章图片使用可直接读取的本机地址。如果修改了前端端口，请同步设置 `RUSTFS_BROWSER_ORIGINS`；如果 `19000` 被占用，可以设置 `RUSTFS_HTTP_PORT`。

## 开启 AI 和阿里云 OSS

基础环境默认使用 `no-ai` profile，首页、认证和普通 API 可以在没有云端密钥时启动。需要 AI 摘要和文章问答时，在仓库根目录将 `.env.example` 复制为 `.env`，设置 `ZHIGUANG_SPRING_PROFILES=ai`、`DEEPSEEK_API_KEY` 和 `DASHSCOPE_API_KEY`。若使用阿里云 OSS，使用基础 `compose.yaml`，设置 `OSS_ACCESS_KEY_ID`、`OSS_ACCESS_KEY_SECRET`、`OSS_BUCKET`，可选填 `OSS_PUBLIC_DOMAIN`。更新后执行 `docker compose up -d` 重新加载配置。

`.env` 仅用于本地配置，已加入 Git 忽略规则。首次初始化 MySQL 前可通过 `.env` 设置 `MYSQL_PASSWORD` 和 `CANAL_DB_PASSWORD`。已有数据卷中的数据库密码由 MySQL 自身管理。

也可以在现有的 `.env` 中设置 `ZHIGUANG_SPRING_PROFILES=gemini` 和 `GEMINI_API_KEY`，然后执行 `docker compose up -d --build backend`。该配置使用 Gemini 3.5 Flash-Lite 生成答案和摘要，用 Gemini Embedding 2 为公开知文建立独立的向量索引。
