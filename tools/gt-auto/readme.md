# gt-auto（随包预编译二进制）

本目录只保留 **预编译的 gt-auto 可执行文件**，不含其源码——它是第三方工具，不属于本项目代码。

| 项 | 说明 |
| --- | --- |
| 上游 | <https://github.com/xinchentechnote/gt-auto>（Go 模块 `github.com/xinchentechnote/gt-auto`） |
| 许可 | MIT，见同目录 `LICENSE`（Copyright © 2025 xinchentechnote） |
| 本文件 | `bin/gt-auto.exe`，Windows x64 静态链接二进制（**未纳入 git 跟踪**，见下） |
| 用途 | 按 `testcase/{sse,szse}/*.csv` 的用例脚本，通过 SSE/SZSE 二进制协议连接本项目的协议网关，驱动下单/撤单并校验回执与成交回报 |

## 与服务的关系

**单向调用**：gt-auto 是客户端，被测对象是本项目的 `exchange-simulator`。

- 服务端（HTTP + 二进制网关 + 撮合）**不依赖 gt-auto**，删掉本目录照样能跑；
- 只有跑 `testcase/` 里的场景回归（`scripts/test.ps1` 的第 5 步）才需要它；
- 用例脚本与网关连接配置（`testcase/*.csv`、`testcase/*/gw-auto-*.toml`）属于本项目的测试资产，与上游 Rust 版内容一致。

## 如何重建（需要 Go 1.25+）

```bash
git clone https://github.com/xinchentechnote/gt-auto
cd gt-auto
go build -o <本目录>/bin/gt-auto.exe ./cmd/gt-auto
```

也可以直接从上游 `go install github.com/xinchentechnote/gt-auto/cmd/gt-auto@latest`，把产物放到 `bin/` 或加入 PATH。

## 关于 git 跟踪

`bin/gt-auto.exe`（约 13.5 MB）**不进入 git**：`.gitignore` 已排除 `tools/gt-auto/bin`，仓库里只保留本 README 与 `LICENSE`。克隆仓库后若要跑 `scripts/test.ps1` 第 5 步的场景回归，按上一节把二进制放到 `tools/gt-auto/bin/gt-auto.exe`（或加入 PATH）即可；不跑网关回归的话完全不需要它。
