# ADR 001 Doc Structure

## Context
仓库当前已有文档分散在根目录、`examples/`、`src/main/vibe coding/` 等多个位置，检索和维护成本高。

## Decision
文档库统一收敛到 `docs/`，并采用“模块为主、公共内容和 runbook 为辅”的结构。

## Consequences
- 新增文档有统一落点
- 模块说明与案例、排障手册分离
- 更适合后续做知识检索和 Agent 消费
