# Chrome Codex Extension 操作 Notebook2 指南

## 概述

本文档记录如何使用 Chrome Codex extension 在 Codex Node REPL 中自动化操作 Data Studio / Notebook2。

## 前置条件

- Chrome Codex extension 已安装
- Data Studio 已打开并登录
- 在 Codex Node REPL 环境中执行（非普通 Node 命令行）

## 基础操作

### 1. 初始化连接

```javascript
// 加载 Chrome Codex 扩展
const { setupAtlasRuntime } = await import('${HOME}/.codex/plugins/cache/openai-bundled/chrome/latest/scripts/browser-client.mjs');
await setupAtlasRuntime({ globals: globalThis });

// 获取浏览器控制权
globalThis.browser = await agent.browsers.get('extension');
```

### 2. 查看标签页

```javascript
// 获取所有打开的标签页
const tabs = await browser.user.openTabs();
console.log('Open tabs:', tabs.map(t => ({
  tabId: t.id || t.tabId,
  url: t.url,
  title: t.title
})));

// 找到 Data Studio 标签页
const studioTab = tabs.find(t => t.url && t.url.includes('studio'));
if (!studioTab) {
  console.log('请先打开 Data Studio');
}
```

### 3. 声明标签页控制权

```javascript
// 声明对标签页的控制权
const tab = await browser.user.claimTab(studioTab.id || studioTab.tabId);
globalThis._activeTab = tab;
```

### 4. 导航到页面

```javascript
// 导航到 //Manual Tasks/pipeline/tmp/
await tab.navigate('https://datastudio.shopee.io/workspace//Manual Tasks/pipeline/tmp/');
console.log('Navigated to //Manual Tasks/pipeline/tmp/');

// 等待页面加载
await new Promise(resolve => setTimeout(resolve, 3000));
```

### 5. 获取页面快照

```javascript
// 获取当前页面的 accessibility tree 快照
const snapshot = await tab.snapshot();
console.log('Page snapshot:', snapshot);
```

### 6. 点击元素

```javascript
// 通过 ref ID 点击元素
await tab.click('@e5');
console.log('Clicked element');
```

### 7. 输入文本

```javascript
// 在输入框中输入文本
await tab.type('@e3', 'validate_ID_merge_5indexes');
console.log('Typed text');
```

### 8. 按键盘按键

```javascript
// 按 Enter 键
await tab.press('Enter');
console.log('Pressed Enter');
```

### 9. 执行 JavaScript

```javascript
// 在页面上下文中执行 JavaScript
const result = await tab.evaluate(`
  document.querySelector('.task-name').textContent
`);
console.log('Eval result:', result);
```

---

## Notebook2 操作流程

### 完整流程：创建验证任务并执行

```javascript
// 1. 初始化
const { setupAtlasRuntime } = await import('${HOME}/.codex/plugins/cache/openai-bundled/chrome/latest/scripts/browser-client.mjs');
await setupAtlasRuntime({ globals: globalThis });
globalThis.browser = await agent.browsers.get('extension');

// 2. 找到 Data Studio 标签页
const tabs = await browser.user.openTabs();
const studioTab = tabs.find(t => t.url && t.url.includes('studio'));
if (!studioTab) {
  console.log('ERROR: No Data Studio tab found');
  process.exit(1);
}

// 3. 声明标签页
const tab = await browser.user.claimTab(studioTab.id || studioTab.tabId);
globalThis._activeTab = tab;

// 4. 导航到 tmp 目录
await tab.navigate('https://datastudio.shopee.io/workspace//Manual Tasks/pipeline/tmp/');
await new Promise(resolve => setTimeout(resolve, 3000));

// 5. 获取快照确认页面
const snapshot = await tab.snapshot();
console.log('Page loaded');

// 6. 点击 "New Task" 或 "Create" 按钮
// 需要根据实际页面快照找到对应的 ref ID
// await tab.click('@e10');

// 7. 输入任务名称
// await tab.type('@e15', 'validate_ID_merge_5indexes');

// 8. 上传文件（需要文件选择器操作）
// await tab.press('Enter');

// 9. 选择 Spark kernel
// await tab.click('@e20');

// 10. 点击 Run
// await tab.click('@e25');

console.log('Validation task created and running');
```

---

## 常见操作快捷方式

### 导航到常用页面

```javascript
// Data Studio 根目录
await tab.navigate('https://datastudio.shopee.io/workspace/');

// Manual Tasks/pipeline/tmp
await tab.navigate('https://datastudio.shopee.io/workspace//Manual Tasks/pipeline/tmp/');

// 特定任务
await tab.navigate('https://datastudio.shopee.io/workspace//Manual Tasks/pipeline/tmp/validate_ID_merge_5indexes');
```

### 等待操作

```javascript
// 等待页面加载
await new Promise(resolve => setTimeout(resolve, 3000));

// 等待元素出现（通过快照检查）
let snapshot = await tab.snapshot();
while (!snapshot.includes('expected_text')) {
  await new Promise(resolve => setTimeout(resolve, 1000));
  snapshot = await tab.snapshot();
}
```

### 错误处理

```javascript
try {
  const tab = await browser.user.claimTab(tabId);
  globalThis._activeTab = tab;
} catch (error) {
  console.error('Failed to claim tab:', error);
  // 重试或退出
}
```

---

## 与 Hermes 集成

### 方式1：在 Codex 中手动执行

将上述代码复制到 Codex Node REPL 中执行。

### 方式2：通过 Hermes 调用

Hermes 无法直接调用 Chrome Codex extension（需要 Node REPL 环境）。

**替代方案**：
1. Hermes 生成验证代码到 `/tmp/validate_*.py`
2. 用户在 Codex 中运行自动化脚本
3. 脚本自动创建任务、上传代码、执行
4. 用户反馈结果给 Hermes

### 方式3：创建自动化脚本

在 `/tmp/` 目录下创建自动化脚本，用户在 Codex 中运行：

```javascript
// /tmp/auto_validate_merge.js
// 用户在 Codex Node REPL 中运行此脚本

const { setupAtlasRuntime } = await import('${HOME}/.codex/plugins/cache/openai-bundled/chrome/latest/scripts/browser-client.mjs');
await setupAtlasRuntime({ globals: globalThis });
globalThis.browser = await agent.browsers.get('extension');

// 自动化逻辑...
```

---

## 故障排查

### 问题1：无法加载 browser-client.mjs

```
Error: privileged native pipe bridge is not available
```

**原因**：不在 Codex Node REPL 环境中

**解决**：确保在 Codex 的 Node REPL 中运行，不是普通 Node 命令行

### 问题2：找不到 Data Studio 标签页

```
No Data Studio tab found
```

**原因**：Chrome 中没有打开 Data Studio

**解决**：先在 Chrome 中打开 Data Studio 并登录

### 问题3：无法声明标签页

```
Failed to claim tab
```

**原因**：标签页已被其他会话控制

**解决**：刷新页面或使用其他标签页

---

## 相关文档

- [Chrome Codex Extension 离线安装](chrome-codex-extension-offline-install.md)
- [HBase-Hive 备份自动化](hbase-hive-backup-orchestrator-runbook.md)
- [Merge操作通用方案](merge-operation-template.md)
