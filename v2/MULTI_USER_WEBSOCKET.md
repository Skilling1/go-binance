# 多用户 WebSocket 订阅使用指南

## 概述

`WsMultiUserDataServeSignature` 允许在单个或多个 WebSocket 连接上订阅多个用户的数据流，自动管理连接分配和事件路由。

## 核心特性

- ✅ 自动批处理：每 1000 个用户一个连接
- ✅ 支持最多 10,000 个用户（10 个连接）
- ✅ 自动事件路由：通过 apiKey 标识用户
- ✅ 动态订阅管理：随时添加/删除用户
- ✅ 连接级错误处理：明确标识哪个连接出错
- ✅ 批量操作：高效处理多个用户

## 快速开始

### 基本用法

```go
package main

import (
    "log"
    "github.com/adshao/go-binance/v2"
)

func main() {
    // 1. 准备用户凭证
    credentials := []binance.UserCredential{
        {ApiKey: "user1_key", SecretKey: "user1_secret"},
        {ApiKey: "user2_key", SecretKey: "user2_secret"},
        {ApiKey: "user3_key", SecretKey: "user3_secret"},
    }

    // 2. 定义事件处理器（回调函数）
    handler := func(apiKey string, event *binance.WsUserDataEvent) {
        // 事件自动推送到这里，apiKey 标识是哪个用户的事件
        log.Printf("用户 %s 收到事件: %s\n", apiKey, event.Event)

        switch event.Event {
        case binance.UserDataEventTypeExecutionReport:
            log.Printf("订单更新: %+v\n", event.OrderUpdate)
        case binance.UserDataEventTypeBalanceUpdate:
            log.Printf("余额更新: %+v\n", event.BalanceUpdate)
        }
    }

    // 3. 定义错误处理器
    errHandler := func(err error) {
        // 检查是否是连接错误
        if connErr, ok := err.(*binance.ConnectionError); ok {
            log.Printf("连接 %d 错误: %v\n", connErr.ConnectionID, connErr.Err)
        } else {
            log.Printf("错误: %v\n", err)
        }
    }

    // 4. 创建管理器
    manager, err := binance.WsMultiUserDataServeSignature(
        credentials,
        "",  // keyType: 空字符串表示 HMAC（默认）
        0,   // timeOffset: 时间偏移（毫秒）
        handler,
        errHandler,
    )
    if err != nil {
        log.Fatal(err)
    }

    // 5. 检查初始订阅结果
    for _, result := range manager.GetInitialResults() {
        if result.Success {
            log.Printf("✓ 用户 %s 订阅成功 (ID: %d)\n",
                result.ApiKey, result.SubscriptionID)
        } else {
            log.Printf("✗ 用户 %s 订阅失败: %v\n",
                result.ApiKey, result.Error)
        }
    }

    // 6. 程序继续运行，事件会自动推送到 handler
    // ...

    // 7. 优雅关闭
    manager.Stop()
    <-manager.Done()  // 等待所有连接关闭
}
```

## 核心概念

### 1. 事件接收机制（重要！）

**handler 是回调函数**，WebSocket 收到事件时自动执行：

```go
handler := func(apiKey string, event *binance.WsUserDataEvent) {
    // 事件到达时，这里的代码会自动执行
    // 不需要轮询，不需要主动查询
    fmt.Printf("用户 %s 的事件: %+v\n", apiKey, event)
}
```

❌ **错误理解**：需要遍历 `results` 来接收事件
✅ **正确理解**：事件自动推送到 `handler`，`results` 只用于初始化检查

### 2. 连接自动管理

SDK 自动将用户分配到连接：

```go
// 假设有 2500 个用户
credentials := make([]binance.UserCredential, 2500)

manager, _ := binance.WsMultiUserDataServeSignature(credentials, ...)

// SDK 自动创建 3 个连接：
// 连接 0: 用户 0-999
// 连接 1: 用户 1000-1999
// 连接 2: 用户 2000-2499
```

### 3. 连接信息查询

```go
connections := manager.GetConnections()
for _, conn := range connections {
    fmt.Printf("连接 %d: %d 活跃订阅, %d 总订阅, %d 个用户\n",
        conn.ID,
        conn.ActiveSubscriptions,
        conn.TotalSubscriptions,
        len(conn.Users))
}
```

## 动态操作

### 添加新用户

```go
// 单个用户
err := manager.SubscribeUser(binance.UserCredential{
    ApiKey:    "new_user_key",
    SecretKey: "new_user_secret",
})

// 批量添加
err = manager.SubscribeBatch([]binance.UserCredential{
    {ApiKey: "user4_key", SecretKey: "user4_secret"},
    {ApiKey: "user5_key", SecretKey: "user5_secret"},
})
```

### 删除用户

```go
// 单个用户
err := manager.UnsubscribeUser("user1_key")

// 批量删除
err = manager.UnsubscribeBatch([]string{
    "user2_key",
    "user3_key",
})
```

## 错误处理

### 连接级错误

```go
errHandler := func(err error) {
    if connErr, ok := err.(*binance.ConnectionError); ok {
        fmt.Printf("连接 %d 错误类型: %v\n", connErr.ConnectionID, connErr.ErrorType)

        // 获取受影响的用户
        users, _ := manager.GetConnectionUsers(connErr.ConnectionID)
        fmt.Printf("受影响的用户: %v\n", users)

        // 根据错误类型处理
        switch connErr.ErrorType {
        case binance.ConnectionErrorTypeRead:
            // 读取错误（连接断开）
        case binance.ConnectionErrorTypeWrite:
            // 写入错误
        case binance.ConnectionErrorTypeSubscriptionLimit:
            // 达到 65535 订阅限制（极少见）
            // 业务程序决定如何处理
        }
    }
}
```

### 65535 限制处理

**重要**：这个限制是订阅/取消订阅操作的总次数，**不是**接收事件的次数。

```go
if connErr.IsSubscriptionLimitError() {
    fmt.Printf("连接 %d 达到订阅限制\n", connErr.ConnectionID)

    // 选项 1：创建新 manager 实例（推荐）
    // 旧的继续运行，新的处理新订阅

    // 选项 2：停止旧 manager，重新创建
    manager.Stop()
    newManager, _ := binance.WsMultiUserDataServeSignature(allCredentials, ...)

    // 选项 3：优化业务逻辑，减少频繁订阅/取消订阅
}
```

## 最佳实践

### 1. 维护 credentials 映射

业务程序应维护 apiKey → credential 的映射，以便处理错误时重新订阅：

```go
credMap := make(map[string]binance.UserCredential)
for _, cred := range credentials {
    credMap[cred.ApiKey] = cred
}

errHandler := func(err error) {
    if connErr, ok := err.(*binance.ConnectionError); ok {
        // 获取受影响的用户
        users, _ := manager.GetConnectionUsers(connErr.ConnectionID)

        // 从 map 中获取 credentials 重新订阅
        for _, apiKey := range users {
            cred := credMap[apiKey]
            // 处理...
        }
    }
}
```

### 2. 初始化检查

始终检查初始订阅结果：

```go
results := manager.GetInitialResults()
failedUsers := make([]string, 0)

for _, result := range results {
    if !result.Success {
        failedUsers = append(failedUsers, result.ApiKey)
        log.Printf("订阅失败: %s - %v\n", result.ApiKey, result.Error)
    }
}

if len(failedUsers) > 0 {
    // 处理失败的用户（重试、告警等）
}
```

### 3. 优雅关闭

```go
// 捕获退出信号
sigChan := make(chan os.Signal, 1)
signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

<-sigChan
log.Println("正在关闭...")

// 停止管理器
manager.Stop()

// 等待所有连接关闭（最多等待 10 秒）
select {
case <-manager.Done():
    log.Println("所有连接已关闭")
case <-time.After(10 * time.Second):
    log.Println("超时，强制退出")
}
```

## API 参考

### 管理器方法

| 方法 | 说明 |
|------|------|
| `GetInitialResults()` | 获取初始订阅结果（只调用一次） |
| `GetConnections()` | 获取所有连接信息 |
| `GetConnectionUsers(connID)` | 获取特定连接上的用户列表 |
| `SubscribeUser(credential)` | 订阅单个用户 |
| `SubscribeBatch(credentials)` | 批量订阅用户 |
| `UnsubscribeUser(apiKey)` | 取消订阅单个用户 |
| `UnsubscribeBatch(apiKeys)` | 批量取消订阅 |
| `Stop()` | 停止所有连接 |
| `Done() <-chan struct{}` | 返回关闭完成信号 |

### 类型定义

```go
type UserCredential struct {
    ApiKey    string
    SecretKey string
}

type SubscriptionResult struct {
    ApiKey         string
    Success        bool
    Error          error
    SubscriptionID int64
}

type ConnectionInfo struct {
    ID                  int
    ActiveSubscriptions int
    TotalSubscriptions  int
    Users               []string
}

type ConnectionError struct {
    ConnectionID int
    ErrorType    ConnectionErrorType
    Err          error
}
```

## 常见问题

### Q1: 如何知道某个连接上有哪些用户？

```go
connections := manager.GetConnections()
for _, conn := range connections {
    fmt.Printf("连接 %d 的用户: %v\n", conn.ID, conn.Users)
}

// 或者直接查询特定连接
users, _ := manager.GetConnectionUsers(0)
```

### Q2: 事件如何接收？

事件通过 `handler` 回调自动推送，不需要轮询：

```go
handler := func(apiKey string, event *binance.WsUserDataEvent) {
    // 事件到达时自动执行
}
```

### Q3: 如何处理连接断开？

```go
errHandler := func(err error) {
    if connErr, ok := err.(*binance.ConnectionError); ok {
        if connErr.ErrorType == binance.ConnectionErrorTypeRead {
            // 连接断开，获取受影响用户
            users, _ := manager.GetConnectionUsers(connErr.ConnectionID)
            // 重新订阅或告警
        }
    }
}
```

### Q4: 是否支持 Testnet？

```go
binance.UseTestnet = true  // 设置使用测试网
manager, _ := binance.WsMultiUserDataServeSignature(...)
```

## 限制与注意事项

1. **单次调用最多 10,000 个用户**（100 个连接）
2. **每个连接最多 1000 个活跃订阅**
3. **每个连接生命周期最多 65,535 次订阅/取消订阅操作**（几乎不可能达到）
4. **不存储 SecretKey**：出于安全考虑，SDK 不保存 SecretKey，业务程序需要自行维护
5. **事件推送是异步的**：`handler` 在独立 goroutine 中执行，注意并发安全

## 完整示例

查看 `examples/` 目录中的完整示例代码。
