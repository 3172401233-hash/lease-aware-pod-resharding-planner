# lease-aware-pod-resharding-planner

Starting snapshot for the lease-aware workload resharding task.

## 内容

零依赖的 Node.js 仿真，验证租约失效后的工作负载重排不变量。设计说明见 `docs/design.md`。

## 运行

```bash
npm test     # 8 个确定性测试，覆盖 fencing、恢复、资源上限、吞吐
npm run sim  # 端到端故障注入场景，打印收敛时间与资源报告
```

## 验证的不变量

- 延迟/旧 epoch 心跳无法回抢所有权，任一时刻每个分片只有一个有效执行者。
- 已提交结果受 epoch CAS 保护，旧 owner 无法覆盖。
- 副作用经网关 epoch fence 与任务幂等键去重，恰好一次。
- 未确认工作通过检查点由新 owner 接续，不丢任务、不从头重跑。
- 重排收敛远低于 15 秒；控制请求速率与状态内存均有硬上限。
- 故障分片重排期间，未受影响分片吞吐保持基线 90% 以上。
