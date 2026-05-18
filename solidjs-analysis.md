# SolidJS 源码深度分析

---

## 1. 信号系统的依赖追踪与更新传播机制

### 1.1 依赖关系的建立：`readSignal()` 与双向依赖图

当用户调用 `createSignal` 创建信号时，SolidJS 内部会构建一个 `SignalState` 对象：

```ts
// packages/solid/src/reactive/signal.ts:235-240
const s: SignalState<T | undefined> = {
  value,
  observers: null,
  observerSlots: null,
  comparator: options.equals || undefined
};
```

返回的 getter 实际上是绑定了 `SignalState` 上下文的 `readSignal` 函数：

```ts
// packages/solid/src/reactive/signal.ts:260
return [readSignal.bind(s), setter];
```

当在 `createEffect` 中读取信号时，`readSignal()` 函数执行，依赖关系的建立发生在其核心逻辑中：

```ts
// packages/solid/src/reactive/signal.ts:1293-1330
export function readSignal(this: SignalState<any> | Memo<any>) {
  // ... 省略 Memo 的 STALE/PENDING 状态处理 ...
  if (Listener) {
    const observers = this.observers;
    if (!observers || observers[observers.length - 1] !== Listener) {
      const sSlot = observers ? observers.length : 0;
      if (!Listener.sources) {
        Listener.sources = [this];
        Listener.sourceSlots = [sSlot];
      } else {
        Listener.sources.push(this);
        Listener.sourceSlots!.push(sSlot);
      }
      if (!observers) {
        this.observers = [Listener];
        this.observerSlots = [Listener.sources.length - 1];
      } else {
        observers.push(Listener);
        this.observerSlots!.push(Listener.sources.length - 1);
      }
    }
  }
  // ...
  return this.value;
}
```

这里的关键变量是全局 `Listener`，它代表**当前正在执行的计算节点**（`Computation`）。当 `createEffect` 的回调函数运行时，`Listener` 被设置为该 Effect 对应的 `Computation` 节点。在回调中每次读取信号，都会执行上述双向绑定逻辑：

- **`SignalState.observers`**：信号记录所有依赖它的计算节点（观察者列表），即"谁在监听我"。
- **`Computation.sources`**：计算节点记录它依赖的所有信号（数据源列表），即"我依赖谁"。
- **`Listener`**：全局变量，指向当前正在执行的计算节点，是建立连接时的"胶水"。

三者共同构成了**双向依赖图**：
- 从信号的角度：`SignalState.observers[]` → 指向下游 Computation
- 从计算节点的角度：`Computation.sources[]` → 指向上游 SignalState/Memo

`observerSlots` 和 `sourceSlots` 是交叉索引数组，用于在断开依赖时 O(1) 定位对方数组中的位置，实现高效的依赖清理。

### 1.2 更新传播：`writeSignal()` 与 `STALE`/`PENDING` 状态标记

当信号值被写入时，`writeSignal()` 负责传播更新：

```ts
// packages/solid/src/reactive/signal.ts:1332-1367
export function writeSignal(node: SignalState<any> | Memo<any>, value: any, isComp?: boolean) {
  let current =
    Transition && Transition.running && Transition.sources.has(node) ? node.tValue : node.value;
  if (!node.comparator || !node.comparator(current, value)) {
    // ... 更新值 ...
    if (node.observers && node.observers.length) {
      runUpdates(() => {
        for (let i = 0; i < node.observers!.length; i += 1) {
          const o = node.observers![i];
          const TransitionRunning = Transition && Transition.running;
          if (TransitionRunning && Transition!.disposed.has(o)) continue;
          if (TransitionRunning ? !o.tState : !o.state) {
            if (o.pure) Updates!.push(o);
            else Effects!.push(o);
            if ((o as Memo<any>).observers) markDownstream(o as Memo<any>);
          }
          if (!TransitionRunning) o.state = STALE;
          else o.tState = STALE;
        }
        // ...
      }, false);
    }
  }
  return value;
}
```

两种状态标记的含义：

- **`STALE`（值为 1）**：表示该计算节点的某个直接依赖已发生变化，节点需要重新执行。这是"确定需要更新"的状态。
- **`PENDING`（值为 2）**：表示该计算节点的某个间接依赖（上游的上游）已变化，但直接依赖尚未重新计算完毕。节点处于"待定"状态——可能最终不需要更新，也可能需要。只有当上游重新计算后，才能确定该节点的输入是否真正改变。

```ts
// packages/solid/src/reactive/signal.ts:42-43
const STALE = 1;
const PENDING = 2;
```

### 1.3 `markDownstream()` 递归标记下游节点

```ts
// packages/solid/src/reactive/signal.ts:1667-1679
function markDownstream(node: Memo<any>) {
  const runningTransition = Transition && Transition.running;
  for (let i = 0; i < node.observers!.length; i += 1) {
    const o = node.observers![i];
    if (runningTransition ? !o.tState : !o.state) {
      if (runningTransition) o.tState = PENDING;
      else o.state = PENDING;
      if (o.pure) Updates!.push(o);
      else Effects!.push(o);
      (o as Memo<any>).observers && markDownstream(o as Memo<any>);
    }
  }
}
```

`markDownstream()` 的逻辑：
1. 遍历当前节点的所有观察者（下游节点）。
2. 如果下游节点的状态为 0（干净），将其标记为 `PENDING`，并加入对应队列（纯计算进 `Updates`，用户 Effect 进 `Effects`）。
3. 如果下游节点本身也是 Memo（有 `observers`），递归标记其下游。
4. 如果下游已经被标记过（`state !== 0`），则跳过，避免重复入队。

注意：只有直接依赖被 `writeSignal` 标记为 `STALE`，间接依赖通过 `markDownstream` 标记为 `PENDING`。

### 1.4 批处理执行流程：`runUpdates()` → `completeUpdates()` → `runQueue()`

```ts
// packages/solid/src/reactive/signal.ts:1537-1553
function runUpdates<T>(fn: () => T, init: boolean) {
  if (Updates) return fn();   // 嵌套调用时直接执行，不重复创建队列
  let wait = false;
  if (!init) Updates = [];
  if (Effects) wait = true;   // 外层已有 Effects 队列，不能提前清空
  else Effects = [];
  ExecCount++;
  try {
    const res = fn();
    completeUpdates(wait);
    return res;
  } catch (err) {
    if (!wait) Effects = null;
    Updates = null;
    handleError(err);
  }
}
```

```ts
// packages/solid/src/reactive/signal.ts:1555-1603
function completeUpdates(wait: boolean) {
  if (Updates) {
    if (Scheduler && Transition && Transition.running) scheduleQueue(Updates);
    else runQueue(Updates);
    Updates = null;
  }
  if (wait) return;   // 外层 runUpdates 还在执行，先返回
  // ... Transition 处理逻辑 ...
  const e = Effects!;
  Effects = null;
  if (e.length) runUpdates(() => runEffects(e), false);
}
```

```ts
// packages/solid/src/reactive/signal.ts:1605-1607
function runQueue(queue: Computation<any>[]) {
  for (let i = 0; i < queue.length; i++) runTop(queue[i]);
}
```

完整流程总结：
1. `writeSignal()` 在 `runUpdates` 回调中遍历观察者，将 STALE 节点推入 `Updates`/`Effects`，并通过 `markDownstream()` 递归标记 PENDING 节点。
2. `runUpdates()` 结束后调用 `completeUpdates()`。
3. `completeUpdates()` 先执行 `runQueue(Updates)`，对 `Updates` 队列中每个节点调用 `runTop()`，`runTop()` 会沿 Owner 链向上找到最顶层的 STALE 祖先节点先执行（保证计算顺序正确）。
4. 清空 `Updates` 后，再执行 `Effects` 队列（通过 `runEffects`，即 `runUserEffects`）。
5. 如果执行 Effects 期间产生了新的更新，会递归调用 `runUpdates`，形成嵌套批处理。

---

## 2. Effect 与 Memo 的执行时序与调度策略

### 2.1 四种计算原语的执行时机差异

所有计算原语都通过内部函数 `createComputation()` 创建，但参数不同：

```ts
// packages/solid/src/reactive/signal.ts:1432-1502
function createComputation<Next, Init = unknown>(
  fn: EffectFunction<Init | Next, Next>,
  init: Init,
  pure: boolean,       // 是否为纯计算
  state: ComputationState = STALE,
  options?: EffectOptions
): Computation<Init | Next, Next> {
  const c: Computation<Init | Next, Next> = {
    fn,
    state: state,
    updatedAt: null,
    owned: null,
    sources: null,
    sourceSlots: null,
    cleanups: null,
    value: init,
    owner: Owner,
    context: Owner ? Owner.context : null,
    pure
  };
  // ...
}
```

| 原语 | `pure` | 初始 `state` | 初始执行方式 | 重新执行时所在队列 |
|------|--------|-------------|-------------|------------------|
| `createComputed` | `true` | `STALE` | 同步 `updateComputation()` | `Updates`（因为 `pure: true`） |
| `createRenderEffect` | `false` | `STALE` | 同步 `updateComputation()` | `Effects`（因为 `pure: false`） |
| `createEffect` | `false` | `STALE` | 推入 `Effects` 队列延迟执行 | `Effects`（且 `user: true`） |
| `createMemo` | `true` | `0`（干净） | 同步 `updateComputation()` | `Updates`（因为 `pure: true`） |

具体创建代码对比：

```ts
// createComputed — packages/solid/src/reactive/signal.ts:303-306
const c = createComputation(fn, value!, true, STALE, IS_DEV ? options : undefined);
if (Scheduler && Transition && Transition.running) Updates!.push(c);
else updateComputation(c);

// createRenderEffect — packages/solid/src/reactive/signal.ts:334-337
const c = createComputation(fn, value!, false, STALE, IS_DEV ? options : undefined);
if (Scheduler && Transition && Transition.running) Updates!.push(c);
else updateComputation(c);

// createEffect — packages/solid/src/reactive/signal.ts:365-371
const c = createComputation(fn, value!, false, STALE, IS_DEV ? options : undefined),
  s = SuspenseContext && useContext(SuspenseContext);
if (s) c.suspense = s;
if (!options || !options.render) c.user = true;
Effects ? Effects.push(c) : updateComputation(c);

// createMemo — packages/solid/src/reactive/signal.ts:449-464
const c = createComputation(fn, value!, true, 0, IS_DEV ? options : undefined);
c.observers = null;
c.observerSlots = null;
c.comparator = options.equals || undefined;
if (Scheduler && Transition && Transition.running) {
  c.tState = STALE;
  Updates!.push(c as Memo<Init, Next>);
} else updateComputation(c as Memo<Init, Next>);
```

关键差异：
- **`createComputed`**：`pure: true`，初始同步执行，适合用于派生其他响应式值的同步计算。
- **`createRenderEffect`**：`pure: false`，初始同步执行，适合在渲染阶段写 DOM。
- **`createEffect`**：`pure: false`，`user: true`，初始执行被推迟到 `Effects` 队列，适合用户副作用（不阻塞渲染）。
- **`createMemo`**：`pure: true`，初始状态为 0（不立即标记 STALE），同步执行后缓存结果，可被下游依赖。

### 2.2 `Updates` 与 `Effects` 队列的分离设计

在 `writeSignal()` 中可以看到入队逻辑：

```ts
// packages/solid/src/reactive/signal.ts:1350-1353
if (TransitionRunning ? !o.tState : !o.state) {
  if (o.pure) Updates!.push(o);
  else Effects!.push(o);
  if ((o as Memo<any>).observers) markDownstream(o as Memo<any>);
}
```

分离原因：
- **`Updates` 队列**（纯计算，`pure: true`）：包含 `createComputed` 和 `createMemo` 创建的节点。这些计算必须先执行，因为它们的输出可能被其他计算节点依赖。如果先执行 Effect，Effect 读取到的派生值可能是过时的。
- **`Effects` 队列**（非纯计算，`pure: false`）：包含 `createRenderEffect` 和 `createEffect` 创建的节点。这些是副作用节点，不应该阻塞纯计算的传播。

`completeUpdates()` 的执行顺序保证了这一点：

```ts
// packages/solid/src/reactive/signal.ts:1555-1603
function completeUpdates(wait: boolean) {
  if (Updates) {
    if (Scheduler && Transition && Transition.running) scheduleQueue(Updates);
    else runQueue(Updates);   // 先执行所有纯计算
    Updates = null;
  }
  if (wait) return;
  // ... Transition 处理 ...
  const e = Effects!;
  Effects = null;
  if (e.length) runUpdates(() => runEffects(e), false);  // 再执行所有 Effect
}
```

在执行 `Effects` 队列时，还通过 `runUserEffects` 进一步区分：先执行非 `user` 的 Effect（如 `createRenderEffect`），再执行 `user: true` 的 Effect（如 `createEffect`）：

```ts
// packages/solid/src/reactive/signal.ts:1627-1649
function runUserEffects(queue: Computation<any>[]) {
  let i, userLength = 0;
  for (i = 0; i < queue.length; i++) {
    const e = queue[i];
    if (!e.user) runTop(e);            // 先执行 renderEffect
    else queue[userLength++] = e;      // 收集 user effect
  }
  // ... SSR 处理 ...
  for (i = 0; i < userLength; i++) runTop(queue[i]);  // 再执行 user effect
}
```

### 2.3 Transition 状态下的调度策略变化

当 `Transition` 运行时，调度策略通过 `Scheduler` 变量改变：

```ts
// packages/solid/src/reactive/signal.ts:53
let Scheduler: ((fn: () => void) => any) | null = null;
```

`Scheduler` 通过 `enableScheduling()` 设置，默认指向 `requestCallback`（scheduler.ts 中的协作式调度器）。

`scheduleQueue()` 函数在 Transition 运行时替代 `runQueue()`：

```ts
// packages/solid/src/reactive/signal.ts:1609-1625
function scheduleQueue(queue: Computation<any>[]) {
  for (let i = 0; i < queue.length; i++) {
    const item = queue[i];
    const tasks = Transition!.queue;
    if (!tasks.has(item)) {
      tasks.add(item);
      Scheduler!(() => {
        tasks.delete(item);
        runUpdates(() => {
          Transition!.running = true;
          runTop(item);
        }, false);
        Transition && (Transition.running = false);
      });
    }
  }
}
```

在 Transition 模式下：
- 每个计算节点不再立即同步执行，而是通过 `Scheduler` 调度。
- `Transition.queue` 是一个 `Set`，防止重复调度同一节点。
- 调度器会在合适时机（如浏览器空闲时）逐个执行节点。
- `Transition.sources` 保存所有在 Transition 中被修改的信号，使用 `tValue` 暂存新值，直到 Transition 完成才提交到 `value`。

`completeUpdates()` 中 Transition 的完成逻辑：

```ts
// packages/solid/src/reactive/signal.ts:1563-1596
if (Transition) {
  if (!Transition.promises.size && !Transition.queue.size) {
    // 所有异步操作完成，提交 Transition
    const sources = Transition.sources;
    Effects!.push.apply(Effects, Transition!.effects);
    for (const e of Effects!) {
      "tState" in e && (e.state = e.tState!);
      delete e.tState;
    }
    Transition = null;
    runUpdates(() => {
      for (const v of sources) {
        v.value = v.tValue;  // 提交暂存值
        delete v.tValue;
      }
      setTransPending(false);
    }, false);
  } else if (Transition.running) {
    // Transition 仍在进行，暂存 Effects
    Transition.running = false;
    Transition.effects.push.apply(Transition.effects, Effects!);
    Effects = null;
    setTransPending(true);
    return;
  }
}
```

### 2.4 协作式调度器（`scheduler.ts`）

协作式调度器基于 `MessageChannel` 实现，在以下场景被启用：用户调用 `enableScheduling()` 或通过 `useTransition` / `startTransition` 触发 Transition 时。

```ts
// packages/solid/src/reactive/scheduler.ts:33-96
function setupScheduler() {
  const channel = new MessageChannel(),
    port1 = channel.port1 as MessagePortWithUnref,
    port = channel.port2 as MessagePortWithUnref;
  if (typeof port1.unref === "function") port1.unref();
  if (typeof port.unref === "function") port.unref();
  scheduleCallback = () => port.postMessage(null);
  port1.onmessage = () => {
    if (scheduledCallback !== null) {
      const currentTime = performance.now();
      deadline = currentTime + yieldInterval;       // 5ms 时间片
      maxDeadline = currentTime + maxYieldInterval;  // 300ms 最大让出间隔
      try {
        const hasMoreWork = scheduledCallback(currentTime);
        if (!hasMoreWork) scheduledCallback = null;
        else port.postMessage(null);  // 还有工作，继续调度
      } catch (error) {
        port.postMessage(null);
        throw error;
      }
    }
  };
  // ...
}
```

`shouldYieldToHost` 策略：

```ts
// packages/solid/src/reactive/scheduler.ts:63-96
if (navigator.scheduling && navigator.scheduling.isInputPending) {
  shouldYieldToHost = () => {
    const currentTime = performance.now();
    if (currentTime >= deadline) {
      if (scheduling.isInputPending!()) return true;  // 有用户输入，立即让出
      return currentTime >= maxDeadline;               // 无输入但超过 300ms，也让出
    } else {
      return false;  // 时间片未用完
    }
  };
} else {
  shouldYieldToHost = () => performance.now() >= deadline;  // 仅看 5ms 时间片
}
```

`workLoop` 的核心逻辑：

```ts
// packages/solid/src/reactive/scheduler.ts:155-177
function workLoop(initialTime: number) {
  let currentTime = initialTime;
  currentTask = taskQueue[0] || null;
  while (currentTask !== null) {
    if (currentTask.expirationTime > currentTime && shouldYieldToHost!()) {
      break;  // 时间片用完或有更高优先级任务，让出主线程
    }
    const callback = currentTask.fn;
    if (callback !== null) {
      currentTask.fn = null;
      callback(didUserCallbackTimeout);
      currentTime = performance.now();
      if (currentTask === taskQueue[0]) taskQueue.shift();
    } else taskQueue.shift();
    currentTask = taskQueue[0] || null;
  }
  return currentTask !== null;
}
```

总结：协作式调度器通过 `MessageChannel` 实现宏任务调度，每个时间片 5ms。如果浏览器支持 `isInputPending` API，则在没有用户输入时可以持续工作最长 300ms，否则严格 5ms 让出。任务队列按 `expirationTime` 排序（越紧急越先执行），支持超时机制。

---

## 3. Store 的深层 Proxy 响应式实现

### 3.1 Proxy handler 的 `get` 拦截器与细粒度信号节点

`createStore` 返回的对象是一个 Proxy，其 handler 定义在 `proxyTraps` 中：

```ts
// packages/solid/store/src/store.ts:174-226
const proxyTraps: ProxyHandler<StoreNode> = {
  get(target, property, receiver) {
    if (property === $RAW) return target;
    if (property === $PROXY) return receiver;
    if (property === $TRACK) {
      trackSelf(target);
      return receiver;
    }
    const nodes = getNodes(target, $NODE);
    const tracked = nodes[property];
    let value = tracked ? tracked() : target[property];
    if (property === $NODE || property === $HAS || property === "__proto__") return value;

    if (!tracked) {
      const desc = Object.getOwnPropertyDescriptor(target, property);
      if (
        getListener() &&
        (typeof value !== "function" || target.hasOwnProperty(property)) &&
        !(desc && desc.get)
      )
        value = getNode(nodes, property, value)();
    }
    return isWrappable(value) ? wrap(value) : value;
  },
  // ...
};
```

核心流程：
1. 特殊符号 `$RAW`、`$PROXY`、`$TRACK` 直接处理。
2. 通过 `getNodes(target, $NODE)` 获取该对象上的 `DataNodes` 映射（惰性创建）。
3. 检查该属性是否已有对应的信号节点（`tracked`）：
   - 如果有，调用 `tracked()` 触发 `readSignal()`，建立依赖追踪。
   - 如果没有，直接从 `target` 读取原始值。
4. 如果没有 `tracked` 节点但存在 `Listener`（当前有活跃的计算节点），则通过 `getNode()` 惰性创建信号节点，并调用它以建立依赖：

```ts
// packages/solid/store/src/store.ts:145-153
export function getNode(nodes: DataNodes, property: PropertyKey, value?: any) {
  if (nodes[property]) return nodes[property]!;
  const [s, set] = createSignal<any>(value, {
    equals: false,
    internal: true
  });
  (s as DataNode).$ = set;
  return (nodes[property] = s as DataNode);
}
```

每个属性首次被响应式上下文读取时，会创建一个独立的信号，`equals: false` 确保每次 `writeSignal` 都会通知观察者（因为对象属性的引用比较可能不够）。信号的 setter 被挂载为 `.$` 方法，供后续 `setProperty` 调用。

5. 最后，如果值是可包裹对象（`isWrappable`），通过 `wrap()` 返回子代理，实现深层嵌套的惰性代理。

### 3.2 `set` 拦截器与 `setProperty()` 的精确更新

Proxy 的 `set` 和 `deleteProperty` 被禁用（直接 warn），所有写操作通过 `setStore` 函数进入：

```ts
// packages/solid/store/src/store.ts:546-554
function setStore(...args: any[]): void {
  batch(() => {
    isArray && args.length === 1
      ? updateArray(unwrappedStore, args[0])
      : updatePath(unwrappedStore, args);
  });
}
```

最终通过 `setProperty()` 触发精确更新：

```ts
// packages/solid/store/src/store.ts:228-261
export function setProperty(
  state: StoreNode,
  property: PropertyKey,
  value: any,
  deleting: boolean = false
): void {
  // ...
  if (!deleting && state[property] === value) return;
  const prev = state[property],
    len = state.length;

  if (value === undefined) {
    delete state[property];
    if (state[$HAS] && state[$HAS][property] && prev !== undefined) state[$HAS][property].$();
  } else {
    state[property] = value;
    if (state[$HAS] && state[$HAS][property] && prev === undefined) state[$HAS][property].$();
  }
  let nodes = getNodes(state, $NODE),
    node: DataNode | undefined;
  if ((node = getNode(nodes, property, prev))) node.$(() => value);

  if (Array.isArray(state) && state.length !== len) {
    for (let i = state.length; i < len; i++) (node = nodes[i]) && node.$();
    (node = getNode(nodes, "length", len)) && node.$(state.length);
  }
  (node = nodes[$SELF]) && node.$();
}
```

精确更新机制：
1. 直接修改底层原始对象 `state[property] = value`。
2. 通过 `getNode(nodes, property, prev)` 获取该属性的信号节点，调用 `node.$(() => value)` 即 `writeSignal()` 触发依赖该属性的下游更新。
3. 对于数组长度变化，额外触发被删除索引和 `length` 属性的信号。
4. 最后触发 `$SELF` 信号（用于 `trackSelf` / `ownKeys` 场景）。
5. `$HAS` 信号用于追踪属性的存在性（`in` 操作符和 `has` 拦截器），当属性从无到有或从有到无时触发。

### 3.3 `wrap()` 的惰性代理包装

```ts
// packages/solid/store/src/store.ts:49-84
function wrap<T extends StoreNode>(value: T): T {
  let p = value[$PROXY];
  if (!p) {
    Object.defineProperty(value, $PROXY, { value: (p = new Proxy(value, proxyTraps)) });
    if (!Array.isArray(value)) {
      const keys = Object.keys(value),
        desc = Object.getOwnPropertyDescriptors(value),
        proto = Object.getPrototypeOf(value);
      const isClass =
        proto !== null && value !== null && typeof value === "object" &&
        !Array.isArray(value) && proto !== Object.prototype;
      if (isClass) {
        const descriptors = Object.getOwnPropertyDescriptors(proto);
        keys.push(...Object.keys(descriptors));
        Object.assign(desc, descriptors);
      }
      for (let i = 0, l = keys.length; i < l; i++) {
        const prop = keys[i];
        if (isClass && prop === "constructor") continue;
        if (desc[prop].get) {
          Object.defineProperty(value, prop, {
            configurable: true,
            enumerable: desc[prop].enumerable,
            get: desc[prop].get!.bind(p)   // 将 getter 绑定到代理对象
          });
        }
      }
    }
  }
  return p;
}
```

`wrap()` 的惰性特性：
- 代理对象缓存在原始对象的 `$PROXY` 属性上，同一个对象只会创建一次代理。
- 只有在 `get` 拦截器中访问到嵌套对象时，才会递归调用 `wrap()` 创建子代理（见 `proxyTraps.get` 最后一行 `return isWrappable(value) ? wrap(value) : value`）。
- 对于具有自定义 getter 的属性（如 class 实例），将 getter 绑定到代理对象上，确保 getter 内的 `this` 访问能触发响应式追踪。

### 3.4 `unwrap()` 递归剥离代理

```ts
// packages/solid/store/src/store.ts:111-136
export function unwrap<T>(item: T, set?: Set<unknown>): T;
export function unwrap<T>(item: any, set = new Set()): T {
  let result, unwrapped, v, prop;
  if ((result = item != null && item[$RAW])) return result;  // 代理对象直接返回原始对象
  if (!isWrappable(item) || set.has(item)) return item;      // 不可包裹或已处理，原样返回

  if (Array.isArray(item)) {
    if (Object.isFrozen(item)) item = item.slice(0);
    else set.add(item);
    for (let i = 0, l = item.length; i < l; i++) {
      v = item[i];
      if ((unwrapped = unwrap(v, set)) !== v) item[i] = unwrapped;
    }
  } else {
    if (Object.isFrozen(item)) item = Object.assign({}, item);
    else set.add(item);
    const keys = Object.keys(item),
      desc = Object.getOwnPropertyDescriptors(item);
    for (let i = 0, l = keys.length; i < l; i++) {
      prop = keys[i];
      if (desc[prop].get) continue;  // 跳过 getter 属性
      v = item[prop];
      if ((unwrapped = unwrap(v, set)) !== v) item[prop] = unwrapped;
    }
  }
  return item;
}
```

`unwrap()` 通过检查 `$RAW` 符号属性识别代理对象，直接返回底层原始数据。对于非代理的普通对象，递归处理其嵌套属性。使用 `Set` 防止循环引用导致的无限递归。冻结的对象会被复制一份再处理。

### 3.5 `trackSelf()` 和 `ownKeys()` 在 `for...in` 遍历场景的追踪

```ts
// packages/solid/store/src/store.ts:165-172
export function trackSelf(target: StoreNode) {
  getListener() && getNode(getNodes(target, $NODE), $SELF)();
}

export function ownKeys(target: StoreNode) {
  trackSelf(target);
  return Reflect.ownKeys(target);
}
```

Proxy handler 中 `ownKeys` 拦截器指向 `ownKeys` 函数：

```ts
// packages/solid/store/src/store.ts:223
ownKeys: ownKeys,
```

当用户对 store 进行 `for...in` 遍历或 `Object.keys()` 操作时，会触发 `ownKeys` 拦截器，进而调用 `trackSelf()`。`trackSelf()` 在有 `Listener` 的情况下，读取（或创建）该对象的 `$SELF` 信号节点，从而建立依赖关系。

当后续通过 `setProperty()` 修改任意属性时，除了触发该属性自身的信号外，还会触发 `$SELF` 信号：

```ts
// packages/solid/store/src/store.ts:260
(node = nodes[$SELF]) && node.$();
```

这确保了依赖 `for...in` 遍历结果的计算节点能在新增/删除属性时被正确通知更新。同时，`$HAS` 信号（通过 `has` 拦截器）追踪 `in` 操作符的结果，`setProperty` 中也相应触发 `$HAS` 信号：

```ts
// packages/solid/store/src/store.ts:247-251
if (value === undefined) {
  delete state[property];
  if (state[$HAS] && state[$HAS][property] && prev !== undefined) state[$HAS][property].$();
} else {
  state[property] = value;
  if (state[$HAS] && state[$HAS][property] && prev === undefined) state[$HAS][property].$();
}
```

---

## 4. Suspense 的异步协调机制

### 4.1 Suspense 的计数器机制

`Suspense` 组件内部维护一个 `counter` 和 `store` 对象：

```ts
// packages/solid/src/render/Suspense.ts:124-143
export function Suspense(props: { fallback?: JSX.Element; children: JSX.Element }) {
  let counter = 0,
    show: Accessor<SuspenseListRegisteredState>,
    ctx: HydrationContext | undefined,
    p: Promise<any> | any,
    flicker: Accessor<void> | undefined,
    error: any;
  const [inFallback, setFallback] = createSignal<boolean>(false),
    SuspenseContext = getSuspenseContext(),
    store = {
      increment: () => {
        if (++counter === 1) setFallback(true);
      },
      decrement: () => {
        if (--counter === 0) setFallback(false);
      },
      inFallback,
      effects: [],
      resolved: false
    },
    owner = getOwner();
  // ...
}
```

`store` 通过 `SuspenseContext.Provider` 向子组件树提供：

```ts
// packages/solid/src/render/Suspense.ts:176-177
return createComponent(SuspenseContext.Provider, {
  value: store,
  // ...
});
```

`increment()` 和 `decrement()` 控制计数器：
- 当计数器从 0 变为 1（第一个异步资源开始加载），设置 `inFallback` 为 `true`。
- 当计数器从 1 变为 0（最后一个异步资源加载完成），设置 `inFallback` 为 `false`。

### 4.2 `createResource` 与 Suspense 边界的协作

`createResource` 内部通过 `getSuspenseContext()` 获取最近的 Suspense 边界，在资源读取和加载完成时操作计数器：

```ts
// packages/solid/src/reactive/signal.ts:669-687
function read() {
  const c = SuspenseContext && useContext(SuspenseContext),
    v = value(),
    err = error();
  if (err !== undefined && !pr) throw err;
  if (Listener && !Listener.user && c) {
    createComputed(() => {
      track();
      if (pr) {
        if (c.resolved && Transition && loadedUnderTransition) Transition.promises.add(pr);
        else if (!contexts.has(c)) {
          c.increment!();       // Promise 开始加载，计数器 +1
          contexts.add(c);
        }
      }
    });
  }
  return v;
}
```

当 `read()` 被调用时，如果当前有未完成的 Promise（`pr` 存在），且存在 Suspense 边界，则调用 `c.increment()`。

加载完成时，`completeLoad()` 负责递减计数器：

```ts
// packages/solid/src/reactive/signal.ts:659-667
function completeLoad(v: T | undefined, err: any) {
  runUpdates(() => {
    if (err === undefined) setValue(() => v);
    setState(err !== undefined ? "errored" : resolved ? "ready" : "unresolved");
    setError(err);
    for (const c of contexts.keys()) c.decrement!();  // 所有 Suspense 边界计数器 -1
    contexts.clear();
  }, false);
}
```

### 4.3 `resumeEffects()` 的作用

```ts
// packages/solid/src/reactive/signal.ts:1124-1127
export function resumeEffects(e: Computation<any>[]) {
  Effects!.push.apply(Effects, e);
  e.length = 0;
}
```

在 Suspense 组件的内容切换逻辑中：

```ts
// packages/solid/src/render/Suspense.ts:188-196
return createMemo((prev: JSX.Element) => {
  const inFallback = store.inFallback(),
    { showContent = true, showFallback = true } = show ? show() : {};
  if ((!inFallback || (p && p !== "$$f")) && showContent) {
    store.resolved = true;
    dispose && dispose();
    dispose = ctx = p = undefined;
    resumeEffects(store.effects);   // 恢复被延迟的 Effects
    return rendered();
  }
  // ...
});
```

为什么需要延迟 Effect？当 Suspense 处于 fallback 状态时，其内部的子组件树中的 Effect 不应该执行——因为 DOM 尚未渲染，执行 Effect 可能导致对不存在 DOM 元素的操作。`store.effects` 数组暂存了这些 Effect，当内容准备好显示时，通过 `resumeEffects()` 将它们推入全局 `Effects` 队列，在下一个更新周期中执行。

具体地，在 `runTop()` 函数中，如果计算节点属于一个尚未 resolved 的 Suspense，它会被推入 `suspense.effects` 而不是立即执行：

```ts
// packages/solid/src/reactive/signal.ts:1508
if (node.suspense && untrack(node.suspense.inFallback!)) return node.suspense.effects!.push(node);
```

### 4.4 SuspenseList 的渐进式显示控制

`SuspenseList` 通过 `revealOrder` 属性控制嵌套 Suspense 的显示顺序：

```ts
// packages/solid/src/render/Suspense.ts:35-110
export function SuspenseList(props: {
  children: JSX.Element;
  revealOrder: "forwards" | "backwards" | "together";
  tail?: "collapsed" | "hidden";
}) {
  let [wrapper, setWrapper] = createSignal(() => ({ inFallback: false })),
    show: Accessor<{ showContent: boolean; showFallback: boolean }>;
  const listContext = useContext(SuspenseListContext);
  const [registry, setRegistry] = createSignal<Accessor<boolean>[]>([]);
  // ...
  const resolved = createMemo<SuspenseListState>(
    (prev: Partial<SuspenseListState>) => {
      const reveal = props.revealOrder,
        tail = props.tail,
        { showContent = true, showFallback = true } = show ? show() : {},
        reg = registry(),
        reverse = reveal === "backwards";

      if (reveal === "together") {
        const all = reg.every(inFallback => !inFallback());
        const res: SuspenseListState = reg.map(() => ({
          showContent: all && showContent,
          showFallback
        })) as SuspenseListState;
        res.inFallback = !all;
        return res;
      }

      let stop = false;
      let inFallback = prev.inFallback as boolean;
      const res: SuspenseListState = [] as any;
      for (let i = 0, len = reg.length; i < len; i++) {
        const n = reverse ? len - i - 1 : i,
          s = reg[n]();
        if (!stop && !s) {
          res[n] = { showContent, showFallback };
        } else {
          const next = !stop;
          if (next) inFallback = true;
          res[n] = {
            showContent: next,
            showFallback: !tail || (next && tail === "collapsed") ? showFallback : false
          };
          stop = true;
        }
      }
      if (!stop) inFallback = false;
      res.inFallback = inFallback;
      return res;
    },
    { inFallback: false } as unknown as SuspenseListState
  );
  // ...
}
```

三种模式的实现逻辑：

- **`"together"`**：所有 Suspense 都加载完毕后才一起显示。`reg.every(inFallback => !inFallback())` 检查是否全部完成。
- **`"forwards"`**：按从前到后的顺序显示。遍历 `registry`，遇到第一个还在 loading 的 Suspense 时设置 `stop = true`，后续所有 Suspense 的 `showContent` 都为 `false`。
- **`"backwards"`**：按从后到前的顺序显示。索引 `n = len - i - 1` 反转遍历顺序，其余逻辑与 `forwards` 相同。

每个 Suspense 通过 `register` 方法加入 `registry`：

```ts
// packages/solid/src/render/Suspense.ts:95-103
register: (inFallback: Accessor<boolean>) => {
  let index: number;
  setRegistry(registry => {
    index = registry.length;
    return [...registry, inFallback];
  });
  return createMemo(() => resolved()[index], undefined, {
    equals: suspenseListEquals
  });
}
```

每个 Suspense 注册时返回一个 memo，该 memo 读取 `resolved` 计算结果中对应索引的 `{ showContent, showFallback }` 状态。`resolved` 是一个 `createMemo`，它会根据 `registry` 中各 Suspense 的 `inFallback` 状态和 `revealOrder` 配置动态计算每个位置应该显示内容还是 fallback。`suspenseListEquals` 确保只有 `showContent` 或 `showFallback` 真正变化时才触发下游更新：

```ts
// packages/solid/src/render/Suspense.ts:26-27
const suspenseListEquals = (a: SuspenseListRegisteredState, b: SuspenseListRegisteredState) =>
  a.showContent === b.showContent && a.showFallback === b.showFallback;
```

`tail` 选项控制未加载区域的 fallback 显示策略：
- 无 `tail`：未加载区域显示 fallback。
- `"collapsed"`：只有紧邻已显示内容的未加载区域显示 fallback，更远的隐藏。
- `"hidden"`：所有未加载区域都不显示 fallback。

最终在 Suspense 组件的渲染逻辑中，`show` 返回的状态决定了是否渲染内容或 fallback：

```ts
// packages/solid/src/render/Suspense.ts:189-207
const inFallback = store.inFallback(),
  { showContent = true, showFallback = true } = show ? show() : {};
if ((!inFallback || (p && p !== "$$f")) && showContent) {
  store.resolved = true;
  dispose && dispose();
  dispose = ctx = p = undefined;
  resumeEffects(store.effects);
  return rendered();
}
if (!showFallback) return;
if (dispose) return prev;
return createRoot(disposer => {
  dispose = disposer;
  // ...
  return props.fallback;
}, owner!);
```
