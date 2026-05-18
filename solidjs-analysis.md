# SolidJS 源码深度分析报告

本文档对 SolidJS 的核心响应式系统进行深入分析，涵盖信号系统、计算原语、Store 响应式实现以及 Suspense 异步协调机制。所有分析基于 `packages/solid/src/` 和 `packages/solid/store/src/` 目录下的源码。

---

## 1. 信号系统的依赖追踪与更新传播机制

### 1.1 依赖关系建立过程

#### 1.1.1 `readSignal()` 函数核心逻辑

当用户调用 `createSignal` 创建信号后，通过 `readSignal()` 建立依赖关系。该函数定义在 `packages/solid/src/reactive/signal.ts:1293-1330`：

```typescript
export function readSignal(this: SignalState<any> | Memo<any>) {
  const runningTransition = Transition && Transition.running;
  if (
    (this as Memo<any>).sources &&
    (runningTransition ? (this as Memo<any>).tState : (this as Memo<any>).state)
  ) {
    if ((runningTransition ? (this as Memo<any>).tState : (this as Memo<any>).state) === STALE)
      updateComputation(this as Memo<any>);
    else {
      const updates = Updates;
      Updates = null;
      runUpdates(() => lookUpstream(this as Memo<any>), false);
      Updates = updates;
    }
  }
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
  if (runningTransition && Transition!.sources.has(this)) return this.tValue;
  return this.value;
}
```

#### 1.1.2 双向依赖图的构成

三个核心数据结构构成了 SolidJS 的双向依赖图：

1. **`Listener`（当前活跃的计算节点）**：
   - 全局变量 `Listener` 指向当前正在执行的 `Computation`
   - 在 `runComputation()` 中设置：`Listener = node`（`signal.ts:1397`）
   - 当在 `createEffect` 内部读取信号时，`Listener` 指向该 Effect 的计算节点

2. **`SignalState.observers`**：
   - 定义于 `signal.ts:87`：`observers: Computation<any>[] | null`
   - 存储所有依赖该信号的计算节点（Effect/Memo）
   - 当信号值变化时，遍历此数组通知所有观察者

3. **`Computation.sources`**：
   - 定义于 `signal.ts:108`：`sources: SignalState<Next>[] | null`
   - 存储该计算节点所依赖的所有信号
   - 用于在重新执行时追踪上游信号状态

依赖关系建立流程：
- 当 Effect 执行时，`Listener` 被设置为该 Effect 的计算节点
- Effect 内部读取信号时，`readSignal()` 检测到 `Listener` 不为 null
- 将 `Listener` 添加到 `signal.observers`，同时将 `signal` 添加到 `Listener.sources`
- 形成双向引用：`signal.observers[i] === Listener` 且 `Listener.sources[j] === signal`

---

### 1.2 更新传播机制

#### 1.2.1 `writeSignal()` 与状态标记

`writeSignal()` 定义在 `signal.ts:1332-1367`，负责更新信号值并标记下游节点：

```typescript
export function writeSignal(node: SignalState<any> | Memo<any>, value: any, isComp?: boolean) {
  let current =
    Transition && Transition.running && Transition.sources.has(node) ? node.tValue : node.value;
  if (!node.comparator || !node.comparator(current, value)) {
    if (Transition) {
      const TransitionRunning = Transition.running;
      if (TransitionRunning || (!isComp && Transition.sources.has(node))) {
        Transition.sources.add(node);
        node.tValue = value;
      }
      if (!TransitionRunning) node.value = value;
    } else node.value = value;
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
        if (Updates!.length > 10e5) {
          Updates = [];
          if (IS_DEV) throw new Error("Potential Infinite Loop Detected.");
          throw new Error();
        }
      }, false);
    }
  }
  return value;
}
```

#### 1.2.2 `STALE` 与 `PENDING` 状态含义

| 状态 | 值 | 含义 | 设置时机 |
|------|----|------|----------|
| `STALE` | 1 | 节点已过期，需要重新执行 | 当上游信号更新时标记 |
| `PENDING` | 2 | 节点依赖的上游节点可能需要更新（递归传播） | `markDownstream()` 递归标记时 |

状态检查逻辑（`signal.ts:1506-1507`）：
```typescript
if ((runningTransition ? node.tState : node.state) === 0) return;
if ((runningTransition ? node.tState : node.state) === PENDING) return lookUpstream(node);
```

---

#### 1.2.3 `markDownstream()` 递归标记

`markDownstream()` 定义在 `signal.ts:1667-1679`，负责递归标记下游节点：

```typescript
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

关键行为：
- 只有纯计算节点（`pure: true`，如 Memo）有 `observers`
- 递归遍历观察者链，标记所有下游 Memo 节点为 `PENDING`
- 非纯计算节点（Effect）直接加入 `Effects` 队列

---

#### 1.2.4 批处理执行流程

##### `runUpdates()` - 入口

定义于 `signal.ts:1537-1553`：

```typescript
function runUpdates<T>(fn: () => T, init: boolean) {
  if (Updates) return fn();
  let wait = false;
  if (!init) Updates = [];
  if (Effects) wait = true;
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

- `Updates` 和 `Effects` 是全局队列，嵌套调用时直接执行
- `ExecCount` 用于标记更新轮次，避免重复执行

##### `completeUpdates()` - 完成阶段

定义于 `signal.ts:1555-1603`，核心执行顺序：

```typescript
function completeUpdates(wait: boolean) {
  if (Updates) {
    if (Scheduler && Transition && Transition.running) scheduleQueue(Updates);
    else runQueue(Updates);
    Updates = null;
  }
  if (wait) return;
  // ... Transition 处理逻辑 ...
  const e = Effects!;
  Effects = null;
  if (e.length) runUpdates(() => runEffects(e), false);
  // ...
}
```

关键设计：
1. **先执行 `Updates`（同步计算/Memo）**：通过 `runQueue()` → `runTop()` → `updateComputation()`
2. **再执行 `Effects`（用户 Effect）**：通过 `runEffects()` 执行用户回调
3. `wait` 参数用于 Transition 模式下延迟执行 Effects

##### `runQueue()` - 同步执行 Updates

定义于 `signal.ts:1605-1607`：

```typescript
function runQueue(queue: Computation<any>[]) {
  for (let i = 0; i < queue.length; i++) runTop(queue[i]);
}
```

##### `runTop()` - 递归执行祖先计算

定义于 `signal.ts:1504-1535`，确保计算节点按正确顺序执行：

```typescript
function runTop(node: Computation<any>) {
  const runningTransition = Transition && Transition.running;
  if ((runningTransition ? node.tState : node.state) === 0) return;
  if ((runningTransition ? node.tState : node.state) === PENDING) return lookUpstream(node);
  if (node.suspense && untrack(node.suspense.inFallback!)) return node.suspense.effects!.push(node);
  const ancestors = [node];
  while (
    (node = node.owner as Computation<any>) &&
    (!node.updatedAt || node.updatedAt < ExecCount)
  ) {
    if (runningTransition && Transition!.disposed.has(node)) return;
    if (runningTransition ? node.tState : node.state) ancestors.push(node);
  }
  for (let i = ancestors.length - 1; i >= 0; i--) {
    node = ancestors[i];
    if ((runningTransition ? node.tState : node.state) === STALE) {
      updateComputation(node);
    } else if ((runningTransition ? node.tState : node.state) === PENDING) {
      const updates = Updates;
      Updates = null;
      runUpdates(() => lookUpstream(node, ancestors[0]), false);
      Updates = updates;
    }
  }
}
```

`runTop()` 的核心逻辑：
1. 检查节点状态，`PENDING` 状态先检查上游
2. 向上遍历所有者链，收集需要更新的祖先节点
3. 从根到叶的顺序执行（确保依赖先更新）
4. 处理 Suspense 边界（fallback 中的 Effect 延迟执行）

---

## 2. Effect 与 Memo 的执行时序与调度策略

### 2.1 四种计算原语对比

| 原语 | 执行时机 | 队列 | pure | 用途 |
|------|----------|------|------|------|
| `createComputed` | 渲染前同步执行 | `Updates` | `true` | 写入其他响应式原语 |
| `createMemo` | 渲染前同步执行 | `Updates` | `true` | 派生值计算（类似 Vue computed） |
| `createRenderEffect` | 渲染阶段执行 | `Updates` | `false` | DOM 操作（元素创建、更新） |
| `createEffect` | 渲染后执行 | `Effects` | `false` | 用户逻辑（事件监听、生命周期） |

---

### 2.2 `Updates` 与 `Effects` 队列分离设计

#### 2.2.1 `createComputation()` 内部实现

定义于 `signal.ts:1432-1502`，是所有计算原语的共同基础：

```typescript
function createComputation<Next, Init = unknown>(
  fn: EffectFunction<Init | Next, Next>,
  init: Init,
  pure: boolean,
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
  // ... Transition 处理 ...
  if (Owner === null) { /* warn */ }
  else if (Owner !== UNOWNED) {
    if (Transition && Transition.running && (Owner as Memo<Init, Next>).pure) {
      if (!(Owner as Memo<Init, Next>).tOwned) (Owner as Memo<Init, Next>).tOwned = [c];
      else (Owner as Memo<Init, Next>).tOwned!.push(c);
    } else {
      if (!Owner.owned) Owner.owned = [c];
      else Owner.owned.push(c);
    }
  }
  // ...
  return c;
}
```

#### 2.2.2 同步计算与用户 Effect 的队列分离

**为什么同步计算放在 `Updates` 而用户 Effect 放在 `Effects`？**

1. **执行顺序保证**：
   - Memo/Computed 是纯派生值，被其他计算依赖
   - 必须先执行完所有 Memo，再执行用户 Effect
   - 否则 Effect 可能读取到过时的 Memo 值

2. **事务完整性**：
   - `Updates` 在一个批处理周期内全部完成
   - `Effects` 在 `completeUpdates()` 最后阶段执行
   - 确保所有数据准备就绪后再执行副作用

3. **错误隔离**：
   - `Updates` 出错时不执行 `Effects`
   - 避免副作用在数据不一致时执行

关键代码（`signal.ts:1555-1603`）：
```typescript
function completeUpdates(wait: boolean) {
  if (Updates) {
    if (Scheduler && Transition && Transition.running) scheduleQueue(Updates);
    else runQueue(Updates);
    Updates = null;
  }
  if (wait) return;
  // Effects 在 Updates 清空后执行
  const e = Effects!;
  Effects = null;
  if (e.length) runUpdates(() => runEffects(e), false);
}
```

---

### 2.3 Transition 状态下的调度策略变化

#### 2.3.1 `Scheduler` 变量与 `scheduleQueue()`

当启用调度器（`enableScheduling()`）且处于 Transition 状态时：

```typescript
export function enableScheduling(scheduler = requestCallback) {
  Scheduler = scheduler;
}
```

Transition 状态下，`completeUpdates()` 改用 `scheduleQueue()`：

```typescript
if (Scheduler && Transition && Transition.running) scheduleQueue(Updates);
else runQueue(Updates);
```

`scheduleQueue()` 定义于 `signal.ts:1609-1625`：

```typescript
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

关键变化：
- Transition 状态下 `Updates` 不立即执行
- 通过 `Scheduler` 异步调度，避免阻塞主线程
- 多个 Transition 计算可以被分批执行

---

### 2.4 协作式调度器（scheduler.ts）

#### 2.4.1 启用场景

调度器在以下场景被启用：
1. 用户调用 `enableScheduling()` 显式启用
2. 内部使用 `startTransition()` 启动异步更新
3. 默认使用 `requestCallback`（基于 MessageChannel）

#### 2.4.2 MessageChannel 实现的 `workLoop`

`scheduler.ts` 使用 `MessageChannel` 实现优先级调度：

```typescript
function setupScheduler() {
  const channel = new MessageChannel(),
    port1 = channel.port1 as MessagePortWithUnref,
    port = channel.port2 as MessagePortWithUnref;
  // ...
  scheduleCallback = () => port.postMessage(null);
  port1.onmessage = () => {
    if (scheduledCallback !== null) {
      const currentTime = performance.now();
      deadline = currentTime + yieldInterval;
      maxDeadline = currentTime + maxYieldInterval;
      try {
        const hasMoreWork = scheduledCallback(currentTime);
        if (!hasMoreWork) {
          scheduledCallback = null;
        } else port.postMessage(null);
      } catch (error) {
        port.postMessage(null);
        throw error;
      }
    }
  };
  // ...
}
```

#### 2.4.3 `shouldYieldToHost` 让出策略

```typescript
if (
  navigator &&
  (navigator as NavigatorScheduling).scheduling &&
  (navigator as NavigatorScheduling).scheduling.isInputPending
) {
  const scheduling = (navigator as NavigatorScheduling).scheduling;
  shouldYieldToHost = () => {
    const currentTime = performance.now();
    if (currentTime >= deadline) {
      if (scheduling.isInputPending!()) return true;
      return currentTime >= maxDeadline;
    } else return false;
  };
} else {
  shouldYieldToHost = () => performance.now() >= deadline;
}
```

让出策略逻辑：
1. **有 `isInputPending` 支持（现代浏览器）**：
   - 帧内时间未耗尽：不让出
   - 帧内时间耗尽但有用户输入：立即让出
   - 帧内时间耗尽但无用户输入：继续执行直到 `maxDeadline`

2. **无 `isInputPending` 支持**：
   - 简单基于时间判断，帧结束时让出

`workLoop` 执行逻辑（`scheduler.ts:155-177`）：
```typescript
function workLoop(initialTime: number) {
  let currentTime = initialTime;
  currentTask = taskQueue[0] || null;
  while (currentTask !== null) {
    if (currentTask.expirationTime > currentTime && shouldYieldToHost!()) {
      break;
    }
    // 执行任务...
  }
  return currentTask !== null;
}
```

---

## 3. Store 的深层 Proxy 响应式实现

### 3.1 Proxy Handler 设计

`packages/solid/store/src/store.ts:174-226` 定义了 Store 的 Proxy 拦截器：

```typescript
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
  // ... has, set, deleteProperty, ownKeys, getOwnPropertyDescriptor
};
```

---

### 3.2 细粒度响应式追踪机制

#### 3.2.1 `getNode()` - 惰性创建信号节点

`getNode()` 定义于 `store.ts:145-153`：

```typescript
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

关键特性：
- 每个被访问的属性创建独立的信号节点
- `DataNode` 同时作为 getter 和 setter：`(): any` 触发读取，`$(value)` 触发更新
- 使用 `equals: false` 确保每次赋值都触发更新

#### 3.2.2 `get` 拦截器的响应式流程

1. **访问 `store.a`**：
   - Proxy `get` 拦截器捕获访问
   - 调用 `getNodes(target, $NODE)` 获取/创建节点映射
   - 调用 `nodes[property]()` 触发 `readSignal` 建立依赖
   - `Listener`（如果存在）被添加到该信号的观察者列表

2. **深层嵌套访问 `store.a.b.c`**：
   - 每次属性访问都经过 `wrap()` 确保返回代理
   - 每层对象独立维护自己的 `$NODE` 映射
   - 实现"只有被访问的属性才创建信号"的惰性追踪

---

### 3.3 `wrap()` - 惰性代理包装

`wrap()` 定义于 `store.ts:49-84`：

```typescript
function wrap<T extends StoreNode>(value: T): T {
  let p = value[$PROXY];
  if (!p) {
    Object.defineProperty(value, $PROXY, { value: (p = new Proxy(value, proxyTraps)) });
    if (!Array.isArray(value)) {
      const keys = Object.keys(value),
        desc = Object.getOwnPropertyDescriptors(value),
        proto = Object.getPrototypeOf(value);

      const isClass = /* 判断是否为类实例 */;
      if (isClass) {
        // 处理类属性描述符...
        for (let i = 0, l = keys.length; i < l; i++) {
          const prop = keys[i];
          if (isClass && prop === "constructor") continue;
          if (desc[prop].get) {
            Object.defineProperty(value, prop, {
              configurable: true,
              enumerable: desc[prop].enumerable,
              get: desc[prop].get!.bind(p)
            });
          }
        }
      }
    }
  }
  return p;
}
```

惰性包装特性：
- 首次访问时才创建 Proxy
- `$PROXY` Symbol 缓存代理实例，避免重复创建
- 处理类实例的 getter 绑定

---

### 3.4 `unwrap()` - 递归剥离代理

`unwrap()` 定义于 `store.ts:110-136`：

```typescript
export function unwrap<T>(item: T, set?: Set<unknown>): T;
export function unwrap<T>(item: any, set = new Set()): T {
  let result, unwrapped, v, prop;
  if ((result = item != null && item[$RAW])) return result;
  if (!isWrappable(item) || set.has(item)) return item;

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
      if (desc[prop].get) continue;
      v = item[prop];
      if ((unwrapped = unwrap(v, set)) !== v) item[prop] = unwrapped;
    }
  }
  return item;
}
```

递归剥离特性：
- 支持数组和普通对象的递归剥离
- 使用 `set` 避免循环引用
- 冻结对象先克隆再处理

---

### 3.5 `setProperty()` - 精确更新触发

`setProperty()` 定义于 `store.ts:228-261`：

```typescript
export function setProperty(
  state: StoreNode,
  property: PropertyKey,
  value: any,
  deleting: boolean = false
): void {
  if (property === "__proto__") { /* warn & return */ }
  if (!deleting && state[property] === value) return;
  const prev = state[property],
    len = state.length;

  // ... dev hooks ...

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

关键行为：
1. **精确属性更新**：只触发变更属性的信号
2. **新增/删除属性检测**：通过 `$HAS` 节点触发更新
3. **数组长度处理**：数组长度变化时更新 `length` 节点
4. **`$SELF` 触发**：对象整体变更时触发 `$SELF` 信号

---

### 3.6 `trackSelf()` 与 `ownKeys()` - 遍历追踪

`trackSelf()` 和 `ownKeys()` 定义于 `store.ts:165-172`：

```typescript
export function trackSelf(target: StoreNode) {
  getListener() && getNode(getNodes(target, $NODE), $SELF)();
}

export function ownKeys(target: StoreNode) {
  trackSelf(target);
  return Reflect.ownKeys(target);
}
```

遍历追踪机制：
- `for...in` 和 `Object.keys()` 会触发 `ownKeys` 拦截器
- 触发 `$SELF` 信号的读取，建立依赖
- 当属性新增/删除时，`$SELF` 信号被 `setProperty()` 触发更新
- 确保遍历场景下的响应式正确性

---

## 4. Suspense 的异步协调机制

### 4.1 Suspense 组件核心机制

#### 4.1.1 计数器机制

`Suspense.ts:123-142` 定义了 Suspense 组件的核心状态：

```typescript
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

计数器逻辑：
- `counter` 追踪内部 Promise 数量
- `increment()`：counter 从 0→1 时切到 fallback
- `decrement()`：counter 从 1→0 时切回内容
- `store` 对象通过 Context 传递给内部组件

---

#### 4.1.2 `createResource` 与 Suspense 协作

`createResource` 内部（`signal.ts:669-687`）通过 `getSuspenseContext()` 获取边界：

```typescript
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
          c.increment!();
          contexts.add(c);
        }
      }
    });
  }
  return v;
}
```

协作流程：
1. Resource 开始加载时调用 `c.increment()`
2. Suspense 的 counter 从 0 变为 1，显示 fallback
3. Resource 加载完成时调用 `c.decrement()`
4. counter 从 1 变为 0，切回内容

---

#### 4.1.3 `resumeEffects()` - 恢复延迟 Effect

`resumeEffects()` 定义于 `signal.ts:1124-1127`：

```typescript
export function resumeEffects(e: Computation<any>[]) {
  Effects!.push.apply(Effects, e);
  e.length = 0;
}
```

Suspense 内部 Effect 延迟执行原因：
- fallback 显示期间，内部 Effect 不应执行
- Effect 被暂存到 `store.effects` 数组
- 内容恢复时，通过 `resumeEffects()` 将 Effect 推入队列
- 确保 Effect 只在内容真正显示时执行

关键调用点（`Suspense.ts:195`）：
```typescript
if ((!inFallback || (p && p !== "$$f")) && showContent) {
  store.resolved = true;
  dispose && dispose();
  dispose = ctx = p = undefined;
  resumeEffects(store.effects);
  return rendered();
}
```

---

### 4.2 多 Suspense 嵌套与 SuspenseList

#### 4.2.1 `revealOrder` 三种模式

`SuspenseList.ts:49-90` 实现了三种显示模式：

```typescript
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
```

三种模式对比：

| 模式 | 行为 | 效果 |
|------|------|------|
| `together` | 所有 Suspense 都完成后同时显示 | 全部显示或全部 fallback |
| `forwards` | 按注册顺序，先完成先显示 | 渐进式显示，前面先显示 |
| `backwards` | 按注册逆序，后完成先显示 | 尾部先显示（视觉更稳定） |

#### 4.2.2 `registry` + `resolved` memo 实现

1. **`registry`**：存储所有子 Suspense 的 `inFallback` signal
   - 通过 `listContext.register()` 注册
   - 每个子 Suspense 注册后获得一个 memo 访问器

2. **`resolved` memo**：根据 `revealOrder` 计算每个 Suspense 的显示状态
   - `together`：检查所有子项的 `inFallback`
   - `forwards/backwards`：遍历 `registry`，找到第一个未完成项
   - 返回每个子项的 `{ showContent, showFallback }` 状态

3. **嵌套支持**：SuspenseList 也可以嵌套，通过 `listContext.register()` 向上注册

---

## 附录：核心数据结构关系

### 依赖图结构

```
SignalState (signal)
  ├── observers: Computation[]  ←─── 引用
  └── observerSlots: number[]        │
                                     │
Computation (effect/memo)            │
  ├── sources: SignalState[]  ───────┘ （双向索引）
  ├── sourceSlots: number[]
  ├── state: 0 | 1 (STALE) | 2 (PENDING)
  └── pure: boolean (影响队列归属)
```

### Store 节点结构

```
StoreNode (raw object)
  ├── [$NODE]: DataNodes
  │   └── [property]: DataNode
  │       ├── (): any        ←─── getter 触发 readSignal
  │       └── $(value): void ←─── setter 触发 writeSignal
  ├── [$HAS]: DataNodes
  │   └── [property]: DataNode ←─── 追踪属性存在性
  └── [$SELF]: DataNode        ←─── 追踪对象整体遍历
```

### 执行队列流向

```
writeSignal()
  ↓
markDownstream() → 递归标记 PENDING
  ↓
Updates.push(o) 或 Effects.push(o)
  ↓
completeUpdates()
  ├─ runQueue(Updates)  → runTop() → updateComputation()
  └─ runEffects(Effects) → 用户回调执行
```
