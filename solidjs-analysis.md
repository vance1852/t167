# SolidJS 源码深度分析

## 1. 信号系统的依赖追踪与更新传播机制

### 1.1 依赖关系建立

当用户调用 `createSignal` 创建信号并在 `createEffect` 中读取时，SolidJS 通过 `readSignal()` 函数建立双向依赖关系。核心在于三个关键概念的协作：

**`Listener`（当前活跃的计算节点）**：这是一个全局变量，指向当前正在执行的计算（Effect、Computed 或 Memo）。当计算执行时，`Listener` 被设置为该计算节点，执行完毕后恢复原值。

```typescript
// packages/solid/src/reactive/signal.ts:58
let Listener: Computation<any> | null = null;
```

**`SignalState.observers`**：每个信号维护一个观察者数组，记录所有依赖该信号的计算节点。

```typescript
// packages/solid/src/reactive/signal.ts:85-88
export interface SignalState<T> extends SourceMapValue {
  value: T;
  observers: Computation<any>[] | null;
  observerSlots: number[] | null;
  // ...
}
```

**`Computation.sources`**：每个计算节点维护一个源数组，记录它所依赖的所有信号。

```typescript
// packages/solid/src/reactive/signal.ts:104-109
export interface Computation<Init, Next extends Init = Init> extends Owner {
  fn: EffectFunction<Init, Next>;
  state: ComputationState;
  sources: SignalState<Next>[] | null;
  sourceSlots: number[] | null;
  // ...
}
```

**`readSignal()` 中的依赖建立逻辑**：

```typescript
// packages/solid/src/reactive/signal.ts:1293-1330
export function readSignal(this: SignalState<any> | Memo<any>) {
  // ... 状态检查和更新逻辑
  if (Listener) {
    const observers = this.observers;
    if (!observers || observers[observers.length - 1] !== Listener) {
      const sSlot = observers ? observers.length : 0;
      // 1. 将当前信号添加到 Listener 的 sources 数组
      if (!Listener.sources) {
        Listener.sources = [this];
        Listener.sourceSlots = [sSlot];
      } else {
        Listener.sources.push(this);
        Listener.sourceSlots!.push(sSlot);
      }
      // 2. 将 Listener 添加到当前信号的 observers 数组
      if (!observers) {
        this.observers = [Listener];
        this.observerSlots = [Listener.sources.length - 1];
      } else {
        observers.push(Listener);
        this.observerSlots!.push(Listener.sources.length - 1);
      }
    }
  }
  return this.value;
}
```

这样就形成了**双向依赖图**：
- 信号 → 观察者（observers）：信号知道谁依赖它
- 计算 → 源（sources）：计算知道它依赖谁

### 1.2 状态标记：STALE 与 PENDING

SolidJS 使用两种状态标记来优化更新传播：

```typescript
// packages/solid/src/reactive/signal.ts:42-43
const STALE = 1;
const PENDING = 2;
```

- **`STALE` (1)**：节点的值已过期，需要重新计算。直接依赖被修改的节点会被标记为 `STALE`。
- **`PENDING` (2)**：节点的某个依赖可能已过期，但尚未确定是否需要重新计算。间接下游节点会被标记为 `PENDING`。

### 1.3 更新传播：`markDownstream()` 递归标记

当信号值被 `writeSignal()` 更新时，通过 `markDownstream()` 递归标记所有下游节点：

```typescript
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

**关键特性**：
- 直接观察者被标记为 `STALE`（在 `writeSignal` 中设置）
- 间接下游被标记为 `PENDING`
- 纯计算（`pure: true`）放入 `Updates` 队列，用户 Effect 放入 `Effects` 队列

### 1.4 批处理执行流程

更新传播采用批处理模式，核心流程为 `runUpdates()` → `completeUpdates()` → `runQueue()`：

```typescript
// packages/solid/src/reactive/signal.ts:1537-1553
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
    // ... 错误处理
  }
}
```

```typescript
// packages/solid/src/reactive/signal.ts:1555-1603
function completeUpdates(wait: boolean) {
  if (Updates) {
    if (Scheduler && Transition && Transition.running) scheduleQueue(Updates);
    else runQueue(Updates);
    Updates = null;
  }
  if (wait) return;
  // ... Transition 处理
  const e = Effects!;
  Effects = null;
  if (e.length) runUpdates(() => runEffects(e), false);
  // ...
}
```

```typescript
// packages/solid/src/reactive/signal.ts:1605-1607
function runQueue(queue: Computation<any>[]) {
  for (let i = 0; i < queue.length; i++) runTop(queue[i]);
}
```

`runTop()` 函数确保从根节点开始执行，避免重复计算：

```typescript
// packages/solid/src/reactive/signal.ts:1504-1535
function runTop(node: Computation<any>) {
  // ... 状态检查
  const ancestors = [node];
  // 向上查找最顶层需要更新的祖先
  while (
    (node = node.owner as Computation<any>) &&
    (!node.updatedAt || node.updatedAt < ExecCount)
  ) {
    if (runningTransition ? node.tState : node.state) ancestors.push(node);
  }
  // 从顶向下执行
  for (let i = ancestors.length - 1; i >= 0; i--) {
    node = ancestors[i];
    if ((runningTransition ? node.tState : node.state) === STALE) {
      updateComputation(node);
    } else if ((runningTransition ? node.tState : node.state) === PENDING) {
      // 向上游检查是否真的需要更新
      runUpdates(() => lookUpstream(node, ancestors[0]), false);
    }
  }
}
```

---

## 2. Effect 与 Memo 的执行时序与调度策略

### 2.1 四种计算原语的执行时机

SolidJS 提供四种计算原语，它们的执行时机和行为各不相同：

| 原语 | 执行时机 | 纯计算 | 典型用途 |
|------|---------|--------|---------|
| `createComputed` | 同步立即执行，在渲染前 | 是 | 写入其他响应式原语 |
| `createRenderEffect` | 渲染阶段执行，DOM 创建/更新时 | 否 | DOM 操作，在布局前 |
| `createEffect` | 渲染后异步执行 | 否 | 用户副作用，如 API 调用 |
| `createMemo` | 懒执行，被读取时才计算 | 是 | 派生状态缓存 |

这些差异体现在 `createComputation()` 的调用参数中：

```typescript
// packages/solid/src/reactive/signal.ts:298-306
export function createComputed<Next, Init>(
  fn: EffectFunction<Init | Next, Next>,
  value?: Init,
  options?: EffectOptions
): void {
  const c = createComputation(fn, value!, true, STALE, IS_DEV ? options : undefined);
  if (Scheduler && Transition && Transition.running) Updates!.push(c);
  else updateComputation(c);
}
```

```typescript
// packages/solid/src/reactive/signal.ts:360-371
export function createEffect<Next, Init>(
  fn: EffectFunction<Init | Next, Next>,
  value?: Init,
  options?: EffectOptions & { render?: boolean }
): void {
  runEffects = runUserEffects;
  const c = createComputation(fn, value!, false, STALE, IS_DEV ? options : undefined),
    s = SuspenseContext && useContext(SuspenseContext);
  if (s) c.suspense = s;
  if (!options || !options.render) c.user = true;
  Effects ? Effects.push(c) : updateComputation(c);
}
```

```typescript
// packages/solid/src/reactive/signal.ts:442-465
export function createMemo<Next extends Prev, Init, Prev>(
  fn: EffectFunction<Init | Prev, Next>,
  value?: Init,
  options?: MemoOptions<Next>
): Accessor<Next> {
  // ...
  const c: Partial<Memo<Init, Next>> = createComputation(
    fn,
    value!,
    true,  // pure: true
    0,     // state: 0 (不立即执行)
    IS_DEV ? options : undefined
  ) as Partial<Memo<Init, Next>>;
  // ...
  return readSignal.bind(c as Memo<Init, Next>);
}
```

### 2.2 Updates 与 Effects 队列分离设计

**为什么同步计算放在 `Updates` 而用户 Effect 放在 `Effects`？**

```typescript
// packages/solid/src/reactive/signal.ts:59-60
let Updates: Computation<any>[] | null = null;
let Effects: Computation<any>[] | null = null;
```

分离原因：
1. **依赖顺序保证**：纯计算（`Updates`）可能相互依赖，必须在 Effects 执行前全部完成，确保 Effect 读取到最新状态
2. **避免中间状态**：防止 Effect 观察到不一致的中间状态
3. **性能优化**：纯计算可以被调度和去重，而用户 Effect 通常有副作用需要按顺序执行

**执行顺序保证**：

```typescript
// packages/solid/src/reactive/signal.ts:1555-1600
function completeUpdates(wait: boolean) {
  // 先清空 Updates
  if (Updates) {
    if (Scheduler && Transition && Transition.running) scheduleQueue(Updates);
    else runQueue(Updates);
    Updates = null;
  }
  if (wait) return;
  // ... 再清空 Effects
  const e = Effects!;
  Effects = null;
  if (e.length) runUpdates(() => runEffects(e), false);
}
```

### 2.3 Transition 状态下的调度策略

当处于 Transition 状态时，调度策略发生变化：

```typescript
// packages/solid/src/reactive/signal.ts:117-127
export interface TransitionState {
  sources: Set<SignalState<any>>;
  effects: Computation<any>[];
  promises: Set<Promise<any>>;
  disposed: Set<Computation<any>>;
  queue: Set<Computation<any>>;
  scheduler?: (fn: () => void) => unknown;
  running: boolean;
  done?: Promise<void>;
  resolve?: () => void;
}
```

`scheduleQueue()` 函数实现了时间切片调度：

```typescript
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

**关键变化**：
- 更新不立即执行，而是通过 `Scheduler` 调度
- 使用 `Set` 去重，避免同一节点被多次调度
- 每个任务独立调度，允许让出主线程

### 2.4 协作式调度器（scheduler.ts）

调度器基于 `MessageChannel` 实现，在以下场景启用：
- 调用 `enableScheduling()` 后
- 当 `Scheduler` 变量被设置且 `Transition.running` 为 true 时

**核心工作循环**：

```typescript
// packages/solid/src/reactive/scheduler.ts:155-177
function workLoop(initialTime: number) {
  let currentTime = initialTime;
  currentTask = taskQueue[0] || null;
  while (currentTask !== null) {
    if (currentTask.expirationTime > currentTime && shouldYieldToHost!()) {
      // 任务未过期，但已达到截止时间，让出主线程
      break;
    }
    const callback = currentTask.fn;
    if (callback !== null) {
      currentTask.fn = null;
      const didUserCallbackTimeout = currentTask.expirationTime <= currentTime;
      callback(didUserCallbackTimeout);
      currentTime = performance.now();
      if (currentTask === taskQueue[0]) {
        taskQueue.shift();
      }
    } else taskQueue.shift();
    currentTask = taskQueue[0] || null;
  }
  return currentTask !== null;
}
```

**`shouldYieldToHost` 策略**：

```typescript
// packages/solid/src/reactive/scheduler.ts:63-95
if (
  navigator &&
  (navigator as NavigatorScheduling).scheduling &&
  (navigator as NavigatorScheduling).scheduling.isInputPending
) {
  const scheduling = (navigator as NavigatorScheduling).scheduling;
  shouldYieldToHost = () => {
    const currentTime = performance.now();
    if (currentTime >= deadline) {
      // 有用户输入待处理时让出
      if (scheduling.isInputPending!()) {
        return true;
      }
      // 达到最大让出间隔（300ms）时强制让出
      return currentTime >= maxDeadline;
    } else {
      return false;
    }
  };
} else {
  // 不支持 isInputPending 时，每 5ms 让出一次
  shouldYieldToHost = () => performance.now() >= deadline;
}
```

调度参数：
- `yieldInterval = 5`：每次任务执行最多 5ms
- `maxYieldInterval = 300`：最长连续执行 300ms 后必须让出

---

## 3. Store 的深层 Proxy 响应式实现

### 3.1 Proxy Handler 与属性级信号

`createStore` 返回的 store 对象是一个深层嵌套的 Proxy，每个被访问的属性都会创建独立的信号节点。

**核心数据结构**：

```typescript
// packages/solid/store/src/store.ts:6-9
export const $RAW = Symbol("store-raw"),
  $NODE = Symbol("store-node"),
  $HAS = Symbol("store-has"),
  $SELF = Symbol("store-self");
```

```typescript
// packages/solid/store/src/store.ts:16-20
type DataNode = {
  (): any;
  $(value?: any): void;
};
export type DataNodes = Record<PropertyKey, DataNode | undefined>;
```

`DataNode` 本质上是一个包装了 `createSignal` 的结构，`()` 是 getter，`$()` 是 setter。

### 3.2 `get` 拦截器：惰性信号创建

```typescript
// packages/solid/store/src/store.ts:174-197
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

**关键逻辑**：
1. `getNodes(target, $NODE)` 获取或创建当前对象的信号节点映射
2. `getNode(nodes, property, value)` 为具体属性创建信号（惰性创建）
3. 调用 `readSignal()` 建立依赖追踪
4. 如果属性值是可包装对象（嵌套对象/数组），通过 `wrap()` 返回子 Proxy

`getNode` 实现：

```typescript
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

### 3.3 `set` 拦截器与 `setProperty`

Store 的直接赋值被禁止（开发模式警告），必须通过 `setStore` 函数更新。`setProperty` 是实际的更新函数：

```typescript
// packages/solid/store/src/store.ts:228-261
export function setProperty(
  state: StoreNode,
  property: PropertyKey,
  value: any,
  deleting: boolean = false
): void {
  // ...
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

**更新触发流程**：
1. 更新原始对象的属性值
2. 触发 `$HAS` 节点（用于 `in` 操作符追踪）
3. 通过 `node.$()` 调用 `writeSignal` 触发该属性信号的更新
4. 数组特殊处理：长度变化时触发所有被删除索引和 `length` 属性的更新
5. 触发 `$SELF` 节点（用于对象整体追踪）

### 3.4 `wrap()`：惰性代理包装

`wrap()` 函数实现了嵌套对象的惰性代理包装，只有在属性被访问时才创建子代理：

```typescript
// packages/solid/store/src/store.ts:49-84
function wrap<T extends StoreNode>(value: T): T {
  let p = value[$PROXY];
  if (!p) {
    Object.defineProperty(value, $PROXY, { value: (p = new Proxy(value, proxyTraps)) });
    if (!Array.isArray(value)) {
      const keys = Object.keys(value),
        desc = Object.getOwnPropertyDescriptors(value),
        proto = Object.getPrototypeOf(value);

      // 类实例特殊处理...
      
      for (let i = 0, l = keys.length; i < l; i++) {
        const prop = keys[i];
        // ... getter 处理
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
  return p;
}
```

**惰性特性**：
- 只有当属性被 `get` 访问时，才会调用 `wrap(value)` 创建子 Proxy
- 未访问的嵌套对象不会被代理，节省内存
- 代理通过 `$PROXY` 符号缓存，避免重复创建

### 3.5 `unwrap()`：递归剥离代理

```typescript
// packages/solid/store/src/store.ts:110-136
export function unwrap<T>(item: any, set = new Set()): T {
  let result, unwrapped, v, prop;
  if ((result = item != null && item[$RAW])) return result;
  if (!isWrappable(item) || set.has(item)) return item;

  if (Array.isArray(item)) {
    // 数组递归 unwrap
    for (let i = 0, l = item.length; i < l; i++) {
      v = item[i];
      if ((unwrapped = unwrap(v, set)) !== v) item[i] = unwrapped;
    }
  } else {
    // 对象递归 unwrap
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

### 3.6 `trackSelf()` 与 `ownKeys()`：遍历追踪

为了支持 `for...in` 遍历和新增/删除属性的追踪，SolidJS 使用 `$SELF` 特殊节点：

```typescript
// packages/solid/store/src/store.ts:165-172
export function trackSelf(target: StoreNode) {
  getListener() && getNode(getNodes(target, $NODE), $SELF)();
}

export function ownKeys(target: StoreNode) {
  trackSelf(target);
  return Reflect.ownKeys(target);
}
```

**工作原理**：
1. `for...in` 遍历会调用 Proxy 的 `ownKeys` 陷阱
2. `ownKeys` 调用 `trackSelf(target)` 读取 `$SELF` 信号
3. 当对象结构变化（新增/删除属性）时，`setProperty` 会触发 `$SELF` 信号更新
4. 依赖 `$SELF` 的计算会重新执行，从而重新遍历对象

此外，`has` 陷阱用于追踪 `in` 操作符：

```typescript
// packages/solid/store/src/store.ts:199-211
has(target, property) {
  if (
    property === $RAW ||
    property === $PROXY ||
    property === $TRACK ||
    property === $NODE ||
    property === $HAS ||
    property === "__proto__"
  )
    return true;
  getListener() && getNode(getNodes(target, $HAS), property)();
  return property in target;
}
```

---

## 4. Suspense 的异步协调机制

### 4.1 Suspense 核心：计数器机制

`Suspense` 组件通过一个简单的计数器机制来跟踪待处理的资源：

```typescript
// packages/solid/src/render/Suspense.ts:123-142
export function Suspense(props: { fallback?: JSX.Element; children: JSX.Element }) {
  let counter = 0;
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
    };
  // ...
}
```

`store` 对象作为 Context 传递给后代，提供：
- `increment()`：资源开始加载时调用，计数器从 0→1 时显示 fallback
- `decrement()`：资源加载完成时调用，计数器从 1→0 时隐藏 fallback
- `inFallback`：响应式信号，表示是否处于 fallback 状态
- `effects`：存储需要延迟执行的 Effect

### 4.2 `createResource` 与 Suspense 的协作

`createResource` 在 `signal.ts` 中实现，它通过 `getSuspenseContext()` 获取最近的 Suspense 边界：

```typescript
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
          c.increment!();
          contexts.add(c);
        }
      }
    });
  }
  return v;
}
```

**关键逻辑**：
1. 资源被读取时，如果处于 Suspense 上下文内，创建一个计算来跟踪加载状态
2. 当 Promise 待处理（`pr` 存在）时，调用 `c.increment()` 增加计数器
3. 加载完成后在 `loadEnd()` → `completeLoad()` 中调用 `c.decrement()`

```typescript
// packages/solid/src/reactive/signal.ts:659-667
function completeLoad(v: T | undefined, err: any) {
  runUpdates(() => {
    if (err === undefined) setValue(() => v);
    setState(err !== undefined ? "errored" : resolved ? "ready" : "unresolved");
    setError(err);
    for (const c of contexts.keys()) c.decrement!();
    contexts.clear();
  }, false);
}
```

### 4.3 `resumeEffects`：延迟执行的 Effect

当 Suspense 处于 fallback 状态时，内部的 Effect 会被延迟执行：

```typescript
// packages/solid/src/reactive/signal.ts:1508
function runTop(node: Computation<any>) {
  // ...
  if (node.suspense && untrack(node.suspense.inFallback!)) return node.suspense.effects!.push(node);
  // ...
}
```

Effect 被暂存到 `store.effects` 数组中，而不是立即执行。当 Suspense 切换回内容显示时，通过 `resumeEffects` 恢复执行：

```typescript
// packages/solid/src/render/Suspense.ts:188-197
return createMemo((prev: JSX.Element) => {
  const inFallback = store.inFallback(),
    { showContent = true, showFallback = true } = show ? show() : {};
  if ((!inFallback || (p && p !== "$$f")) && showContent) {
    store.resolved = true;
    dispose && dispose();
    dispose = ctx = p = undefined;
    resumeEffects(store.effects);  // 恢复执行延迟的 Effect
    return rendered();
  }
  // ...
});
```

```typescript
// packages/solid/src/reactive/signal.ts:1124-1127
export function resumeEffects(e: Computation<any>[]) {
  Effects!.push.apply(Effects, e);
  e.length = 0;
}
```

**为什么需要延迟 Effect？**
- 避免在 fallback 显示期间执行可能操作 DOM 的 Effect
- 确保 Effect 只在实际内容渲染后执行
- 防止资源加载过程中产生不必要的副作用

### 4.4 SuspenseList 的渐进式显示控制

`SuspenseList` 用于控制多个嵌套 Suspense 的显示顺序，支持三种模式：

- `"forwards"`：从前到后依次显示
- `"backwards"`：从后到前依次显示  
- `"together"`：全部完成后一起显示

**核心实现**：

```typescript
// packages/solid/src/render/Suspense.ts:49-90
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

**注册机制**：

```typescript
// packages/solid/src/render/Suspense.ts:95-104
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

**工作原理**：
1. 每个子 Suspense 通过 `register` 注册自己的 `inFallback` 访问器
2. `resolved` memo 计算每个 Suspense 的显示状态
3. `"forwards"` 模式：遇到第一个加载中的 Suspense 后，后面的都不显示内容
4. `"backwards"` 模式：反向遍历，遇到第一个加载中的后，前面的都不显示
5. `"together"` 模式：只有全部完成才显示内容
6. `tail` 选项控制后续 fallback 的显示（`"collapsed"` 只显示第一个，`"hidden"` 全部隐藏）
