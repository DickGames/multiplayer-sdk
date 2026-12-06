export interface SocketAttempt {
  attach(socket: WebSocket, handlers: { open(): void; message(event: MessageEvent): void; close?(event: CloseEvent): void }): void
  ready(): void
  stop(): void
  active(): boolean
  signal: AbortSignal
}
export function socketSession(options: {
  start(attempt: SocketAttempt): void | Promise<void>
  disconnected?(): void
  initialDelay?: number
  maxDelay?: number
  handshakeTimeout?: number
}): { connect(): void; stop(): void; readonly socket?: WebSocket }

type Pose = [number, number, number, number]
export function peerRoster<Id, Extra extends unknown[], Value>(options: {
  create(row: [Id, Pose, ...Extra]): Value
  update?(value: Value, row: [Id, Pose, ...Extra]): void
  remove?(value: Value): void
  smoothing: number
  snapDistance: number
  clock?:()=>number
}): {
  sync(rows: [Id, Pose, ...Extra][], serverMs?:number): void
  move(id: Id, goal: Pose): void
  forEach(visit: (id: Id, value: Value, pose: Pose) => void): void
  sample(dt: number, visit: (id: Id, pose: Pose, value: Value, goal: Pose) => void): void
  readonly size: number
}
export function signalChannel(options?:{retainMs?:number,clock?:()=>number}): {
  queue(code: string, target?: number, invite?: number): boolean
  packet<T>(pose: T): T | {pose: T, code: string, target: number, invite?: number}
  receive(id: number, signal: readonly [number,string,number] | null): boolean
  remove(id: number): void
  reset(): void
}

/** One decoder per ordered connection. Treat nested values as immutable. */
export function rowStream(): {
  reset(): void
  read(packet: unknown): readonly (readonly unknown[])[]
}
export function startSnapshotSender(socket: WebSocket, sample:()=>{data:string,idleKey?:string|null},
  options?:{signal?:AbortSignal,period?:number,heartbeat?:number,highWater?:number}):()=>void
export function nearbySelection(limit:number,margin?:number):
  (rows:[number,number][],priority?:number[])=>Set<number>
