// taskkit.ts
import { sql } from "drizzle-orm";
import type { InferSelectModel } from "drizzle-orm";
import { tasks, taskTypeEnum } from "./db/schema";
import { db, pool } from "./db/db"

// --- Task Definition System ---

/**
 * Extract the valid task type strings from the pgEnum
 */
export type ValidTaskType = typeof taskTypeEnum.enumValues[number];

/**
 * Define a task type with its payload structure
 * Type must be one of the valid enum values from the database
 */
export interface TaskDef<Type extends ValidTaskType = ValidTaskType, Payload = unknown> {
  type: Type;
  payload: Payload;
}

/**
 * Extract task type from a TaskDef
 */
export type TaskType<T extends TaskDef> = T["type"];

/**
 * Extract payload type from a TaskDef
 */
export type TaskPayload<T extends TaskDef> = T["payload"];

/**
 * Handler function for a specific task type
 */
export type TaskHandler<T extends TaskDef> = (
  payload: TaskPayload<T>,
  context: { task: TaskRow; signal: AbortSignal }
) => Promise<void>;

/**
 * Type-safe handler registry
 */
export type HandlerRegistry<Tasks extends TaskDef> = {
  [K in TaskType<Tasks>]: TaskHandler<Extract<Tasks, { type: K }>>;
};

// --- Types
export type TaskRow = InferSelectModel<typeof tasks>;

// --- Postgres executor (using raw pool for parameterized queries)
const exec = {
  query: async <T = any>(q: string, params: unknown[] = []): Promise<T[]> => {
    const res = await pool.query(q, params);
    return res.rows as T[];
  },
};


// --- Store
export const store = {
  enqueue: async <T extends TaskDef>(
    task: {
      type: TaskType<T>;
      payload: TaskPayload<T>;
      runAt?: Date;
      uniqueKey?: string | null;
    }
  ): Promise<TaskRow | null> => {
    const rows = await exec.query<TaskRow>(
      `INSERT INTO tasks(type,payload,run_at,unique_key)
       VALUES ($1,$2,COALESCE($3, now()),$4)
       ON CONFLICT (unique_key) WHERE unique_key IS NOT NULL DO NOTHING
       RETURNING *`,
      [task.type, task.payload, task.runAt ?? null, task.uniqueKey ?? null]
    );
    return rows[0] ?? null;
  },

  dequeueAndLease: async (workerId: string, limit: number, leaseMs: number) => {
    return exec.query<TaskRow>(
      `WITH cte AS (
         SELECT id
         FROM tasks
         WHERE status='queued' AND run_at <= now()
         ORDER BY run_at, id
         FOR UPDATE SKIP LOCKED
         LIMIT $1
       )
       UPDATE tasks t
       SET status='processing',
           worker_id=$2,
           lease_until=now()+($3||' milliseconds')::interval
       FROM cte
       WHERE t.id = cte.id
       RETURNING t.*`,
      [limit, workerId, leaseMs]
    );
  },

  ack: async (id: number, workerId: string) => {
    await exec.query(`UPDATE tasks SET status='done' WHERE id=$1 AND worker_id=$2`, [id, workerId]);
  },

  failAndRetry: async (id: number, workerId: string, next: Date) => {
    await exec.query(
      `UPDATE tasks
         SET status='queued', attempt=attempt+1, run_at=$3,
             worker_id=NULL, lease_until=NULL
       WHERE id=$1 AND worker_id=$2`,
      [id, workerId, next]
    );
  },

  requeueExpiredLeases: async () => {
    await exec.query(
      `UPDATE tasks
         SET status='queued', worker_id=NULL, lease_until=NULL
       WHERE status='processing' AND lease_until < now()
       RETURNING id`
    );
  },
};

// --- Concurrency Limiter (Semaphore)
/**
 * Creates a semaphore that limits concurrent operations.
 *
 * KEY INSIGHT: Tasks run concurrently because the dispatcher doesn't await them!
 * The dispatcher calls `limiter(async () => {...})` multiple times without awaiting.
 * Each call to limiter() returns a Promise that runs in the background.
 *
 * Example with maxConcurrent=2:
 * ┌─────────────────────────────────────────────────────────────┐
 * │ Dispatcher loop calls:                                      │
 * │   limiter(() => processTask1())  ← Returns promise, runs   │
 * │   limiter(() => processTask2())  ← Returns promise, runs   │
 * │   limiter(() => processTask3())  ← Waits (activeCount=2)   │
 * │   limiter(() => processTask4())  ← Waits (activeCount=2)   │
 * │                                                             │
 * │ When task1 finishes:                                        │
 * │   activeCount becomes 1, task3 gets woken up and starts    │
 * └─────────────────────────────────────────────────────────────┘
 *
 * How it works:
 * 1. If under capacity: immediately acquire slot and start running
 * 2. If at capacity: wait in queue until someone releases a slot
 * 3. On finish: release slot and wake up next waiter
 */
function createLimiter(maxConcurrent: number) {
  let activeCount = 0;
  const waitingQueue: Array<() => void> = [];

  const run = async <T>(fn: () => Promise<T>): Promise<T> => {
    // PHASE 1: Wait for a free slot (if needed)
    if (activeCount >= maxConcurrent) {
      await new Promise<void>((wakeMe) => {
        waitingQueue.push(wakeMe); // "Wake me when there's space"
      });
    }

    // PHASE 2: Acquire slot and run
    activeCount++;
    try {
      // This await happens INSIDE this limiter call's promise
      // Other limiter() calls are running their own fn() concurrently
      return await fn();
    } finally {
      // PHASE 3: Release slot and wake next waiter
      activeCount--;
      const nextWaiting = waitingQueue.shift();
      if (nextWaiting) {
        nextWaiting(); // Wake up! There's space now
      }
    }
  };

  return {
    run,
    /** Total tasks (active + waiting) */
    getTotalQueued: () => activeCount + waitingQueue.length,
  };
}

// --- Dispatcher
export function startDispatcher<Tasks extends TaskDef>(options: {
  workerId?: string;
  concurrency?: number;
  pollMs?: number;
  leaseMs?: number;
  /** Don't fetch more tasks if queue exceeds this (default: 2x concurrency) */
  maxQueuedMultiplier?: number;
  handlers: HandlerRegistry<Tasks>;
}) {
  const workerId = options.workerId ?? `worker-${process.pid}`;
  const concurrency = options.concurrency ?? 32;
  const pollMs = options.pollMs ?? 200;
  const leaseMs = options.leaseMs ?? 30_000;
  const maxQueued = concurrency * (options.maxQueuedMultiplier ?? 2);

  const limiter = createLimiter(concurrency);
  let running = true;

  const loop = (async () => {
    while (running) {
      await store.requeueExpiredLeases();

      // Skip fetching if we already have too many tasks queued
      const currentQueued = limiter.getTotalQueued();
      if (currentQueued >= maxQueued) {
        await new Promise((r) => setTimeout(r, pollMs));
        continue; // Skip to next iteration
      }

      const batch = await store.dequeueAndLease(workerId, concurrency, leaseMs);

      // IMPORTANT: We're NOT awaiting limiter.run() here!
      // This allows multiple tasks to run concurrently.
      // The limiter handles coordination internally.
      for (const task of batch) {
        limiter.run(async () => {  // ← Fire and forget! No await here
          const ctrl = new AbortController();
          try {
            const handler = options.handlers[task.type as TaskType<Tasks>];
            if (!handler) throw new Error(`no handler for ${task.type}`);
            await handler(task.payload, { task, signal: ctrl.signal });
            await store.ack(task.id as number, workerId);
          } catch (_e) {
            const backoff = Math.min(60_000, 500 * 2 ** (task.attempt ?? 0)) + Math.floor(Math.random() * 200);
            const next = new Date(Date.now() + backoff);
            await store.failAndRetry(task.id as number, workerId, next);
          }
        });
      }

      await new Promise((r) => setTimeout(r, pollMs));
    }
  })();

  return {
    stop: async () => { running = false; await loop; },
  };
}

// --- Example Usage (Module-based Organization) ---
/*

STEP 1: Add your task types to the pgEnum in src/db/schema.ts
──────────────────────────────────────────────────────────────
export const taskTypeEnum = pgEnum("task_type", [
  "email-postmark",
  "email-sendgrid",
  "process-image",
  "create-thumbnail",
  // Add new types here as you add modules
]);

STEP 2: Create task modules (organize by domain)
─────────────────────────────────────────────────

// tasks/email.ts
// ─────────────────────────────────────────────────────────────
import type { TaskDef, TaskHandler, HandlerRegistry } from "./taskkit";

// Define all email-related task types
export type EmailPostmarkTask = TaskDef<"email-postmark", {
  to: string;
  subject: string;
  body: string;
}>;

export type EmailSendgridTask = TaskDef<"email-sendgrid", {
  to: string[];
  templateId: string;
  data: Record<string, unknown>;
}>;

// Union of all email tasks
export type EmailTasks = EmailPostmarkTask | EmailSendgridTask;

// Export handlers for this module
export const emailHandlers = {
  "email-postmark": async (payload, { task, signal }) => {
    console.log(`Sending via Postmark to ${payload.to}`);
    // await postmark.send(...)
  },

  "email-sendgrid": async (payload, { task, signal }) => {
    console.log(`Sending via Sendgrid to ${payload.to.length} recipients`);
    // await sendgrid.send(...)
  },
} satisfies HandlerRegistry<EmailTasks>;


// tasks/image.ts
// ─────────────────────────────────────────────────────────────
import type { TaskDef, TaskHandler, HandlerRegistry } from "./taskkit";

export type ProcessImageTask = TaskDef<"process-image", {
  imageId: string;
  filters: string[];
}>;

export type CreateThumbnailTask = TaskDef<"create-thumbnail", {
  imageId: string;
  sizes: number[];
}>;

export type ImageTasks = ProcessImageTask | CreateThumbnailTask;

export const imageHandlers = {
  "process-image": async (payload, { task, signal }) => {
    console.log(`Processing image ${payload.imageId}`);
    // ... processing logic
  },

  "create-thumbnail": async (payload, { task, signal }) => {
    console.log(`Creating thumbnails for ${payload.imageId}`);
    // ... thumbnail logic
  },
} satisfies HandlerRegistry<ImageTasks>;


STEP 3: Merge handlers in main file
────────────────────────────────────

// main.ts or worker.ts
// ─────────────────────────────────────────────────────────────
import { startDispatcher, HandlerRegistry } from "./taskkit";
import { emailHandlers, type EmailTasks } from "./tasks/email";
import { imageHandlers, type ImageTasks } from "./tasks/image";

// Combine all task types
type AllTasks = EmailTasks | ImageTasks;

// Merge all handlers (TypeScript checks completeness!)
const handlers: HandlerRegistry<AllTasks> = {
  ...emailHandlers,
  ...imageHandlers,
};

// Start the dispatcher
const dispatcher = startDispatcher({
  handlers,
  concurrency: 32,
  pollMs: 200,
});


STEP 4: Enqueue tasks (fully type-safe!)
─────────────────────────────────────────

// From anywhere in your app
import { store } from "./taskkit";
import type { EmailPostmarkTask, EmailSendgridTask } from "./tasks/email";

await store.enqueue<EmailPostmarkTask>({
  type: "email-postmark",
  payload: { to: "user@example.com", subject: "Hello", body: "World" },
});

await store.enqueue<EmailSendgridTask>({
  type: "email-sendgrid",
  payload: {
    to: ["user1@example.com", "user2@example.com"],
    templateId: "welcome",
    data: { userName: "Alice" },
  },
});


Benefits of this approach:
──────────────────────────
✓ Organize handlers by domain (email, image, webhook, etc.)
✓ Each module owns its types + handlers
✓ Add new tasks by: 1) Add to pgEnum, 2) Create/update module, 3) Import in main
✓ TypeScript catches missing handlers at compile time
✓ TypeScript catches duplicate task types
✓ Can have multiple related tasks per module (postmark + sendgrid)
✓ 'satisfies HandlerRegistry<T>' ensures type safety per module

*/
