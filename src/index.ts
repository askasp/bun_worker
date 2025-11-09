import { Elysia } from "elysia";
import { store } from "./taskkit";
import type { EmailTask } from "./tasks/email/email";
import type { SlackTask } from "./tasks/slack/slack";

import { t } from 'elysia'
import { createInsertSchema } from 'drizzle-typebox'
import { usersTable } from './db/schema'
import { db } from "./db/db";

const _createUser = createInsertSchema(usersTable, {
  // Replace email with Elysia's email type
  email: t.String({ format: 'email' })
})

// Configure worker threads for task processing
const NUM_CPUS = navigator.hardwareConcurrency || 4;

// For I/O-bound tasks, we can use fewer workers than cores
// Option 1: Use all cores except 1-2 for the web server
// const NUM_WORKERS = Math.max(1, NUM_CPUS - 1);

// Option 2: Fixed number for I/O-bound work (recommended for this use case)
// Since tasks are mostly I/O (DB, emails, APIs), 2-4 workers is often sufficient
const NUM_WORKERS = Math.min(4, Math.max(1, NUM_CPUS - 1));

// Option 3: Environment variable for production tuning
// const NUM_WORKERS = parseInt(process.env.NUM_WORKERS || String(Math.max(1, NUM_CPUS - 1)));

console.log(`💻 CPU Cores: ${NUM_CPUS}`);
console.log(`🔧 Starting ${NUM_WORKERS} worker thread(s)...`);

// Spawn worker threads
const workers: Worker[] = [];
for (let i = 0; i < NUM_WORKERS; i++) {
  const worker = new Worker(new URL("./worker.ts", import.meta.url).href);

  worker.addEventListener("error", (event) => {
    console.error(`❌ Worker ${i} error:`, event.error);
  });

  worker.addEventListener("messageerror", (event) => {
    console.error(`❌ Worker ${i} message error:`, event);
  });

  workers.push(worker);
}

console.log(`✅ ${NUM_WORKERS} task dispatcher worker thread(s) spawned`);

const app = new Elysia()
  .get('/users', () => {
    // Fetch all users from the database
    return db.select().from(usersTable);
  }
  )
  .post('/users', ({ body }) => {
    // Create a new user
    db.insert(usersTable).values(body).then(() => console.log("inserted"));
  }, {
    body: t.Omit(
      _createUser,
      ['id', 'salt', 'createdAt']
    )
  })
  .post('/test-email-task', async () => {
    const task = await store.enqueue<EmailTask>({
      type: "email",
      payload: {
        to: "test@example.com",
        subject: "Test Email",
        body: "This is a test email task!",
      },
    });
    return { success: true, taskId: task?.id };
  })
  .post('/test-slack-task', async () => {
    const task = await store.enqueue<SlackTask>({
      type: "slack",
      payload: {
        channel: "#general",
        message: "Hello from the task system!",
        username: "TaskBot",
      },
    });
    return { success: true, taskId: task?.id };
  })
  .post('/test-concurrent-tasks', async () => {
    const startTime = Date.now();

    // Create 1000 tasks in a transaction for performance testing
    const client = await (await import('./db/db')).pool.connect();
    try {
      await client.query('BEGIN');

      // Build bulk insert - more efficient than 1000 individual inserts
      const values: string[] = [];
      const params: any[] = [];

      for (let i = 0; i < 1000; i++) {
        const offset = i * 2;
        values.push(`($${offset + 1}, $${offset + 2})`);
        params.push(
          'email',
          JSON.stringify({
            to: `test-${i}@example.com`,
            subject: `Test Email #${i}`,
            body: `This is concurrent test email ${i}`
          })
        );
      }

      const query = `
        INSERT INTO tasks(type, payload)
        VALUES ${values.join(', ')}
      `;

      await client.query(query, params);
      await client.query('COMMIT');

      const duration = Date.now() - startTime;
      return {
        success: true,
        tasksCreated: 1000,
        durationMs: duration,
        message: `Created 1000 tasks in ${duration}ms. Watch the console to see them being processed concurrently.`
      };
    } catch (error) {
      await client.query('ROLLBACK');
      throw error;
    } finally {
      client.release();
    }
  })
  .listen(3000)



console.log(
  `🦊 Elysia is running at ${app.server?.hostname}:${app.server?.port}`
);

// Graceful shutdown
const shutdown = () => {
  console.log("\n🛑 Shutting down...");
  workers.forEach((worker, i) => {
    console.log(`🛑 Terminating worker ${i}...`);
    worker.terminate();
  });
  process.exit(0);
};

process.on("SIGTERM", shutdown);
process.on("SIGINT", shutdown);
