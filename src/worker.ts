// worker.ts - Runs in a separate thread
import { startDispatcher } from "./taskkit";
import { allHandlers } from "./tasks/handlers";

// Generate unique worker ID
const workerId = `worker-${process.pid}-${Date.now()}`;

console.log(`🔧 Worker thread starting... (ID: ${workerId})`);

// Start the task dispatcher in this worker thread
const dispatcher = startDispatcher({
  workerId,
  handlers: allHandlers,
  concurrency: 10,
  pollMs: 1000,
});

console.log(`✅ Task dispatcher started in worker thread (ID: ${workerId})`);

// Handle worker termination
process.on("SIGTERM", async () => {
  console.log("🛑 Worker received SIGTERM, shutting down...");
  await dispatcher.stop();
  process.exit(0);
});

process.on("SIGINT", async () => {
  console.log("🛑 Worker received SIGINT, shutting down...");
  await dispatcher.stop();
  process.exit(0);
});
