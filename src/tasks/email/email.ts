import type { TaskDef, HandlerRegistry } from "../../taskkit";

// Define email task type
export type EmailTask = TaskDef<"email", {
  to: string;
  subject: string;
  body: string;
}>;

// Export handlers for email tasks
export const emailHandlers = {
  "email": async (payload, { task, signal }) => {
    // Simulate work with random delay (100ms to 5000ms)
    const delay = Math.floor(Math.random() * 4900) + 100;

    console.log(`📧 [Task ${task.id}] [Worker: ${task.workerId}] STARTED - Email to: ${payload.to} | Delay: ${delay}ms`);

    await new Promise(resolve => setTimeout(resolve, delay));

    console.log(`📧 [Task ${task.id}] [Worker: ${task.workerId}] ✅ COMPLETED - Email to: ${payload.to} | Took: ${delay}ms`);
  },
} satisfies HandlerRegistry<EmailTask>;
