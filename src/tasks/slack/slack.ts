import type { TaskDef, HandlerRegistry } from "../../taskkit";

// Define slack task type
export type SlackTask = TaskDef<"slack", {
  channel: string;
  message: string;
  username?: string;
}>;

// Export handlers for slack tasks
export const slackHandlers = {
  "slack": async (payload, { task, signal }) => {
    console.log("💬 Slack Task Handler");
    console.log(`   Channel: ${payload.channel}`);
    console.log(`   Message: ${payload.message}`);
    console.log(`   Username: ${payload.username ?? "bot"}`);
    console.log(`   Task ID: ${task.id}`);
  },
} satisfies HandlerRegistry<SlackTask>;
