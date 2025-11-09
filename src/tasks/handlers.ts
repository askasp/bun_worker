import type { HandlerRegistry } from "../taskkit";
import { emailHandlers, type EmailTask } from "./email/email";
import { slackHandlers, type SlackTask } from "./slack/slack";

// Combine all task types into one union
export type AllTasks = EmailTask | SlackTask;

// Merge all handlers (TypeScript ensures all tasks are handled!)
export const allHandlers: HandlerRegistry<AllTasks> = {
  ...emailHandlers,
  ...slackHandlers,
};
