import { bigserial, integer, jsonb, pgEnum, pgTable, text, timestamp, varchar } from "drizzle-orm/pg-core";

export const usersTable = pgTable("users", {
  id: integer().primaryKey().generatedAlwaysAsIdentity(),
  name: varchar({ length: 255 }).notNull(),
  age: integer().notNull(),
  email: varchar({ length: 255 }).notNull().unique(),
});

// Define your task types here - add new types as you add task handlers
export const taskTypeEnum = pgEnum("task_type", [
  "email",
  "slack",
]);

export const tasks = pgTable("tasks", {
  id: bigserial("id", { mode: "number" }).primaryKey(),
  type: taskTypeEnum("type").notNull(),
  payload: jsonb("payload").$type<Record<string, unknown>>().notNull(),
  status: text("status").notNull().default("queued"), // queued | processing | done | error
  runAt: timestamp("run_at", { withTimezone: true }).notNull().defaultNow(),
  attempt: integer("attempt").notNull().default(0),
  leaseUntil: timestamp("lease_until", { withTimezone: true }),
  workerId: text("worker_id"),
  uniqueKey: text("unique_key").unique(),
  createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
  updatedAt: timestamp("updated_at", { withTimezone: true }).notNull().defaultNow(),
});
