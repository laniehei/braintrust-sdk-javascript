import type { Context } from "@temporalio/activity";
import type { WorkflowStartInput } from "@temporalio/client";
import type { ActivityInput } from "@temporalio/workflow";
import { beforeEach, expect, test, vi } from "vite-plus/test";
import { createBraintrustActivityInterceptor } from "./interceptors";
import { createBraintrustTemporalPlugin } from "./plugin";
import { serializeHeaderValue } from "./utils";
import { interceptors } from "./workflow-interceptors";

const sdk = vi.hoisted(() => ({
  permalink: vi.fn<() => Promise<string>>(),
  startSpan: vi.fn<(options: { spanId?: string }) => unknown>(),
  runId: "ba4158fe-a258-4eb9-8a17-e85da4bfdf99",
  uuid4: vi.fn(() => "00000000-0000-4000-8000-000000000001"),
  traceId: "a".repeat(32),
  project: { name: "My Project", id: "project-id" },
}));
vi.mock("braintrust", () => ({
  currentSpan: () => ({
    id: "row",
    rootSpanId: sdk.traceId,
    permalink: sdk.permalink,
  }),
  currentLogger: () => ({ project: sdk.project }),
  injectTraceContext: () => ({
    traceparent: `00-${sdk.traceId}-bbbbbbbbbbbbbbbb-01`,
  }),
  startSpan: sdk.startSpan,
  withCurrent: (_span: unknown, run: () => unknown) => run(),
}));
vi.mock("@temporalio/workflow", () => ({
  proxySinks: () => ({
    braintrust: { workflowStarted: vi.fn(), workflowCompleted: vi.fn() },
  }),
  workflowInfo: () => ({ runId: sdk.runId }),
  uuid4: sdk.uuid4,
}));

beforeEach(() => {
  vi.clearAllMocks();
  sdk.runId = "ba4158fe-a258-4eb9-8a17-e85da4bfdf99";
  sdk.permalink.mockResolvedValue(
    "https://braintrust.dev/app/org/object?object_type=project_logs&object_id=project-id&id=row",
  );
  sdk.project.name = "My Project";
  sdk.startSpan.mockReturnValue({ log: vi.fn(), end: vi.fn() });
});

async function schedule(
  options?: { activitySummaryLinks: boolean },
  summary?: string,
  method: "start" | "signalWithStart" = "start",
  seq = 1,
) {
  const client = createBraintrustTemporalPlugin(options).configureClient({})
    .interceptors?.workflow;
  if (!Array.isArray(client)) throw Error("Expected a client interceptor");
  const headers = { custom: serializeHeaderValue("keep") };
  const input = {
    workflowType: "Agent",
    headers,
    options: { workflowId: "id", taskQueue: "queue", args: [] },
    signalName: "wake",
    signalArgs: [],
  };
  const start = vi.fn(async (_input: WorkflowStartInput) => "run");
  await client[0][method]!(input, start);

  const workflow = interceptors();
  const dispatch = vi.fn(async (_input: ActivityInput) => "result");
  await workflow.inbound![0].execute!(
    { args: [], headers: start.mock.calls[0][0].headers },
    () =>
      workflow.outbound![0].scheduleActivity!(
        {
          activityType: "generate",
          args: [],
          seq,
          headers,
          options: { startToCloseTimeout: "10s", summary },
        },
        dispatch,
      ),
  );
  const scheduled = dispatch.mock.calls[0][0];
  expect(scheduled.headers.custom).toEqual(headers.custom);
  expect(scheduled.headers.traceparent).toBeDefined();
  return scheduled;
}

const enabled = { activitySummaryLinks: true };

test("default tracing propagates headers without looking up a permalink", async () => {
  expect((await schedule()).options.summary).toBeUndefined();
  expect(sdk.permalink).not.toHaveBeenCalled();
});

test.each(["My existing summary", ""])(
  "preserves caller-supplied summary %j",
  async (summary) => {
    expect((await schedule(enabled, summary)).options.summary).toBe(summary);
  },
);

test("a permalink lookup failure leaves the Activity schedulable", async () => {
  sdk.permalink.mockRejectedValueOnce(new Error("unavailable"));
  expect((await schedule(enabled)).options.summary).toBeUndefined();
});

test("omits a link that exceeds the summary payload budget", async () => {
  sdk.project.name = "é".repeat(100);
  expect((await schedule(enabled)).options.summary).toBeUndefined();
});

test.each([
  ["object_type", "experiment"],
  ["object_id", "another project"],
  ["id", "another row"],
])("skips a permalink with a mismatched %s", async (key, value) => {
  const url = new URL(await sdk.permalink());
  url.searchParams.set(key, value);
  sdk.permalink.mockResolvedValueOnce(url.href);
  expect((await schedule(enabled)).options.summary).toBeUndefined();
});

test("escapes Markdown delimiters in the project path", async () => {
  sdk.project.name = "Agent) / QA";
  expect((await schedule(enabled)).options.summary).toContain(
    "/p/Agent%29%20%2F%20QA/logs?",
  );
});

test("keeps the 400-byte JSON limit inclusive", async () => {
  sdk.project.name = "P";
  const sample = (await schedule(enabled)).options.summary!;
  sdk.project.name += "x".repeat(
    400 - Buffer.byteLength(JSON.stringify(sample)),
  );
  const atLimit = (await schedule(enabled)).options.summary;
  expect(Buffer.byteLength(JSON.stringify(atLimit))).toBe(400);
  sdk.project.name += "x";
  expect((await schedule(enabled)).options.summary).toBeUndefined();
});

test("assigns each schedule a replay-stable ID without an extra Workflow UUID draw", async () => {
  const first = await schedule(enabled);
  expect(sdk.uuid4).toHaveBeenCalledTimes(1); // the existing Workflow span
  expect((await schedule(enabled)).options.summary).toBe(first.options.summary);
  expect(
    (await schedule(enabled, undefined, "start", 2)).options.summary,
  ).not.toBe(first.options.summary);
  sdk.runId = "c20d24ae-e8b3-4981-bd2a-a50914d8f355";
  expect((await schedule(enabled)).options.summary).not.toBe(
    first.options.summary,
  );
});

test.each(["start", "signalWithStart"] as const)(
  "%s links to the first attempt's span in project Logs",
  async (method) => {
    const scheduled = await schedule(enabled, undefined, method);
    for (const attempt of [1, 2]) {
      const context = {
        info: { activityType: "generate", activityId: "1", attempt },
      } as Context;
      const activity = createBraintrustActivityInterceptor(context).inbound!;
      await activity.execute!(
        { args: [], headers: scheduled.headers },
        async () => "result",
      );
    }
    const [first, retry] = sdk.startSpan.mock.calls;
    expect(first[0].spanId).toMatch(/^[0-9a-f]{16}$/);
    expect(scheduled.options.summary).toBe(
      `[View Braintrust trace](https://braintrust.dev/app/org/p/My%20Project/logs?r=${sdk.traceId}&s=${first[0].spanId})`,
    );
    expect(retry[0].spanId).toBeUndefined();
  },
);
