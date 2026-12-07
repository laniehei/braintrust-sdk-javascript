import type { Context } from "@temporalio/activity";
import type {
  ActivityInboundCallsInterceptor,
  ActivityExecuteInput,
  Next,
  ActivityInterceptors,
} from "@temporalio/worker";
import type { WorkflowClientInterceptor } from "@temporalio/client";
import * as braintrust from "braintrust";
import { getWorkflowTraceContext } from "./sinks";
import {
  deserializeTraceContext,
  serializeTraceContext,
  serializeHeaderValue,
  deserializeHeaderValue,
  LINK_PREFIX_HEADER,
  SPAN_ID_HEADER,
} from "./utils";

async function activityLogsPrefix(span: braintrust.Span) {
  try {
    const url = new URL(await span.permalink());
    if (
      !["https:", "http:"].includes(url.protocol) ||
      url.username ||
      url.password ||
      !url.pathname.endsWith("/object") ||
      url.searchParams.get("object_type") !== "project_logs" ||
      url.searchParams.get("id") !== span.id
    )
      return;

    const project = await braintrust.currentLogger()?.project;
    if (
      !project?.name ||
      project.id !== url.searchParams.get("object_id") ||
      project.name === "." ||
      project.name === ".."
    )
      return;

    url.pathname =
      url.pathname.slice(0, -"/object".length) +
      "/p/" +
      encodeURIComponent(project.name) +
      "/logs";
    url.search = new URLSearchParams({ r: span.rootSpanId, s: "" }).toString();
    url.hash = "";
    // Parentheses are valid in URL paths but delimit Markdown link destinations.
    return url.href.replaceAll("(", "%28").replaceAll(")", "%29");
  } catch {
    // A failed permalink or project lookup must not prevent a Workflow start.
    return undefined;
  }
}

/**
 * Create a client interceptor that propagates Braintrust span context to workflows.
 * Use this when creating a Temporal Client to enable trace context propagation.
 */
export function createBraintrustClientInterceptor(
  activitySummaryLinks = false,
): WorkflowClientInterceptor {
  async function traceHeaders(span: braintrust.Span) {
    const headers = serializeTraceContext(braintrust.injectTraceContext());
    if (activitySummaryLinks && span.id && headers.traceparent) {
      const prefix = await activityLogsPrefix(span);
      if (prefix) headers[LINK_PREFIX_HEADER] = serializeHeaderValue(prefix);
    }
    return headers;
  }
  return {
    async start(input, next) {
      const span = braintrust.currentSpan();
      if (span) {
        return next({
          ...input,
          headers: {
            ...input.headers,
            ...(await traceHeaders(span)),
          },
        });
      }
      return next(input);
    },
    async signal(input, next) {
      return next(input);
    },
    async signalWithStart(input, next) {
      const span = braintrust.currentSpan();
      if (span) {
        return next({
          ...input,
          headers: {
            ...input.headers,
            ...(await traceHeaders(span)),
          },
        });
      }
      return next(input);
    },
  };
}

/**
 * Activity interceptor that creates Braintrust spans for activity executions.
 */
class BraintrustActivityInterceptor implements ActivityInboundCallsInterceptor {
  constructor(private ctx: Context) {}

  async execute(
    input: ActivityExecuteInput,
    next: Next<ActivityInboundCallsInterceptor, "execute">,
  ): Promise<unknown> {
    const info = this.ctx.info;
    const runId = info.workflowExecution?.runId;

    // Prefer the live workflow span on the same worker, then fall back to the
    // W3C context propagated through Temporal headers.
    let parent: braintrust.PropagationContext | undefined;

    // Check if we have the workflow span export locally (same worker as workflow)
    parent =
      (runId ? getWorkflowTraceContext(runId) : undefined) ??
      deserializeTraceContext(input.headers);

    const linkedSpanId =
      info.attempt === 1
        ? deserializeHeaderValue(input.headers[SPAN_ID_HEADER])
        : undefined;
    const span = braintrust.startSpan({
      [Symbol.for("braintrust.spanInstrumentationName")]: "temporal",
      name: `temporal.activity.${info.activityType}`,
      spanAttributes: { type: "task" },
      parent,
      spanId:
        linkedSpanId &&
        /^[0-9a-f]{16}$/.test(linkedSpanId) &&
        linkedSpanId !== "0000000000000000"
          ? linkedSpanId
          : undefined,
      event: {
        metadata: {
          "temporal.activity_type": info.activityType,
          "temporal.activity_id": info.activityId,
          "temporal.workflow_id": info.workflowExecution?.workflowId,
          "temporal.workflow_run_id": runId,
        },
      },
    });

    try {
      const result = await braintrust.withCurrent(span, () => next(input));
      span.log({ output: result });
      span.end();
      return result;
    } catch (e) {
      span.log({ error: String(e) });
      span.end();
      throw e;
    }
  }
}

/**
 * Create an activity interceptor factory for use with Worker.create().
 * This factory creates BraintrustActivityInterceptor instances for each activity.
 */
export function createBraintrustActivityInterceptor(
  ctx: Context,
): ActivityInterceptors {
  return {
    inbound: new BraintrustActivityInterceptor(ctx),
  };
}
