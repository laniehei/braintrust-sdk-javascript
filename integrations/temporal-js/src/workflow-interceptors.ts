/**
 * Workflow interceptors for Braintrust tracing.
 *
 * IMPORTANT: This module is loaded into the Temporal workflow isolate.
 * It cannot import Node.js modules or access external state directly.
 * Communication with the outside world is done via sinks.
 */
import {
  WorkflowInterceptorsFactory,
  WorkflowInboundCallsInterceptor,
  WorkflowOutboundCallsInterceptor,
  WorkflowExecuteInput,
  Next,
  proxySinks,
  workflowInfo,
  uuid4,
} from "@temporalio/workflow";
import type {
  ActivityInput,
  LocalActivityInput,
  StartChildWorkflowExecutionInput,
} from "@temporalio/workflow";
import type { Payload } from "@temporalio/common";
import type { PropagationContext } from "braintrust";
import type { BraintrustSinks } from "./sinks";
import {
  deserializeTraceContext,
  serializeTraceContext,
  withParentSpanId,
  LINK_PREFIX_HEADER,
  SPAN_ID_HEADER,
  serializeHeaderValue,
  deserializeHeaderValue,
} from "./utils";

const { braintrust } = proxySinks<BraintrustSinks>();

/**
 * Shared state between inbound and outbound interceptors for a single workflow.
 * Created per-workflow by the factory function to avoid global state issues.
 */
interface WorkflowSpanState {
  activityLinks?: { prefix: string; spanIdSeed: bigint };
  parentContext: PropagationContext | undefined;
  spanId: string | undefined;
}

class BraintrustWorkflowInboundInterceptor implements WorkflowInboundCallsInterceptor {
  constructor(private state: WorkflowSpanState) {}

  async execute(
    input: WorkflowExecuteInput,
    next: Next<WorkflowInboundCallsInterceptor, "execute">,
  ): Promise<unknown> {
    // Extract parent context from headers
    const parentContext = deserializeTraceContext(input.headers);

    // Store for the outbound interceptor to forward to activities
    this.state.parentContext = parentContext;
    this.state.spanId = uuid4().replace(/-/g, "").slice(0, 16);
    const prefix = deserializeHeaderValue(input.headers[LINK_PREFIX_HEADER]);
    if (parentContext && prefix && /^https?:\/\/[^\s<>()]+&s=$/.test(prefix)) {
      const runBits = workflowInfo().runId.replace(/-/g, "").slice(-16);
      if (/^[89ab][0-9a-f]{15}$/i.test(runBits)) {
        this.state.activityLinks = {
          prefix,
          spanIdSeed: BigInt("0x" + runBits),
        };
      }
    }

    // Create workflow span via sink (only called if not replaying)
    // NOTE: WorkflowInfo is injected automatically by the runtime
    braintrust.workflowStarted(parentContext, this.state.spanId);

    try {
      const result = await next(input);
      braintrust.workflowCompleted();
      return result;
    } catch (e) {
      braintrust.workflowCompleted(e instanceof Error ? e.message : String(e));
      throw e;
    }
  }
}

class BraintrustWorkflowOutboundInterceptor implements WorkflowOutboundCallsInterceptor {
  constructor(private state: WorkflowSpanState) {}

  private getHeaders(): Record<string, Payload> {
    const context =
      this.state.parentContext && this.state.spanId
        ? withParentSpanId(this.state.parentContext, this.state.spanId)
        : undefined;
    return context ? serializeTraceContext(context) : {};
  }

  scheduleActivity(
    input: ActivityInput,
    next: Next<WorkflowOutboundCallsInterceptor, "scheduleActivity">,
  ) {
    const headers = { ...input.headers, ...this.getHeaders() };
    let options = input.options;
    const links = this.state.activityLinks;
    if (links && headers.traceparent && options.summary === undefined) {
      // Mix the 32-bit Activity sequence into the run UUID’s low 64 bits. This
      // keeps IDs distinct across schedules and resets without consuming Workflow randomness.
      const spanId = (links.spanIdSeed ^ BigInt(input.seq))
        .toString(16)
        .padStart(16, "0");
      const summary = `[View Braintrust trace](${links.prefix}${spanId})`;
      // Temporal's default UserMetadata.summary limit is 400 JSON payload bytes.
      if (new TextEncoder().encode(JSON.stringify(summary)).length <= 400) {
        options = { ...options, summary };
        headers[SPAN_ID_HEADER] = serializeHeaderValue(spanId);
      }
    }
    return next({ ...input, options, headers });
  }

  scheduleLocalActivity(
    input: LocalActivityInput,
    next: Next<WorkflowOutboundCallsInterceptor, "scheduleLocalActivity">,
  ) {
    return next({
      ...input,
      headers: {
        ...input.headers,
        ...this.getHeaders(),
      },
    });
  }

  startChildWorkflowExecution(
    input: StartChildWorkflowExecutionInput,
    next: Next<WorkflowOutboundCallsInterceptor, "startChildWorkflowExecution">,
  ) {
    return next({
      ...input,
      headers: {
        ...input.headers,
        ...this.getHeaders(),
      },
    });
  }
}

export const interceptors: WorkflowInterceptorsFactory = () => {
  // Create shared state for this workflow instance
  const state: WorkflowSpanState = {
    parentContext: undefined,
    spanId: undefined,
  };

  return {
    inbound: [new BraintrustWorkflowInboundInterceptor(state)],
    outbound: [new BraintrustWorkflowOutboundInterceptor(state)],
  };
};
