import { describe, expect, it, vi } from "vitest";

vi.mock("../logger.js", () => ({
  logger: { info: vi.fn(), warn: vi.fn(), error: vi.fn(), debug: vi.fn() },
}));

import { publishRequest, type PublishEventParams } from "./event-activities.js";

const RUN = {
  execution_id: "f6e31891-0000-4000-8000-000000000000",
  tenant_id: "tenant-acme",
  temporal_sequence_number: 3,
  timestamp: "2026-12-20T10:00:00.000Z",
};

function request(
  event_type: string,
  fields: Partial<PublishEventParams> = {},
): Record<string, unknown> {
  return publishRequest({ ...RUN, event_type, ...fields });
}

/**
 * Every event the workflow emits becomes its `ExecutionEvents` kind, with
 * the run's tenant, its sequence and when the worker observed it (AEGIS
 * ADR-170).
 */
describe("publishRequest", () => {
  it("names the run, its tenant, the sequence and the time observed", () => {
    expect(
      request("WorkflowExecutionStarted", { workflow_id: "wf-1" }),
    ).toEqual({
      execution_id: RUN.execution_id,
      tenant_id: "tenant-acme",
      sequence: 3,
      observed_at: RUN.timestamp,
      workflow_execution_started: { workflow_id: "wf-1" },
    });
  });

  it.each<[string, Partial<PublishEventParams>, Record<string, unknown>]>([
    [
      "WorkflowStateEntered",
      { state_name: "BUILD" },
      { workflow_state_entered: { state_name: "BUILD" } },
    ],
    [
      "WorkflowStateExited",
      { state_name: "BUILD", output: { ok: true } },
      {
        workflow_state_exited: {
          state_name: "BUILD",
          output_json: '{"ok":true}',
        },
      },
    ],
    [
      "WorkflowIterationStarted",
      { iteration_number: 2 },
      { workflow_iteration_started: { iteration_number: 2 } },
    ],
    [
      "WorkflowIterationCompleted",
      { iteration_number: 2, output: "done" },
      {
        workflow_iteration_completed: {
          iteration_number: 2,
          output_json: '"done"',
        },
      },
    ],
    [
      "WorkflowIterationFailed",
      { iteration_number: 2, error: "no" },
      { workflow_iteration_failed: { iteration_number: 2, error: "no" } },
    ],
    [
      "RefinementApplied",
      { iteration_number: 2, code_diff: "-a\n+b", agent_id: "coder" },
      {
        refinement_applied: {
          agent_id: "coder",
          iteration_number: 2,
          code_diff: "-a\n+b",
        },
      },
    ],
    [
      "WorkflowStateVisitLimitExceeded",
      { state_name: "LOOP", max_visits: 3, actual_visits: 4 },
      {
        workflow_state_visit_limit_exceeded: {
          state_name: "LOOP",
          max_visits: 3,
          actual_visits: 4,
        },
      },
    ],
    [
      "WorkflowExecutionCompleted",
      {
        final_blackboard: { a: 1 },
        final_output: "out",
        skipped_states: ["DEPLOY"],
      },
      {
        workflow_execution_completed: {
          final_blackboard_json: '{"a":1}',
          final_output_json: '"out"',
          artifacts: [],
          final_state: undefined,
          skipped_states: ["DEPLOY"],
        },
      },
    ],
    [
      "WorkflowExecutionFailed",
      { error: "boom", final_blackboard: { a: 1 } },
      {
        workflow_execution_failed: {
          error: "boom",
          final_blackboard_json: '{"a":1}',
          final_output_json: undefined,
          final_state: undefined,
        },
      },
    ],
    [
      "SubworkflowTriggered",
      {
        child_execution_id: "c1",
        child_workflow_id: "w2",
        mode: "blocking",
        parent_state_name: "CALL",
      },
      {
        subworkflow_triggered: {
          child_execution_id: "c1",
          child_workflow_id: "w2",
          mode: "blocking",
          parent_state_name: "CALL",
        },
      },
    ],
    [
      "SubworkflowCompleted",
      { child_execution_id: "c1", result_key: "child" },
      {
        subworkflow_completed: {
          child_execution_id: "c1",
          result_key: "child",
        },
      },
    ],
    [
      "SubworkflowFailed",
      { child_execution_id: "c1", error: "child failed" },
      {
        subworkflow_failed: { child_execution_id: "c1", error: "child failed" },
      },
    ],
    [
      "HumanInputRequested",
      {
        state_name: "GATE",
        prompt: "ok?",
        responses: ["approve", "reject"],
        expires_at: "2026-12-21T00:00:00Z",
      },
      {
        human_input_requested: {
          state_name: "GATE",
          prompt: "ok?",
          default_response: undefined,
          responses: ["approve", "reject"],
          expires_at: "2026-12-21T00:00:00Z",
        },
      },
    ],
    [
      "ContainerRunStarted",
      { state_name: "TEST", name: "unit", image: "node:24" },
      {
        container_run_started: {
          state_name: "TEST",
          step_name: "unit",
          image: "node:24",
        },
      },
    ],
    [
      "ContainerRunCompleted",
      { state_name: "TEST", name: "unit", exit_code: 0, duration_ms: 1200 },
      {
        container_run_completed: {
          state_name: "TEST",
          step_name: "unit",
          exit_code: 0,
          duration_ms: 1200,
        },
      },
    ],
    [
      "ContainerRunFailed",
      {
        state_name: "TEST",
        name: "unit",
        exit_code: 2,
        stderr: "1 failing",
        duration_ms: 900,
      },
      {
        container_run_failed: {
          state_name: "TEST",
          step_name: "unit",
          exit_code: 2,
          error: "1 failing",
          duration_ms: 900,
        },
      },
    ],
  ])("%s", (eventType, fields, arm) => {
    expect(request(eventType, fields)).toMatchObject(arm);
  });

  it("refuses, without retry, an event with no tenant or of no kind", () => {
    expect(() =>
      publishRequest({
        ...RUN,
        tenant_id: "",
        event_type: "WorkflowStateEntered",
      }),
    ).toThrow(
      expect.objectContaining({ nonRetryable: true, type: "NoTenant" }),
    );
    expect(() => request("IntentExecutionPipelineStarted")).toThrow(
      expect.objectContaining({ nonRetryable: true, type: "UnknownEventType" }),
    );
  });
});
