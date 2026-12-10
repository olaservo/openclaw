import { CALLBACK_PREFIX, type DeliveryMode, type EventDefinition } from "./protocol.js";
import {
  McpEventsSourceAuthority,
  SourceRevokedError,
  type SourceBinding,
} from "./source-authority.js";
import { createMcpEventsState, type McpEventsState, type SubscriptionBinding } from "./state.js";
import type { McpEventsDependencies } from "./types.js";

export type LiveBinding = SourceBinding & {
  pending?: Promise<void>;
  writes: Promise<void>;
  streamController?: AbortController;
};

export abstract class McpEventsRuntime {
  readonly state: McpEventsState;
  readonly authority: McpEventsSourceAuthority;
  readonly bindings = new Map<string, LiveBinding>();
  readonly signal: AbortSignal;
  protected readonly scheduled = new Map<
    string,
    ReturnType<McpEventsDependencies["scheduler"]["schedule"]>
  >();
  protected readonly work = new Set<Promise<unknown>>();
  constructor(readonly deps: McpEventsDependencies) {
    this.state = createMcpEventsState(deps.runtime);
    this.authority = new McpEventsSourceAuthority(deps.prepareSource, this.assertService);
    this.signal = deps.scheduler.signal;
  }

  get now() {
    return this.deps.scheduler.now();
  }
  assertService = () => {
    if (this.signal.aborted) {
      throw new SourceRevokedError("MCP Events service stopped");
    }
  };
  track<T>(promise: Promise<T>): Promise<T> {
    this.work.add(promise);
    void promise.finally(() => this.work.delete(promise)).catch(() => {});
    return promise;
  }
  schedule(id: string, atMs: number, run: () => Promise<unknown>, earliest = false) {
    if (this.signal.aborted) {
      return;
    }
    this.scheduled.set(
      id,
      this.deps.scheduler.schedule({
        id,
        atMs,
        mode: earliest ? "earliest" : "replace",
        run: async () => {
          this.scheduled.delete(id);
          await this.track(run());
        },
      }),
    );
  }

  protected cancelScheduled(id: string) {
    this.scheduled.get(id)?.cancel();
    this.scheduled.delete(id);
  }

  /** Draft facts commit only after serialized storage; callbacks can verify during subscribe. */
  mutate(
    binding: LiveBinding,
    update: (facts: SubscriptionBinding) => void,
    assertCurrent = this.authority.guard(binding),
  ) {
    const write = binding.writes.then(async () => {
      assertCurrent();
      const next = { ...binding.facts };
      update(next);
      next.updatedAt = this.now;
      await this.state.withCurrent({ assertCurrent }).register(next.bindingId, next);
      // A committed update stays recorded even if authority was revoked after commit admission.
      binding.facts = next;
    });
    binding.writes = write.catch(() => {});
    return write;
  }

  /** SEP-3415 client preference: configured webhook, then outbound push, then poll. */
  protected deliveryFor(definition: EventDefinition): DeliveryMode | undefined {
    const offered = definition.delivery ?? ["webhook"];
    if (this.deps.config.callbackOrigin && offered.includes("webhook")) {
      return "webhook";
    }
    if (offered.includes("push")) {
      return "push";
    }
    return offered.includes("poll") ? "poll" : undefined;
  }

  /** A binding whose delivery no longer matches the configuration is replaced, not migrated. */
  protected isStale(facts: SubscriptionBinding): boolean {
    const delivery = this.deliveryFor(facts.definition);
    return facts.callbackUrl === undefined
      ? delivery !== (facts.push ? "push" : "poll")
      : delivery !== "webhook" ||
          !facts.callbackUrl.startsWith(this.deps.config.callbackOrigin + CALLBACK_PREFIX);
  }

  abstract revoke(binding: LiveBinding, reason?: SubscriptionBinding["lastError"]): Promise<void>;
}
