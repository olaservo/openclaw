import { randomUUID } from "node:crypto";
import type { Transport, JSONRPCMessage } from "@modelcontextprotocol/client";
import { isRecord } from "@openclaw/normalization-core/record-coerce";
import type { OpenClawConfig } from "../config/types.openclaw.js";
import { createDeferredCore } from "../shared/deferred.js";
import { VERSION } from "../version.js";
import type { SessionMcpRequesterScope } from "./agent-bundle-mcp-types.js";
import { resolveMcpTransportConfig } from "./mcp-transport-config.js";

export const MCP_EVENTS_PROTOCOL_VERSION = "2026-07-28";
export type McpEventRequestMethod =
  | "server/discover"
  | "events/list"
  | "events/stream"
  | "events/poll"
  | "events/subscribe"
  | "events/unsubscribe";

/** Preserve protocol dispositions without exposing remote diagnostic bodies or credentials. */
class McpEventRequestError extends Error {
  constructor(
    readonly code: number,
    reason?: string,
  ) {
    super("MCP Events request failed (code " + code + (reason ? ", reason " + reason : "") + ")");
    this.name = "McpEventRequestError";
  }
}

/** SEP-2243 field value: plain when header-safe ASCII, otherwise the Base64 sentinel form. */
function encodeMcpHeaderValue(value: string): string {
  const plain =
    value.length > 0 &&
    value === value.trim() &&
    !(value.startsWith("=?base64?") && value.endsWith("?=")) &&
    /^[\t\x20-\x7e]*$/u.test(value);
  return plain ? value : "=?base64?" + Buffer.from(value, "utf8").toString("base64") + "?=";
}

/** Transport failures may carry credentials beyond their message; expose only redacted diagnostics. */
class McpEventTransportError extends Error {
  constructor(diagnostic: string) {
    super(diagnostic, { cause: diagnostic });
  }
}

/**
 * MCP 2 requests have their own metadata and no initialize handshake. Reuse the
 * existing bounded JSON/SSE transport and auth owner rather than a second HTTP client.
 */
export async function requestMcpEvent(params: {
  serverName: string;
  server: unknown;
  method: McpEventRequestMethod;
  params?: Record<string, unknown>;
  cfg?: OpenClawConfig;
  agentDir?: string;
  requesterScope?: SessionMcpRequesterScope;
  signal?: AbortSignal;
  onNotification?: (method: string, params: Record<string, unknown>) => Promise<void>;
  assertCurrent: () => void;
}): Promise<unknown> {
  params.assertCurrent();
  const config = resolveMcpTransportConfig(params.serverName, params.server);
  if (config?.kind !== "http" || config.transportType !== "streamable-http") {
    throw new Error("MCP Events requires a configured Streamable HTTP server.");
  }
  const stream = params.method === "events/stream";
  if (stream && (!params.signal || !params.onNotification)) {
    throw new Error("MCP Events streams require cancellation and a notification handler.");
  }
  const watchdog = new AbortController();
  const deadline = stream ? watchdog.signal : AbortSignal.timeout(config.requestTimeoutMs);
  const signal = params.signal ? AbortSignal.any([params.signal, deadline]) : deadline;
  const assertCurrent = () => {
    signal.throwIfAborted();
    params.assertCurrent();
  };
  const [{ resolveMcpTransport }, { redactMcpDiagnosticError }] = await Promise.all([
    import("./mcp-transport.js"),
    import("./mcp-error.js"),
  ]);
  assertCurrent();
  const resolved = resolveMcpTransport(params.serverName, params.server, {
    cfg: params.cfg,
    agentDir: params.agentDir,
    requesterScope: params.requesterScope,
    // SEP-3415 routes events/poll, subscribe, and unsubscribe by event name; events/list has none.
    requestHeaders: {
      "Mcp-Method": params.method,
      ...(typeof params.params?.name === "string"
        ? { "Mcp-Name": encodeMcpHeaderValue(params.params.name) }
        : {}),
    },
    beforeRequest: assertCurrent,
  });
  if (!resolved || resolved.transportType !== "streamable-http") {
    throw new Error("MCP Events connection is unavailable for this subscription owner.");
  }
  const transport = resolved.transport;
  transport.setProtocolVersion(MCP_EVENTS_PROTOCOL_VERSION);
  const id = randomUUID();
  const response = createDeferredCore<unknown>();
  // start/authority can fail before the response is awaited.
  void response.promise.catch(() => undefined);
  let timer: ReturnType<typeof setTimeout> | undefined;
  let idleMs = config.requestTimeoutMs;
  let active = false;
  let queued = 0;
  let drainingBacklog = false;
  let deliveries = Promise.resolve();
  const armWatchdog = () => {
    clearTimeout(timer);
    timer = setTimeout(() => watchdog.abort(new Error("MCP Events stream timed out.")), idleMs);
    timer.unref();
  };
  const callbacks = {
    onmessage: (message: JSONRPCMessage) => {
      if (drainingBacklog) {
        return;
      }
      if (stream && !("id" in message) && "method" in message) {
        const frame = message.params;
        if (
          !isRecord(frame) ||
          !isRecord(frame._meta) ||
          frame._meta["io.modelcontextprotocol/subscriptionId"] !== id ||
          !message.method.startsWith("notifications/events/")
        ) {
          return;
        }
        if (message.method === "notifications/events/active") {
          const heartbeat = frame.heartbeatMs;
          if (typeof heartbeat !== "number" || !Number.isSafeInteger(heartbeat) || heartbeat <= 0) {
            watchdog.abort(new Error("Invalid MCP Events heartbeat interval."));
            return;
          }
          active = true;
          idleMs = Math.min(2_147_483_647, heartbeat * 3);
        }
        if (!active) {
          watchdog.abort(new Error("MCP Events stream is out of sequence."));
          return;
        }
        if (queued >= 32) {
          // Close the transport, then join the accepted prefix in finally. The next
          // request resumes after its durable writes. External cancellation still applies.
          drainingBacklog = true;
          clearTimeout(timer);
          response.reject(new Error("MCP Events stream exceeded its backlog."));
          return;
        }
        queued++;
        armWatchdog();
        deliveries = deliveries.then(async () => {
          assertCurrent();
          await params.onNotification!(message.method, frame);
          queued--;
        });
        void deliveries.catch((error: unknown) => watchdog.abort(error));
        return;
      }
      if (!("id" in message) || message.id !== id) {
        return;
      }
      if ("error" in message) {
        const reason = isRecord(message.error.data) ? message.error.data.reason : undefined;
        response.reject(
          new McpEventRequestError(
            message.error.code,
            typeof reason === "string" && /^[a-z_]{1,64}$/.test(reason) ? reason : undefined,
          ),
        );
      } else if ("result" in message) {
        if (
          stream &&
          (message.result.resultType !== "complete" ||
            !isRecord(message.result._meta) ||
            message.result._meta["io.modelcontextprotocol/subscriptionId"] !== id)
        ) {
          response.reject(new Error("Invalid MCP Events stream result."));
        } else {
          void deliveries.then(() => response.resolve(message.result), response.reject);
        }
      } else {
        response.reject(new Error("MCP Events received an invalid response."));
      }
    },
    onerror: (error: Error) => response.reject(error),
    onclose: () => response.reject(new Error("MCP Events connection closed.")),
  } satisfies Pick<Transport, "onmessage" | "onerror" | "onclose">;
  // SDK transports use a single owned callback set rather than EventTarget listeners.
  Object.assign(transport, callbacks);
  const onAbort = () => response.reject(signal.reason);
  signal.addEventListener("abort", onAbort, { once: true });
  let sending: Promise<void> | undefined;
  try {
    assertCurrent();
    if (stream) {
      armWatchdog();
    }
    await transport.start();
    assertCurrent();
    sending = transport.send({
      jsonrpc: "2.0",
      id,
      method: params.method,
      params: {
        ...params.params,
        _meta: {
          "io.modelcontextprotocol/protocolVersion": MCP_EVENTS_PROTOCOL_VERSION,
          "io.modelcontextprotocol/clientInfo": { name: "openclaw", version: VERSION },
          "io.modelcontextprotocol/clientCapabilities": {},
        },
      },
    });
    void sending.catch(response.reject);
    const result = await response.promise;
    assertCurrent();
    return result;
  } catch (error) {
    if (error instanceof McpEventRequestError) {
      throw error;
    }
    throw new McpEventTransportError(redactMcpDiagnosticError(error));
  } finally {
    clearTimeout(timer);
    signal.removeEventListener("abort", onAbort);
    // Closing cancels a still-open SSE response after its final JSON-RPC result.
    try {
      await transport.close();
      await sending?.catch(() => undefined);
      await deliveries.catch(() => undefined);
    } finally {
      Object.assign(transport, { onmessage: undefined, onerror: undefined, onclose: undefined });
    }
  }
}
