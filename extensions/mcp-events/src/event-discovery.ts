import { validateJsonSchemaValue } from "openclaw/plugin-sdk/json-schema-runtime";
import type { resolveMcpEventSourceOptions } from "./config.js";
import { advertisesEvents, parseEventCatalog } from "./protocol.js";
import type { McpEventsDependencies } from "./types.js";

export async function discoverEvent(
  source: Awaited<ReturnType<McpEventsDependencies["prepareSource"]>>,
  options: ReturnType<typeof resolveMcpEventSourceOptions>,
  signal: AbortSignal,
) {
  const discovered = await source.request("server/discover", {}, signal);
  source.assertCurrent();
  if (!advertisesEvents(discovered)) {
    throw new Error("Configured MCP server does not advertise MCP 2.0 events");
  }
  return readEventDefinition(source, options.name, options.arguments, signal);
}

export async function readEventDefinition(
  source: Awaited<ReturnType<McpEventsDependencies["prepareSource"]>>,
  name: string,
  args: Record<string, unknown>,
  signal: AbortSignal,
) {
  let cursor: string | undefined;
  const seen = new Set<string>();
  let definition;
  for (let page = 0; page < 100; page++) {
    const catalog = parseEventCatalog(
      await source.request("events/list", cursor ? { cursor } : {}, signal),
    );
    source.assertCurrent();
    definition = catalog.events.find((event) => event.name === name);
    if (definition || !catalog.nextCursor) {
      break;
    }
    if (seen.has(catalog.nextCursor)) {
      throw new Error("MCP event catalog cursor repeated");
    }
    seen.add(catalog.nextCursor);
    cursor = catalog.nextCursor;
  }
  if (
    !definition ||
    !validateJsonSchemaValue({ schema: definition.inputSchema, value: args }).ok
  ) {
    throw new Error("MCP event or subscription arguments are unavailable");
  }
  return definition;
}
