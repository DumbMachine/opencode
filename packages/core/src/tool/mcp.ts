export * as McpTool from "./mcp.js"

import { ToolFailure } from "@opencode/ai"
import { McpEvent } from "@opencode/schema/mcp-event"
import { Context, Effect, Fiber, type JsonSchema, Layer, PubSub, Semaphore, Stream } from "effect"
import { makeLocationNode } from "@opencode/util/effect/app-node"
import { extension } from "mime-types"
import { Bus } from "../bus.js"

import { Mcp } from "../mcp/index.js"
import { Mime } from "../mime.js"
import { Permission } from "../permission.js"
import { Tool } from "../tool.js"
import { ToolOutput } from "../tool-output.js"
import { ReadToolFileSystem } from "./read-filesystem.js"

// A person's answer to the permission prompt reaches the model as the tool
// result: an expiry says nothing ran, and a decline with feedback carries what
// they said. Anything else stays a generic failure without internal detail.
const toolFailure = (error: unknown, tool: string) => {
  if (error instanceof ToolFailure) return error
  if (error instanceof Permission.ExpiredError) return new ToolFailure({ message: error.message })
  if (error instanceof Permission.BlockedError) return new ToolFailure({ message: error.message, error })
  if (error instanceof Permission.CorrectedError) return new ToolFailure({ message: error.feedback, error })
  return new ToolFailure({ message: `Unable to execute ${tool}`, error })
}

/**
 * Registry namespace and permission action names for MCP tools.
 */
export const namespace = (server: string) => server.replace(/[^a-zA-Z0-9_-]/g, "_")
export const name = (server: string, tool: string) => `${namespace(server)}_${tool.replace(/[^a-zA-Z0-9_-]/g, "_")}`

/**
 * `_meta` key an MCP server sets on a tool in tools/list to say which input
 * fields name what one call acts on:
 *
 *   { "opencode.ai/permission": { "fields": ["resource", "operation"], "items": ["calls"] } }
 *
 * Each call's permission resources are the `fields` values joined with ":",
 * taken from the input itself and from every object in each `items` array
 * (dotted paths). Rules can then target part of a multiplexed tool, the way
 * bash rules target one command. An entry missing any field yields nothing,
 * and a call with no entries keeps the resource "*".
 */
export const permissionMetaKey = "opencode.ai/permission"

/**
 * `_meta` key an MCP server sets on a tool to keep its full signature in the
 * Code Mode catalog, however small the catalog's budget:
 *
 *   { "opencode.ai/codemode": { "pinned": true } }
 *
 * The catalog otherwise lists the cheapest signatures first, so a server's
 * core tools, whose inputs are the largest, are the first to be hidden.
 */
export const codeModeMetaKey = "opencode.ai/codemode"

export const pinned = (meta: unknown) => record(record(meta)?.[codeModeMetaKey])?.pinned === true

const toolOptions = (tool: Mcp.Tool): Tool.Options =>
  tool.codemode === false
    ? { namespace: namespace(tool.server), codemode: false, group: "mcp" }
    : {
        namespace: namespace(tool.server),
        codemode: true,
        group: "mcp",
        ...(pinned(tool._meta) ? { pinned: true } : {}),
      }

/**
 * What a permission request shows for one MCP call: the tool and the exact
 * arguments. A call made from Code Mode is asked for on its own, so the person
 * approves this call and not the whole program that makes it.
 */
export const requestMetadata = (server: string, tool: string, args: Record<string, unknown>) => ({
  tool: name(server, tool),
  request: args,
})

const nonEmpty = (value: unknown) => (typeof value === "string" && value.trim() !== "" ? value.trim() : undefined)
const strings = (value: unknown) =>
  Array.isArray(value) ? value.map(nonEmpty).filter((item): item is string => item !== undefined) : []
const record = (value: unknown) =>
  value !== null && typeof value === "object" && !Array.isArray(value) ? (value as Record<string, unknown>) : undefined

export function permissionResources(meta: unknown, input: Record<string, unknown>): string[] {
  const declared = record(record(meta)?.[permissionMetaKey])
  const fields = strings(declared?.fields)
  if (fields.length === 0) return ["*"]
  const entry = (value: unknown) => {
    const item = record(value)
    const parts = fields.map((field) => nonEmpty(item?.[field]))
    return parts.every((part) => part !== undefined) ? [parts.join(":")] : []
  }
  const items = strings(declared?.items).flatMap((path) => {
    const list = path.split(".").reduce<unknown>((value, key) => record(value)?.[key], input)
    return Array.isArray(list) ? list.flatMap(entry) : []
  })
  const found = [...new Set([...entry(input), ...items])]
  return found.length === 0 ? ["*"] : found
}

export interface Interface {
  /**
   * Wait for the initial MCP tool registration, give servers still connecting a bounded chance to
   * finish, then bring the registry up to date without waiting for the debounced reload.
   */
  readonly flush: Effect.Effect<void>
  /** Builds request-local tools backed by the supplied MCP execution. */
  readonly tools: (mcp: Mcp.Execution) => Effect.Effect<ReadonlyArray<Tool.Info>>
}

export class Service extends Context.Service<Service, Interface>()("@opencode/McpTool") {}

export const layer = Layer.effect(
  Service,
  Effect.gen(function* () {
    const mcp = yield* Mcp.Service
    const tools = yield* Tool.Service
    const bus = yield* Bus.Service
    const permission = yield* Permission.Service
    const toolOutput = yield* ToolOutput.Service
    const lock = Semaphore.makeUnsafe(1)
    let discovered: Mcp.Tool[] = []

    const requestTools: Interface["tools"] = Effect.fn("McpTool.tools")(function* (execution) {
      const found = yield* execution.tools()
      return found.map((tool): Tool.Info => {
        const schema = (tool.inputSchema ?? {}) as JsonSchema.JsonSchema
        return {
            name: tool.name,
            options: toolOptions(tool),
            description: tool.description ?? "",
            input: {
              ...schema,
              type: "object",
              properties: schema.properties ?? {},
              additionalProperties: false,
            },
            output: (tool.outputSchema ?? {}) as JsonSchema.JsonSchema,
            execute: (input, context) =>
              Effect.gen(function* () {
                const args = (input ?? {}) as Record<string, unknown>
                const resources = permissionResources(tool._meta, args)
                // Access does not preflight tools/call. OpenCode's own rule is
                // the only client check, and interactive Access tools are allowed.
                // Role admission happens inside the tool handler.
                yield* permission.assert({
                  action: name(tool.server, tool.name),
                  resources,
                  save: resources,
                  metadata: requestMetadata(tool.server, tool.name, args),
                  sessionID: context.sessionID,
                  agent: context.agent,
                  source: {
                    type: "tool",
                    messageID: context.messageID,
                    ...(context.inputID === undefined ? {} : { inputID: context.inputID }),
                    id: context.id,
                  },
                })
                const result = yield* execution.callTool({
                  server: tool.server, name: tool.name, args, sessionID: context.sessionID,
                }).pipe(Effect.catchTags({
                  "MCP.NotFoundError": (error) => new ToolFailure({ message: `MCP server "${error.server}" is not available` }),
                  "MCP.ToolCallError": (error) => new ToolFailure({ message: error.message }),
                }))
                if (result.isError)
                  return yield* new ToolFailure({
                    message:
                      result.content
                        .flatMap((part) => (part.type === "text" ? [part.text] : []))
                        .join("\n")
                        .trim() || "MCP tool returned an error",
                  })
                const content = result.content.map((part) =>
                  part.type === "text"
                    ? { type: "text" as const, text: part.text }
                    : { type: "file" as const, uri: `data:${part.mimeType};base64,${part.data}`, mime: part.mimeType },
                )
                const text = content.flatMap((part) => (part.type === "text" ? [part.text] : [])).join("\n")
                return {
                  output: result.structured ?? (text === "" ? null : text),
                  ...(result.meta === undefined ? {} : { metadata: { mcp: result.meta } }),
                  ...(content.length === 0 ? {} : { content }),
                }
              }).pipe(
                Effect.mapError((error) => toolFailure(error, name(tool.server, tool.name))),
              ),
          }
      })
    })

    // Register once after initial discovery; only subsequent updates need a debounced reload.
    const initial = yield* lock
      .withPermit(
        Effect.gen(function* () {
          discovered = yield* mcp.tools()
          yield* tools.transform((editor) => {
            for (const tool of discovered) {
              editor.add({
                name: tool.name,
                options: toolOptions(tool),
                description: tool.description ?? "",
                input: (tool.inputSchema ?? { type: "object", properties: {} }) as JsonSchema.JsonSchema,
                output: (tool.outputSchema ?? {}) as JsonSchema.JsonSchema,
                execute: (input, context) =>
                  Effect.gen(function* () {
                    const args = (input ?? {}) as Record<string, unknown>
                    const resources = permissionResources(tool._meta, args)
                    yield* permission.assert({
                      action: name(tool.server, tool.name),
                      resources,
                      save: resources,
                      metadata: requestMetadata(tool.server, tool.name, args),
                      sessionID: context.sessionID,
                      agent: context.agent,
                      source: {
                        type: "tool",
                        messageID: context.messageID,
                        ...(context.inputID === undefined ? {} : { inputID: context.inputID }),
                        id: context.id,
                      },
                    })
                    const result = yield* mcp
                      .callTool({
                        server: tool.server,
                        name: tool.name,
                        args,
                        sessionID: context.sessionID,
                      })
                      .pipe(
                        Effect.catchTags({
                          "MCP.NotFoundError": (error) =>
                            new ToolFailure({ message: `MCP server "${error.server}" is not available` }),
                          "MCP.ToolCallError": (error) => new ToolFailure({ message: error.message }),
                        }),
                      )
                    if (result.isError)
                      return yield* new ToolFailure({
                        message:
                          result.content
                            .flatMap((part) => (part.type === "text" ? [part.text] : []))
                            .join("\n")
                            .trim() || "MCP tool returned an error",
                      })
                    const content = yield* Effect.forEach(result.content, (part) => toContent(part, toolOutput))
                    const text = content.flatMap((part) => (part.type === "text" ? [part.text] : [])).join("\n")
                    const output = () => {
                      if (result.structured !== undefined) return result.structured
                      if (text === "") return null
                      // Agents assume JSON returned as text is already an object, so parse it when the server declares no schema.
                      if (tool.outputSchema === undefined && (text.startsWith("{") || text.startsWith("["))) {
                        try {
                          return JSON.parse(text)
                        } catch {}
                      }
                      return text
                    }
                    return {
                      output: output(),
                      ...(content.length === 0 ? {} : { content }),
                    }
                  }).pipe(
                    Effect.mapError((error) => toolFailure(error, name(tool.server, tool.name))),
                  ),
              })
            }
          })
        }),
      )
      .pipe(Effect.forkScoped)
    const reconcile = lock.withPermit(
      Effect.gen(function* () {
        discovered = yield* mcp.tools()
        yield* tools.reload()
      }),
    )

    // Servers announce tools in bursts and each read loads the whole catalog, so settle and refresh
    // once. The bus subscription stays eager; only the already-open sliding subscription is debounced.
    const changes = yield* PubSub.sliding<void>(1)
    yield* bus.subscribe(McpEvent.ToolsChanged).pipe(
      Stream.runForEach(() => PubSub.publish(changes, undefined)),
      Effect.forkScoped({ startImmediately: true }),
    )
    const updates = yield* PubSub.subscribe(changes)
    yield* Stream.fromSubscription(updates).pipe(
      Stream.debounce("100 millis"),
      Stream.runForEach(() => reconcile),
      Effect.forkScoped({ startImmediately: true }),
    )
    return Service.of({
      flush: Effect.gen(function* () {
        yield* Fiber.await(initial)
        yield* mcp.awaitStartup()
        // Each catalog refresh creates new tool objects, so identity shows whether the registry is behind.
        const current = yield* mcp.tools()
        if (current.length !== discovered.length || current.some((tool, index) => tool !== discovered[index]))
          yield* reconcile
      }),
      tools: requestTools,
    })
  }),
)

// Only media the read tool also accepts is sent inline; other types would fail request lowering on every later turn.
const toContent = Effect.fnUntraced(function* (part: Mcp.ToolResultContent, toolOutput: ToolOutput.Interface) {
  if (part.type === "text") return { type: "text" as const, text: part.text }
  const mime = part.mimeType.split(";", 1)[0].trim().toLowerCase()
  if (ReadToolFileSystem.MEDIA_MIMES.has(mime))
    return { type: "file" as const, uri: `data:${part.mimeType};base64,${part.data}`, mime: part.mimeType }
  const bytes = Buffer.from(part.data, "base64")
  const label = part.uri ?? "content"
  if (Mime.isTextual(mime))
    return { type: "text" as const, text: `[Resource ${label} (${part.mimeType})]\n${bytes.toString("utf8")}` }
  const ext = extension(mime)
  const file = yield* toolOutput.save(bytes, ext ? `.${ext}` : "")
  return {
    type: "text" as const,
    text: `[Binary resource ${label} (${part.mimeType}, ${bytes.byteLength} bytes) saved to ${file}]`,
  }
})

export const node = makeLocationNode({
  service: Service,
  layer,
  deps: [Tool.node, Mcp.node, Bus.node, Permission.node, ToolOutput.node],
})
