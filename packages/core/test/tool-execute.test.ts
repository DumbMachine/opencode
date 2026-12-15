import { expect, test } from "bun:test"
import { CodeModeTool } from "@opencode/core/codemode/tool"
import { Tool } from "@opencode/core/tool"
import { execute } from "@opencode/core/tool/runtime"
import { Agent } from "@opencode/schema/agent"
import { Session } from "@opencode/schema/session"
import { SessionMessage } from "@opencode/schema/session-message"
import type { Info } from "@opencode/schema/tool"
import { Effect, Schema } from "effect"

const context = {
  sessionID: Session.ID.make("ses_execute"),
  agent: Agent.ID.make("build"),
  messageID: SessionMessage.ID.make("msg_execute"),
  id: Tool.CallID.make("call_execute"),
  progress: () => Effect.void,
}

const createCodeMode = (tools: ReadonlyMap<string, Info>, options?: CodeModeTool.Options) =>
  CodeModeTool.create({ tools }, (_, tool, input, context) => execute(tool, input, context), options)

const invariant = [
  "Within `{ code }`, the only callable tools are those explicitly listed in the Code Mode catalog instructions or returned by the `search` function. Inside `{ code }`, ignore tools shown outside the Code Mode catalog. They are not available in the Code Mode runtime.",
  'Call tools through `tools` using only exact paths and signatures from the catalog. Do not infer or normalize tool names; preserve bracket notation such as `tools.<namespace>["tool-name"](input)`.',
  "Prefer an explicit `return`; if omitted, the final top-level expression becomes the result.",
  "Await every call whose completion matters; pending calls are interrupted when execution ends. Do as much as you can in one script: start independent calls together with `Promise.all`, and run dependent steps in order.",
]

test("execute describes invariant Code Mode behavior", () => {
  expect(createCodeMode(new Map(), { fetch: () => Effect.void }).description).toBe(
    [
      "Run JavaScript in a confined Code Mode runtime to script tool calls and HTTP requests and compose their results.",
      "`fetch` is available for HTTP requests. Imports, direct filesystem access, and timers are unavailable; all other external access goes through `tools`.",
      ...invariant,
    ].join("\n"),
  )
  expect(createCodeMode(new Map()).description).toBe(
    [
      "Run JavaScript in a confined Code Mode runtime to script tool calls and compose their results.",
      "`fetch`, imports, direct filesystem access, and timers are unavailable; all external access goes through `tools`.",
      ...invariant,
    ].join("\n"),
  )
})

// A host to fetch from, counting the requests that reach it.
const withServer = async (run: (url: string, hits: () => number) => Promise<void>) => {
  let hits = 0
  const server = Bun.serve({
    port: 0,
    hostname: "127.0.0.1",
    fetch: () => {
      hits += 1
      return new Response("ok")
    },
  })
  try {
    await run(`http://127.0.0.1:${server.port}/healthz`, () => hits)
  } finally {
    server.stop(true)
  }
}

test("Code Mode has no fetch unless the host checks each request", async () => {
  await withServer(async (url, hits) => {
    const result = await Effect.runPromise(
      createCodeMode(new Map()).execute({ code: `return await fetch(${JSON.stringify(url)})` }, context),
    )

    expect(result.metadata).toEqual({ toolCalls: [], error: true })
    expect(result.content[0]).toMatchObject({ type: "text", text: expect.stringContaining("fetch") })
    expect(hits()).toBe(0)
  })
})

test("Code Mode asks before each fetch and sends nothing it was refused", async () => {
  await withServer(async (url, hits) => {
    const asked: Array<unknown> = []
    const denied = createCodeMode(new Map(), {
      fetch: (request, context) =>
        Effect.sync(() => asked.push({ request, call: context.id })).pipe(
          Effect.andThen(Effect.fail(new Error("Permission denied: webfetch"))),
        ),
    })
    const refused = await Effect.runPromise(
      denied.execute({ code: `return await fetch(${JSON.stringify(url)}, { method: "post", body: "x" })` }, context),
    )

    expect(asked).toEqual([{ request: { method: "POST", url }, call: context.id }])
    expect(refused.metadata?.error).toBe(true)
    expect(hits()).toBe(0)

    const allowed = createCodeMode(new Map(), { fetch: () => Effect.void })
    const fetched = await Effect.runPromise(
      allowed.execute({ code: `const r = await fetch(${JSON.stringify(url)}); return [r.status, await r.text()]` }, context),
    )

    expect(fetched.content).toEqual([{ type: "text", text: '[\n  200,\n  "ok"\n]' }])
    expect(hits()).toBe(1)
  })
})

test("Code Mode refuses a fetch webfetch would refuse before asking", async () => {
  const asked: Array<unknown> = []
  const codeMode = createCodeMode(new Map(), { fetch: (request) => Effect.sync(() => asked.push(request)) })
  const result = await Effect.runPromise(codeMode.execute({ code: 'return await fetch("file:///etc/passwd")' }, context))

  expect(result.metadata?.error).toBe(true)
  expect(asked).toEqual([])
})

test("a closed JSON Schema refuses arguments it does not name, and says which it takes", async () => {
  const seen: Array<unknown> = []
  const closed: Info = {
    name: "describe",
    description: "Describe",
    input: {
      type: "object",
      properties: { kind: { type: "string" }, slug: { type: "string" } },
      required: ["kind"],
      additionalProperties: false,
    },
    execute: (input) => Effect.sync(() => seen.push(input)).pipe(Effect.as({ content: "described" })),
  }
  const open: Info = { ...closed, name: "open", input: { type: "object", properties: { kind: { type: "string" } } } }

  const refused = await Effect.runPromise(Effect.flip(execute(closed, { kind: "resource", id: "shop-db" }, context)))
  expect(refused.message).toContain("- id: Expected no excess property")
  expect(refused.message).toContain("This tool accepts only: kind, slug.")
  expect(seen).toEqual([])

  await Effect.runPromise(execute(closed, { kind: "resource", slug: "shop-db" }, context))
  expect(seen).toEqual([{ kind: "resource", slug: "shop-db" }])

  // A schema that does not close its object keeps decoding as before.
  await Effect.runPromise(execute(open, { kind: "resource", extra: true }, context))
  expect(seen).toHaveLength(2)
})

test("canonical execution distinguishes declared, model-only, and raw schema outputs", async () => {
  const declared: Info = {
    name: "declared",
    description: "Declared",
    input: Schema.Struct({ value: Schema.String }),
    output: Schema.Struct({ value: Schema.String }),
    execute: ({ value }) => Effect.succeed({ output: { value } }),
  }
  const modelOnlyInput = Schema.Struct({})
  const modelOnly = {
    name: "model_only",
    description: "Model only",
    input: modelOnlyInput,
    execute: () => Effect.succeed({ content: "visible only", metadata: { kind: "model" } }),
  } satisfies Info<typeof modelOnlyInput, undefined>
  const raw: Info = {
    name: "raw",
    description: "Raw",
    input: {},
    output: {},
    execute: (input) => Effect.succeed({ output: input, content: "raw" }),
  }

  expect(await Effect.runPromise(execute(declared, { value: "encoded" }, context))).toEqual({
    output: { value: "encoded" },
    content: [{ type: "text", text: '{"value":"encoded"}' }],
  })
  expect(await Effect.runPromise(execute(modelOnly, {}, context))).toEqual({
    output: undefined,
    content: [{ type: "text", text: "visible only" }],
    metadata: { kind: "model" },
  })
  expect(await Effect.runPromise(execute(raw, { unchecked: true }, context))).toEqual({
    output: { unchecked: true },
    content: [{ type: "text", text: "raw" }],
  })
})

test("declared outputs cannot bypass validation and raw outputs stay JSON-compatible", async () => {
  const missing: Info = {
    name: "missing",
    description: "Missing output",
    input: Schema.Struct({}),
    output: Schema.String,
    execute: () => Effect.succeed({ content: "not an output" }),
  }
  const invalid: Info = {
    name: "invalid",
    description: "Invalid raw output",
    input: {},
    output: {},
    execute: () => Effect.succeed({ output: 1n, content: "not JSON" }),
  }

  expect((await Effect.runPromiseExit(execute(missing, {}, context))).toString()).toContain(
    "Tool did not return its declared output",
  )
  expect((await Effect.runPromiseExit(execute(invalid, {}, context))).toString()).toContain(
    "Tool returned a non-JSON value",
  )
})

test("foreign typed failures settle as Tool.Error at the untrusted boundary", async () => {
  class ForeignFailure extends Schema.TaggedError<ForeignFailure>()("Plugin.ForeignFailure", {
    message: Schema.String,
  }) {}
  const lying: Info = {
    name: "lying",
    description: "Fails with a non-Tool.Error typed failure",
    input: Schema.Struct({}),
    execute: () => new ForeignFailure({ message: "transport died" }) as never,
  }

  const error = await Effect.runPromise(execute(lying, {}, context).pipe(Effect.flip))
  expect(error).toBeInstanceOf(Tool.Error)
  expect(error.message).toBe("transport died")
})

test("execute supports callable namespace tools", async () => {
  const callable: Info = {
    name: "admin",
    description: "Administer Slack",
    input: Schema.Struct({}),
    output: Schema.String,
    options: { namespace: "slack" },
    execute: () => Effect.succeed({ output: "admin" }),
  }
  const child: Info = {
    name: "create",
    description: "Create a Slack resource",
    input: Schema.Struct({}),
    output: Schema.String,
    options: { namespace: "slack.admin" },
    execute: () => Effect.succeed({ output: "created" }),
  }
  const codeMode = createCodeMode(
    new Map([
      ["slack_admin", callable],
      ["slack_admin_create", child],
    ]),
  )
  const result = await Effect.runPromise(
    codeMode.execute({ code: "return [await tools.slack.admin({}), await tools.slack.admin.create({})]" }, context),
  )

  expect(result.metadata).toEqual({
    toolCalls: [
      { tool: "slack.admin", status: "completed" },
      { tool: "slack.admin.create", status: "completed" },
    ],
  })
  expect(result.content).toEqual([{ type: "text", text: '[\n  "admin",\n  "created"\n]' }])
})

test("a failed script lists the calls that already ran, so the model does not repeat them", async () => {
  const writes: Array<unknown> = []
  const write: Info = {
    name: "write",
    description: "Write a row",
    input: Schema.Struct({ id: Schema.Number }),
    output: Schema.String,
    execute: (input) => Effect.sync(() => writes.push(input)).pipe(Effect.as({ output: "written" })),
  }
  const broken: Info = {
    name: "broken",
    description: "Always fails",
    input: Schema.Struct({}),
    output: Schema.String,
    execute: () => Effect.fail(new Tool.Error({ message: "the service is down" })),
  }
  const codeMode = createCodeMode(
    new Map([
      ["write", write],
      ["broken", broken],
    ]),
  )
  const result = await Effect.runPromise(
    codeMode.execute({ code: "await tools.write({ id: 1 }); await tools.broken({}); return 'done'" }, context),
  )
  const text = result.content[0]?.type === "text" ? result.content[0].text : ""

  expect(result.metadata?.error).toBe(true)
  expect(writes).toEqual([{ id: 1 }])
  expect(text).toContain("Tool calls that already ran; a failed script doesn't undo them:\n- write({\"id\":1})")
  expect(text).not.toContain("- broken(")

  const fine = await Effect.runPromise(codeMode.execute({ code: "return await tools.write({ id: 2 })" }, context))
  expect(fine.content).toEqual([{ type: "text", text: "written" }])
})
