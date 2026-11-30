import { expect, test } from "bun:test"
import { LLM } from "@opencode/ai"
import { OpenAIChat } from "@opencode/ai/protocols"
import { Auth, LLMClient, RequestExecutor } from "@opencode/ai/route"
import { Effect, Layer, Stream } from "effect"
import { FetchHttpClient } from "effect/unstable/http"
import { ModelBudget } from "../src/model-budget.js"
import { KV } from "../src/kv.js"
import { LayerNode } from "@opencode/util/effect/layer-node"

test("marks a call workspace-key only when it is sent through the host model gateway", async () => {
  const seen: Array<{ path: string; workspaceKey: unknown }> = []
  const server = Bun.serve({
    port: 0,
    async fetch(req) {
      const path = new URL(req.url).pathname
      const body = (await req.json()) as Record<string, unknown>
      seen.push({ path, workspaceKey: body.workspace_key })
      if (path === "/reserve" || path === "/complete" || path === "/cancel") return Response.json({ ok: true })
      return new Response(
        'data: {"id":"c1","object":"chat.completion.chunk","model":"test","choices":[{"index":0,"delta":{"content":"hi"},"finish_reason":"stop"}],"usage":{"prompt_tokens":4,"completion_tokens":1,"total_tokens":5}}\n\ndata: [DONE]\n\n',
        { headers: { "content-type": "text/event-stream" } },
      )
    },
  })
  const layer = Layer.merge(
    LayerNode.compile(KV.node),
    LLMClient.layer.pipe(Layer.provide(RequestExecutor.layer.pipe(Layer.provide(FetchHttpClient.layer)))),
  )
  const send = (baseURL: string) =>
    Effect.gen(function* () {
      const base = yield* LLMClient.Service
      const journal = yield* KV.Service
      const client = ModelBudget.make(base, server.url.origin, "test", journal, 128)
      const request = LLM.request({
        model: OpenAIChat.route.with({ endpoint: { baseURL }, auth: Auth.bearer("gateway-secret") }).model({ id: "test" }),
        http: { headers: { "x-opencode-session": "s-gateway", "x-opencode-input": "msg_gateway" } },
        prompt: "hello",
        generation: { maxTokens: 64 },
      })
      return yield* client.stream(request).pipe(Stream.runCollect)
    }).pipe(Effect.provide(layer))
  const previous = process.env.KRUCIBLE_MODEL_GATEWAY_URL
  process.env.KRUCIBLE_MODEL_GATEWAY_URL = server.url.origin + "/gw"
  try {
    await Effect.runPromise(send(server.url.origin + "/gw/openrouter"))
    expect(seen).toEqual([
      { path: "/reserve", workspaceKey: true },
      { path: "/gw/openrouter/chat/completions", workspaceKey: undefined },
      { path: "/complete", workspaceKey: true },
    ])
    seen.length = 0
    // A look-alike prefix is not the gateway.
    await Effect.runPromise(send(server.url.origin + "/gwx/v1"))
    expect(seen.map((s) => s.workspaceKey)).toEqual([undefined, undefined, undefined])
    seen.length = 0
    // Without a gateway configured, nothing is a workspace-key call.
    delete process.env.KRUCIBLE_MODEL_GATEWAY_URL
    await Effect.runPromise(send(server.url.origin + "/gw/openrouter"))
    expect(seen.map((s) => s.workspaceKey)).toEqual([undefined, undefined, undefined])
  } finally {
    if (previous === undefined) delete process.env.KRUCIBLE_MODEL_GATEWAY_URL
    else process.env.KRUCIBLE_MODEL_GATEWAY_URL = previous
    server.stop(true)
  }
})
