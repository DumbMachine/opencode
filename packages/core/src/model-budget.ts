export * as ModelBudget from "./model-budget.js"

import {
  AIError,
  type ContentPart,
  HttpContext,
  LLMEvent,
  LLMRequest,
  LLMResponse,
  QuotaExceededError,
  UnsupportedOperationError,
  type ToolEntry,
} from "@opencode/ai"
import { LLMClient, type LLMClientShape } from "@opencode/ai/route"
import { Cause, Effect, Exit, Layer, Option, Schema, Schedule, Semaphore, Stream } from "effect"
import { KV } from "./kv.js"
import { Token } from "./util/token.js"

const failure = (message: string, http?: HttpContext) =>
  new AIError({ reason: new QuotaExceededError({ message, http }) })
const tokenCount = Schema.Int.check(
  Schema.isGreaterThanOrEqualTo(0),
  Schema.isLessThanOrEqualTo(Number.MAX_SAFE_INTEGER),
)
const completion = Schema.Struct({
  operation: Schema.Literals(["complete", "cancel"]),
  session_id: Schema.String,
  input_id: Schema.optionalKey(Schema.String),
  attempt_id: Schema.String,
  provider_id: Schema.String,
  model_id: Schema.String,
  workspace_key: Schema.optionalKey(Schema.Boolean),
  usage: Schema.Struct({
    input: tokenCount,
    output: tokenCount,
    reasoning: tokenCount,
    cache_read: tokenCount,
    cache_write: tokenCount,
  }),
})
// Native adapters bind coverage to an owned prepared request, never a serialized
// header, model price override, tool argument, or mutable credential selection.
const providerCoverage = new WeakMap<LLMRequest, string>()
export function coverProviderCost(request: LLMRequest, baseURL: string) {
  if (request.model.route.endpoint.baseURL !== baseURL)
    throw failure("Provider billing coverage does not match the selected route")
  providerCoverage.set(request, baseURL)
}

// The host's model gateway serves a request with the workspace's own provider
// key. A request is billed as a workspace-key call only when the route it is
// physically sent on is the gateway, which never forwards with a host key.
const workspaceKeyRoute = (baseURL: unknown) => {
  const gateway = process.env.KRUCIBLE_MODEL_GATEWAY_URL
  if (!gateway || typeof baseURL !== "string") return undefined
  return baseURL === gateway || baseURL.startsWith(gateway + "/") ? baseURL : undefined
}

const journalPrefix = "model-budget:callbacks/"
const sessionPrefix = (session: string) => `${journalPrefix}${encodeURIComponent(session)}/`
const journalKey = (record: typeof completion.Type) => `${sessionPrefix(record.session_id)}${record.attempt_id}`
const zeroUsage = { input: 0, output: 0, reasoning: 0, cache_read: 0, cache_write: 0 }
const gatewayTimeouts = new Set([408, 504, 524])
// Request-level refusals: the provider declined before generating. Server
// errors, content-policy blocks and transport failures stay estimate-billed
// because the provider may have processed the prompt.
const unbilledRefusals = new Set(["RateLimit", "QuotaExceeded", "Authentication", "NoRoute", "InvalidRequest"])

const hasOpaqueInput = (request: LLMRequest) =>
  request.messages.some((message) =>
    message.content.some(
      (part) =>
        part.type === "media" ||
        (part.type === "tool-result" &&
          part.result.type === "content" &&
          part.result.value.some((content) => content.type === "file")),
    ),
  )

// A byte bound avoids tokenizer/network work on the first-token path. For
// media that can expand at the provider, reserve the entire model input window.
export const inputBound = (request: LLMRequest) => {
  const text = JSON.stringify({ system: request.system, messages: request.messages, tools: request.tools })
  const limit = request.model.inputLimit
  if (limit !== undefined && (!Number.isSafeInteger(limit) || limit < 1))
    throw new Error("Model has an invalid input limit for billing")
  if (hasOpaqueInput(request)) {
    if (limit === undefined) throw new Error("Model has no input limit for media billing")
    return limit
  }
  const bytes = new TextEncoder().encode(text).byteLength + 256 * (request.messages.length + request.tools.length + 1)
  // The provider cannot accept more than its model's input window. A local
  // byte upper bound must never reserve more tokens than that entire window.
  return limit === undefined ? bytes : Math.min(bytes, limit)
}

// Providers tokenize an image to a bounded size (about 1,600 tokens for a
// full-resolution Anthropic image; OpenAI and Gemini use fewer). Admission
// estimates one image at that size instead of the whole context window, which
// made every later call in a chat with a screenshot hold a full window.
export const IMAGE_TOKEN_ESTIMATE = 1600

const isImage = (mime: string | undefined) => mime?.toLowerCase().startsWith("image/") === true

// Documents, audio, and video can expand to the whole window at the provider.
const hasUnboundedMedia = (request: LLMRequest) =>
  request.messages.some((message) =>
    message.content.some(
      (part) =>
        (part.type === "media" && part.media.kind !== "image") ||
        (part.type === "tool-result" &&
          part.result.type === "content" &&
          part.result.value.some((content) => content.type === "file" && !isImage(content.mime))),
    ),
  )

// Customer admission uses the same approximate text token accounting as
// compaction. UTF-8/non-ASCII text is not an exact tokenizer measurement; the
// separate byte/model bound remains authoritative for maximum exposure.
export const inputEstimate = (request: LLMRequest, bound = inputBound(request)) => {
  if (hasUnboundedMedia(request)) return bound
  const estimateTool = (tool: ToolEntry): number =>
    Token.estimate(tool.name + (tool.description ?? "")) +
    (tool.type === "tool"
      ? Token.estimate(JSON.stringify(tool.inputSchema))
      : tool.tools.reduce((sum, entry) => sum + estimateTool(entry), 0))
  const estimatePart = (part: ContentPart): number => {
    if (part.type === "effort") return 0
    if (part.type === "media") return IMAGE_TOKEN_ESTIMATE
    if (part.type === "compaction") return Token.estimate(part.text ?? "")
    if (part.type === "text" || part.type === "reasoning") return Token.estimate(part.text)
    if (part.type === "tool-call")
      return Token.estimate(part.id + part.name + (part.namespace ?? "") + (JSON.stringify(part.input) ?? ""))
    const overhead = Token.estimate(part.id + part.name + (part.namespace ?? ""))
    if (part.result.type === "content")
      return (
        overhead +
        part.result.value.reduce(
          (sum, content) => sum + (content.type === "text" ? Token.estimate(content.text) : IMAGE_TOKEN_ESTIMATE),
          0,
        )
      )
    return (
      overhead +
      Token.estimate(
        typeof part.result.value === "string" ? part.result.value : (JSON.stringify(part.result.value) ?? ""),
      )
    )
  }
  return Math.min(
    bound,
    request.system.reduce((sum, part) => sum + Token.estimate(part.text), 0) +
      request.tools.reduce((sum, tool) => sum + estimateTool(tool), 0) +
      request.messages.reduce(
        (sum, message) =>
          sum + Token.estimate(message.role) + message.content.reduce((total, part) => total + estimatePart(part), 0),
        0,
      ),
  )
}

/**
 * Billing observes a model request; it never reshapes it. How much a reply may
 * write is the session's and the provider protocol's decision, exactly as it is
 * without a budget. Admission needs only a positive balance, so the bounds here
 * are reported to the host for its records and estimate, not enforced.
 *
 * `typicalOutput` sizes the admission estimate, and stands in for the bound
 * when neither the request nor the model declares one.
 */
export const make = (
  client: LLMClientShape,
  endpoint: string,
  token: string,
  kv: KV.Interface,
  typicalOutput = 8192,
) => {
  const outputBounds = (request: LLMRequest) => {
    const window = request.model.outputLimit
    if (window !== undefined && (!Number.isSafeInteger(window) || window < 1))
      throw failure("Model has an invalid output limit for billing")
    // A requested cap binds only on endpoints that accept one; otherwise the model's window is the bound.
    const requested =
      request.model.compatibility?.supportsMaxOutputTokens === false ? undefined : request.generation?.maxTokens
    const maxTokens =
      requested !== undefined && window !== undefined
        ? Math.min(requested, window)
        : (requested ?? window ?? (request.model.compatibility?.supportsMaxOutputTokens === false ? undefined : typicalOutput))
    if (maxTokens === undefined || !Number.isSafeInteger(maxTokens) || maxTokens < 1)
      throw failure("Model has no enforceable output limit for billing")
    const outputEstimate = Math.min(typicalOutput, request.generation?.maxTokens ?? maxTokens, maxTokens)
    if (!Number.isSafeInteger(outputEstimate) || outputEstimate < 1)
      throw failure("Model has an invalid output estimate for billing")
    return { outputEstimate, maxTokens }
  }
  const prepareRequest = (request: LLMRequest) =>
    Effect.gen(function* () {
      const session = request.http?.headers?.["x-opencode-session"]
      const inputID = request.http?.headers?.["x-opencode-input"]
      const shaped = client.prepareRequest ? yield* client.prepareRequest(request) : request
      if (
        shaped.http?.headers?.["x-opencode-session"] !== session ||
        shaped.http?.headers?.["x-opencode-input"] !== inputID
      )
        return yield* failure("Model request billing identity changed during preparation")
      yield* Effect.try({
        try: () => outputBounds(shaped),
        catch: (error) => (error instanceof AIError ? error : failure("Model output cannot be bounded")),
      })
      return shaped
    })
  const replaying = Semaphore.makeUnsafe(1)
  let cursor: string | undefined
  const send = (path: string, body: unknown, tries = path === "/reserve" ? 2 : 3) =>
    Effect.tryPromise({
      try: async () => {
        // Every call is idempotent on its attempt, so a lost or failed
        // exchange is retried. Admission is retried once, because the user
        // is waiting on it. A refused admission is an answer, not a failure:
        // retrying it would only delay telling the user.
        for (let attempt = 0; attempt < tries; attempt++) {
          try {
            const response = await fetch(endpoint + path, {
              method: "POST",
              headers: { authorization: `Bearer ${token}`, "content-type": "application/json" },
              body: JSON.stringify(body),
              signal: AbortSignal.timeout(5000),
            })
            if (!response.ok)
              throw failure(
                await response.text(),
                new HttpContext({ url: endpoint + path, status: response.status, headers: {} }),
              )
            return
          } catch (error) {
            const status = error instanceof AIError ? error.reason.http?.status : undefined
            const refused = path === "/reserve" && status !== undefined && status < 500
            if (refused || attempt + 1 === tries) throw error
            await new Promise((resolve) => setTimeout(resolve, 50 * (attempt + 1)))
          }
        }
      },
      catch: (error) =>
        error instanceof AIError
          ? error
          : failure(error instanceof Error ? error.message : "Model budget is unavailable"),
    })
  const deliver = (record: typeof completion.Type, tries = 3) =>
    send(`/${record.operation}`, record, tries).pipe(Effect.tap(() => kv.remove(journalKey(record))))
  const decode = (entry: KV.Entry) =>
    Effect.gen(function* () {
      const value = yield* Schema.decodeUnknownEffect(completion)(entry.value).pipe(
        Effect.mapError(() => failure("Model budget callback journal is invalid")),
      )
      if (entry.key !== journalKey(value)) return yield* failure("Model budget callback journal identity mismatch")
      return value
    })
  const record = (value: typeof completion.Type) =>
    kv.set(journalKey(value), value).pipe(
      Effect.flatMap(() => deliver(value)),
      // Measured usage remains durable even when the bridge is unavailable.
      // Delivery failure must not consume the provider's native finish event.
      Effect.catch((error) =>
        Effect.logWarning("Model budget callback remains pending", {
          attemptID: value.attempt_id,
          error: error.message,
        }),
      ),
      Effect.uninterruptible,
    )
  const flush = (session?: string) =>
    Effect.gen(function* () {
      const page = yield* kv.scan({
        prefix: session === undefined ? journalPrefix : sessionPrefix(session),
        limit: 10,
      })
      for (const entry of page.entries) {
        yield* decode(entry).pipe(Effect.flatMap((value) => deliver(value)))
      }
      if (page.next !== undefined)
        return yield* failure("Model budget callbacks remain pending; retry before starting another call")
    }).pipe(
      Effect.timeout("20 seconds"),
      Effect.mapError((error) =>
        error instanceof AIError
          ? error
          : failure("Model budget callback replay timed out; retry before starting another call"),
      ),
    )
  const replay = replaying.withPermit(
    Effect.gen(function* () {
      const page = yield* kv.scan({ prefix: journalPrefix, after: cursor, limit: 10 })
      for (const entry of page.entries) {
        // A failed or malformed entry remains durable, but must not starve later
        // sessions. One try per row keeps a ten-row pass within 50 seconds.
        yield* decode(entry).pipe(
          Effect.flatMap((value) => deliver(value, 1)),
          Effect.catch((error) =>
            Effect.logWarning("Model budget replay remains pending", { key: entry.key, error: error.message }),
          ),
        )
      }
      cursor = page.next
    }),
  )
  const stream: LLMClientShape["stream"] = (unprepared, options) =>
    Stream.unwrap(
      Effect.gen(function* () {
        // Capture both identities before replay or admission can await host responses.
        const session = unprepared.http?.headers?.["x-opencode-session"]
        const inputID = unprepared.http?.headers?.["x-opencode-input"]
        if (!session) return yield* failure("Model request has no billing session")
        const coveredAt = providerCoverage.get(unprepared)
        const request = yield* prepareRequest(unprepared)
        if (coveredAt !== undefined && request.model.route.endpoint.baseURL !== coveredAt)
          return yield* failure("Provider billing coverage changed during preparation")
        const gatewayAt = workspaceKeyRoute(request.model.route.endpoint.baseURL)
        if (gatewayAt !== undefined && coveredAt !== undefined)
          return yield* failure("A workspace-key request cannot also claim subscription coverage")
        if (
          request.http?.headers?.["x-opencode-session"] !== session ||
          request.http?.headers?.["x-opencode-input"] !== inputID
        )
          return yield* failure("Model request billing identity changed during preparation")
        if (coveredAt !== undefined && options?.http)
          return yield* failure("Subscription billing does not support HTTP request rewrites")
        if (request.tools.some((tool) => "native" in tool && tool.native !== undefined))
          return yield* failure("Provider-hosted tools require a separately priced budget")
        if (request.http?.body || request.model.defaults?.http?.body || request.model.route.defaults.http?.body)
          return yield* failure("Raw model body overrides are unavailable with enforced budgets")
        const { outputEstimate, maxTokens } = yield* Effect.try({
          try: () => outputBounds(request),
          catch: (error) => (error instanceof AIError ? error : failure("Model output cannot be bounded")),
        })
        const input = yield* Effect.try({
          try: () => inputBound(request),
          catch: () => failure("Model input cannot be bounded"),
        })
        // A session must settle its exact earlier callbacks before incurring
        // more exposure. Other sessions retain independent admission authority.
        yield* flush(session)
        const attempt = {
          session_id: session,
          ...(inputID === undefined ? {} : { input_id: inputID }),
          attempt_id: crypto.randomUUID(),
          provider_id: request.model.provider,
          model_id: request.model.id,
          ...(gatewayAt === undefined ? {} : { workspace_key: true }),
        }
        const estimatedInput = yield* Effect.try({
          try: () => inputEstimate(request, input),
          catch: () => failure("Model input cannot be estimated"),
        })
        // Every admitted attempt ends in exactly one callback, so no hold is
        // left waiting for an operator. The first settlement wins; the journal
        // key is the attempt, and a second, different payload would conflict.
        const settle = (
          state: { settled: boolean },
          operation: "complete" | "cancel",
          usage: (typeof completion.Type)["usage"],
        ) =>
          Effect.suspend(() => {
            if (state.settled) return Effect.void
            state.settled = true
            return record({ ...attempt, operation, usage })
          })
        const state = yield* Effect.acquireRelease(
          Effect.sync(() => ({ dispatched: 0, admitted: false, uncertain: false, settled: false, outputChars: 0 })),
          (state) => {
            if (state.settled) return Effect.void
            if (!state.dispatched)
              return state.admitted || state.uncertain ? settle(state, "cancel", zeroUsage) : Effect.void
            // The provider ran but reported no usage: the stream was interrupted,
            // disconnected, or ended without a usage event. Providers bill the
            // prompt and the tokens generated so far, so settle on the admission
            // input estimate plus the output actually streamed.
            return settle(state, "complete", {
              ...zeroUsage,
              input: estimatedInput,
              output: Token.estimateLength(state.outputChars),
            })
          },
        )
        yield* send("/reserve", {
          ...attempt,
          ...(coveredAt === undefined ? {} : { provider_cost_covered: true }),
          input_token_limit: input,
          output_token_limit: maxTokens,
          input_token_estimate: estimatedInput,
          output_token_estimate: outputEstimate,
        }).pipe(
          // Cancellation must not lose an accepted admission between its HTTP
          // response and the no-dispatch finalizer's state transition.
          Effect.tap(() =>
            Effect.sync(() => {
              state.admitted = true
            }),
          ),
          Effect.uninterruptible,
          Effect.onExit((exit) =>
            Effect.sync(() => {
              if (Exit.isSuccess(exit)) return
              const error = Option.getOrUndefined(Exit.findErrorOption(exit))
              const status = error?.reason.http?.status
              state.uncertain = status === undefined || status < 400 || status >= 500
            }),
          ),
        )
        // Idempotent with the preflight shaping operation. A prepared request
        // reaches the provider with the same logical generation options.
        const bounded = request
        let physical = request
        const routeBound = coveredAt ?? gatewayAt
        const coverageCurrent = Effect.sync(() => {
          if (
            routeBound !== undefined &&
            (bounded.model.route.endpoint.baseURL !== routeBound || physical.model.route.endpoint.baseURL !== routeBound)
          )
            throw failure("Provider billing coverage changed before dispatch")
        })
        const beforeDispatch =
          routeBound === undefined
            ? options?.beforeDispatch
            : (options?.beforeDispatch ?? Effect.void).pipe(Effect.andThen(coverageCurrent))
        const assertRequest =
          routeBound === undefined
            ? options?.assertRequest
            : (actual: LLMRequest) =>
                Effect.gen(function* () {
                  physical = actual
                  yield* options?.assertRequest?.(actual) ?? Effect.void
                  yield* coverageCurrent
                })
        let observed = false
        return Stream.suspend(() => {
          // With a physical admission guard, its successful send boundary marks
          // dispatch. Refusal after reserve must retain the no-send cancellation.
          // Ordinary clients keep the existing conservative unknown-outcome rule.
          if (!beforeDispatch) state.dispatched++
          return client.stream(
            bounded,
            beforeDispatch
              ? {
                  ...options,
                  ...(assertRequest ? { assertRequest } : {}),
                  beforeDispatch: beforeDispatch.pipe(
                    Effect.andThen(
                      Effect.sync(() => {
                        state.dispatched++
                      }),
                    ),
                  ),
                  onNotSent: Effect.sync(() => {
                    state.dispatched = Math.max(0, state.dispatched - 1)
                  }).pipe(Effect.andThen(options?.onNotSent ?? Effect.void)),
                }
              : options,
          )
        }).pipe(
          Stream.tap((event) => {
            observed = true
            if (LLMEvent.is.textDelta(event) || LLMEvent.is.reasoningDelta(event) || LLMEvent.is.toolInputDelta(event))
              state.outputChars += event.text.length
            if (state.settled || !LLMEvent.is.stepFinish(event) || !event.usage) return Effect.void
            const usage = event.usage
            // Incomplete usage fails the stream; the finalizer settles the estimate.
            if (!Number.isSafeInteger(usage.inputTokens) || !Number.isSafeInteger(usage.outputTokens))
              return Effect.fail(failure("Provider usage is incomplete"))
            return Schema.decodeUnknownEffect(completion.fields.usage)({
              input: usage.nonCachedInputTokens ?? usage.inputTokens ?? 0,
              output: usage.visibleOutputTokens,
              reasoning: usage.reasoningTokens ?? 0,
              cache_read: usage.cacheReadInputTokens ?? 0,
              cache_write: usage.cacheWriteInputTokens ?? 0,
            }).pipe(
              Effect.mapError(() => failure("Provider usage is incomplete")),
              Effect.flatMap((measured) => settle(state, "complete", measured)),
            )
          }),
          Stream.catch((error) =>
            Stream.unwrap(
              Effect.gen(function* () {
                // An HTTP error response before any provider output (a refusal,
                // rate limit, overload, or server error) produced no billable
                // generation. A gateway timeout is the exception: the upstream
                // may still have run, so the finalizer settles the estimate.
                const status = error.reason.http?.status
                const rejected =
                  status !== undefined && status >= 400 && status < 600 && !gatewayTimeouts.has(status)
                // Some providers accept the stream (HTTP 200) and then report a
                // request-level refusal such as a rate limit as its first event.
                // Nothing was generated and the provider does not bill it, so a
                // retry storm must not charge the whole prompt per attempt.
                const refusedInStream = state.outputChars === 0 && unbilledRefusals.has(error.reason._tag)
                if ((!observed && rejected) || refusedInStream) yield* settle(state, "complete", zeroUsage)
                return Stream.fail(error)
              }),
            ),
          ),
        )
      }),
    )
  const generate: LLMClientShape["generate"] = (request, options) =>
    stream(request, options).pipe(
      Stream.runFold(LLMResponse.empty, LLMResponse.reduce),
      Effect.flatMap((state) => {
        const result = LLMResponse.complete(state)
        return result ? Effect.succeed(result) : Effect.fail(failure("Model response was incomplete"))
      }),
    )
  const compact: LLMClientShape["compact"] = (request) =>
    Effect.fail(
      new AIError({
        reason: new UnsupportedOperationError({
          operation: "compact",
          provider: request.model.provider,
          route: request.model.route.id,
          message: "Native compaction is unavailable while model budgets are enforced",
        }),
      }),
    )
  return {
    prepareRequest,
    stream,
    generate,
    compact,
    flush,
    replay,
    maintain: replay.pipe(
      Effect.catchCauseIf(
        (cause) => !Cause.hasInterrupts(cause),
        (cause) => Effect.logWarning("Model budget replay failed; callbacks remain durable", { cause }),
      ),
      Effect.repeat(Schedule.spaced("30 seconds")),
    ),
  }
}

export const layer = Layer.effect(
  LLMClient.Service,
  Effect.gen(function* () {
    const client = yield* LLMClient.Service
    const endpoint = process.env.OPENCODE_MODEL_BUDGET_ENDPOINT
    if (!endpoint) return client
    const token = process.env.OPENCODE_MODEL_BUDGET_TOKEN
    if (!token) return yield* Effect.die(new Error("Model budget token is required"))
    const kv = yield* KV.Service
    const budgeted = make(client, endpoint, token, kv)
    // Restart replay uses this runtime's current bridge credentials. No secret
    // or endpoint is retained in the callback journal.
    yield* budgeted.maintain.pipe(Effect.forkScoped)
    return budgeted
  }),
).pipe(Layer.provide(LLMClient.layer))
