# oi-kit replay patches

- The OpenAI Responses formatter forwards a positive `max_tool_calls` request
  parameter. The worker uses it to bound billable native search on calls with a
  tenant credit allocation.

`oi-kit-provider-types` is the crates.io package at `0.1.0-alpha.16`, built from
`766923df7a16679ee430eac43c9fc9c73caf4b33`, with the changes below.
`oi-kit-providers` is used unchanged from crates.io and picks up this copy
through `[patch.crates-io]`. Upgrade both pins together and reapply the changes
to the new `oi-kit-provider-types`.

- `src/model.rs` carries optional thinking overrides through request recovery.
  `src/formats/anthropic.rs` uses the pinned mode for replay, thinking and
  explicit disable. `src/formats/google.rs` honors explicit provider support
  while retaining the existing family rules for budgets and levels.

- `oi-kit-provider-types/src/conversation/token_usage.rs` exposes a task-local
  observation of counters read from the Anthropic and Google streams before
  completion. Their formatters still yield only final usage. On interruption,
  the worker can retain the last reported counters without filling absent
  fields with zeros or changing the provider request.

- `oi-kit-provider-types/src/errors.rs` adds `ProviderError::Http` to carry
  sanitized provider error fields alongside the existing failure classification.
  Its additive `sanitized_stream_error` retains typed recovery categories and
  retry delays without exposing provider messages from the stream.
  `src/retry.rs` keeps HTTP client errors other than 429 out of transient
  retries and uses the error category in request-retry logs.

- `oi-kit-provider-types/src/formats/openai_responses.rs` retains input-compatible
  finalized Responses items for same-model replay. This preserves reasoning IDs,
  encrypted content and summary entries, assistant IDs, statuses and phases, and
  function-call item IDs alongside their call IDs. The terminal output array
  supplies the order, with indexed item-done events as a fallback.
- The Responses formatter reads optional `patinaImageUrl` and
  `patinaImageDetail` metadata on input images and emits the corresponding
  `image_url` and `detail` fields.
- `oi-kit-provider-types/src/conversation/message.rs` adds optional metadata for
  native Responses items, transient ordered streaming blocks, and Gemini thinking
  parts. Existing history remains readable. The worker replaces streamed text
  fragments with ordered finalized blocks before encoding history, and strips
  provider-specific data when the provider or model changes.
- The same file adds opaque legacy `conversationCompacted` and `reasoning`
  blocks for the worker's raw history and ledger serde. The default message
  deserializer keeps its legacy normalization behavior.
- `oi-kit-provider-types/src/formats/google.rs` retains thought signatures on the
  parts that carried them, including text and inline media, and emits signatures
  on historical tool calls. Unsigned parallel calls stay unsigned.
  It also forwards the terminal reason when the stream omits token counts.
  The worker checks completion for both Gemini and Antigravity.
- `oi-kit-provider-types/src/formats/google.rs` decides whether the first
  function call needs the synthetic signature within each model message.
  A later user steer or new turn preserves the marker on earlier calls.
- The ChatGPT subscription adapter (`crates/providers/src/chatgpt`) uses the patched Responses formatter and sends `store: false` while
  requesting `reasoning.encrypted_content`. Anthropic already preserves signed
  and redacted thinking.
- `oi-kit-provider-types/src/model.rs` adds `"web_search"` to
  `is_goose_internal_request_param` and adds `WebSearchMode`, `WebSearchParam`,
  `ModelConfig::with_web_search`, `ModelConfig::web_search`, and
  `ModelConfig::try_web_search` (invalid shapes return
  `ProviderError::InvalidValue`).
- `oi-kit-provider-types/src/conversation/message.rs` adds additive
  `MessageContentBlock` variants `ServerToolUse(ServerToolUseContent)`,
  `ServerToolResult(ServerToolResultContent)`, and
  `WebCitation(WebCitationContent)` with `Display`, `filter_for_audience`, and
  accessor helpers; non-supporting formatters (`openai.rs`, `databricks.rs`,
  `snowflake.rs`) skip them cleanly.
- `oi-kit-provider-types/src/formats/anthropic.rs` formats `web_search_20250305`
  from `ModelConfig.request_params["web_search"]` (mapping `cached` to live and
  omitting empty `allowed_domains`), decodes `server_tool_use`,
  `web_search_tool_result` (preserving `encrypted_content` and error results),
  `citations_delta`/`web_search_result_location` (preserving `encrypted_index`),
  `pause_turn` finish reasons, and `usage.server_tool_use.web_search_requests`,
  and replays same-model Anthropic search blocks and citations verbatim while
  skipping foreign-provider and stale-model blocks.
- `oi-kit-provider-types/src/formats/openai_responses.rs` formats
  `{"type":"web_search","external_web_access":...}` (plus
  `filters.allowed_domains` when non-empty) and merges
  `"web_search_call.action.sources"` into `include`, adds `WebSearchCall` and an
  `Unknown` fallback variant to `ResponseOutputItem` and
  `ResponseOutputItemInfo`, parses `web_search_call` items and `url_citation`
  annotations, counts completed `web_search_call` items into
  `additional_data["web_search_requests"]`, and preserves `web_search_call`
  items in native and normalized same-model replay while skipping foreign and
  stale-model blocks.
- `oi-kit-provider-types/src/formats/google.rs` formats `{"googleSearch":{}}`
  (skipping it when `allowed_domains` is non-empty or when combining with
  `functionDeclarations` on Gemini 2.x, and adding
  `toolConfig.includeServerSideToolInvocations: true` on Gemini 3+ with function
  declarations), parses and replays `toolCall`/`toolResponse` parts (preserving
  `thoughtSignature`), extracts `groundingMetadata` into `ServerToolResult` and
  deduped `WebCitation`s with `web_search_requests`/`grounding_prompt` usage
  metadata, and folds `toolUsePromptTokenCount` into `input_tokens`.
- `oi-kit-provider-types/src/formats/anthropic.rs` enforces
  `ModelConfig.supports_vision` (`Some(false)` degrades user and tool-result
  images to `"[image omitted: model does not support vision]"`) and validates
  user and tool-result image MIME types against Anthropic's allowlist
  (`image/jpeg`, `image/png`, `image/gif`, `image/webp`), replacing unsupported
  MIME types with `"[image omitted: unsupported media type <mime>]"`.
- `oi-kit-provider-types/src/formats/openai_responses.rs` validates user and
  tool-result image MIME types against OpenAI's allowlist (`image/jpeg`,
  `image/png`, `image/webp`, `image/gif`), degrading unsupported MIME types to
  `"[image omitted: unsupported media type <mime>]"` text instead of forwarding
  invalid `input_image` data URIs.
- `oi-kit-provider-types/src/formats/google.rs` enforces
  `ModelConfig.supports_vision`, restricts user and tool-result images to
  Gemini's allowlist (`image/jpeg`, `image/png`, `image/webp`; rejecting
  `image/gif` and other unsupported MIME types to text), and degrades
  tool-result images on non-Gemini-3 models to
  `"[image omitted: this model does not support images in tool results]"` while
  `ALLOW_SIBLING_TOOL_MEDIA` stays `false`.
- `oi-kit-provider-types/src/formats/openai_responses.rs` counts only completed
  `web_search_call` items whose action is `search` as billed searches; opening a
  page or finding text in it is part of a search call but not a search.
- `oi-kit-provider-types/src/conversation/message.rs` adds the skipped
  `MessageMetadata::text_block_start` flag, and
  `oi-kit-provider-types/src/formats/anthropic.rs` sets it on the first text
  delta of every streamed text block, so a consumer that joins deltas keeps
  Anthropic's text blocks apart and a citation stays on the block it cites.
- `oi-kit-provider-types/src/model.rs` reads JSON schemas from `response_format`.
  `src/formats/anthropic.rs` adds `output_config.format` alongside adaptive
  `effort`, and `src/formats/google.rs` emits `responseMimeType` and
  `responseJsonSchema`. Both formatters expose model support checks and reject
  schemas for unsupported models before sending a request. With a schema,
  Anthropic omits native search citations, and Gemini 2.x omits Google Search
  and rejects function tools.
- `oi-kit-provider-types/src/formats/google.rs` maps explicit thinking efforts
  to Gemini 2.5 budgets when no budget was supplied and omits disabled
  `includeThoughts` fields.
- `oi-kit-provider-types/src/conversation/message.rs` adds the
  `MessageMetadata::run_context` flag for application-authored run context, and
  `src/conversation.rs` keeps such a message out of merges with its neighbours
  and adds the `<application_context>` delimiter and its escape. The Responses
  formatter sends the message as `developer`. The Anthropic formatter sends it
  as a mid-conversation `system` message when `mid_conversation_system` is set,
  the model accepts the role (`supports_mid_conversation_system`), and the
  message follows a user message and precedes an assistant turn or ends the
  request; otherwise it, like the Google formatter, sends a delimited user
  block.
- `oi-kit-provider-types/src/canonical/data/canonical_models.json` and
  `src/canonical/models_dev.rs` add `anthropic/claude-opus-5.6` and
  `anthropic/claude-sonnet-5.6`. Without an entry a model gets the default
  context limit, no price, and no thinking or effort in its request. Drop the
  entries once upstream has them.
- `oi-kit-provider-types/src/formats/openai_responses.rs` retains non-empty
  `content` on `ResponseOutputItem::Reasoning` and
  `ResponseOutputItemInfo::Reasoning` so a reasoning item with non-empty
  `content` is replayed with it while null, absent or empty `content` is not
  sent, surfaces `reasoning_text` from `content` as a `Thinking` block when
  `summary` has no text, makes `sequence_number` optional with a serde default
  on stream events, and allows `ResponseMetadata.model` to be absent without
  shadowing the model reported on `response.completed`.

Responses streams missing finalized text and compatible endpoints that nest tool
calls or reasoning inside message items use normalized replay. Response-only
fields such as log probabilities and unknown native item types are outside this
patch.

The copy is outside the workspace, so `just test` does not run its own tests. Run
them after changing it:

```sh
cargo test --locked --manifest-path vendor/oi-kit-provider-types/Cargo.toml --lib
```
