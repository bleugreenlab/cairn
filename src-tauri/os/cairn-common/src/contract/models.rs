use super::specs::*;
use super::types::*;
use cairn_uri::ResourceKind;

const MODELS_SESSION_ACTION: KeySpec = KeySpec::new(
    "action",
    KeyType::Str,
    "stop — interrupts the session's active turn and parks it warm (resumable, not a kill; cascades to child runs), exactly as stopping its node does",
);

macro_rules! sign_in_providers {
    () => {
        "claude | codex | agy"
    };
}

pub const SIGN_IN_PROVIDERS: &str = sign_in_providers!();

const MODELS_SIGN_IN_PROVIDER: KeySpec = KeySpec::new(
    "provider",
    KeyType::Str,
    concat!(
        sign_in_providers!(),
        " — the subscription to sign a new account in to"
    ),
);

const MODELS_ACCOUNTS_ACTION: KeySpec = KeySpec::new(
    "action",
    KeyType::Str,
    "refresh_usage — re-measure every account of one installed provider now (an account measured in the last minute answers from that measurement)",
);

const MODELS_SET_PLAN_ACTION: KeySpec = KeySpec::new(
    "action",
    KeyType::Str,
    "set_plan — name which of its candidate plans an account is on, where its provider's signal cannot tell (ChatGPT pro, a Team or Business seat, OpenCode Go)",
);

const MODELS_SET_PLAN_ACCOUNT: KeySpec = KeySpec::new(
    "account",
    KeyType::Str,
    "ID — the account whose plan to set",
);

const MODELS_SET_PLAN_PLAN: KeySpec = KeySpec::new(
    "plan",
    KeyType::Str,
    "KEY — one of the account's candidate plans as listed on it (e.g. pro_200, pro_500), or null to clear the choice",
);

const MODELS_USE_RESET_ACTION: KeySpec = KeySpec::new(
    "action",
    KeyType::Str,
    "use_reset — spend one of an account's usage resets now, restoring its 5-hour and weekly limits; it cannot be undone, so it needs that account's own `account/codex/<id>:write` grant (an Ask run is prompted for it, a Deny run is refused). Codex only: Claude has no reset API, and its resets and usage credits are redeemed at claude.ai/settings/usage",
);

const MODELS_USE_RESET_PROVIDER: KeySpec = KeySpec::new(
    "provider",
    KeyType::Str,
    "codex — the provider the account belongs to",
);

const MODELS_USE_RESET_ACCOUNT: KeySpec = KeySpec::new(
    "account",
    KeyType::Str,
    "ID — the account to spend a reset from; its usage resets are listed under it",
);

const MODELS_USAGE_PROVIDER: KeySpec = KeySpec::new(
    "provider",
    KeyType::Str,
    "KEY — the installed provider to re-measure, e.g. claude, codex, openrouter",
);

const MODELS_CATALOG_ACTION: KeySpec = KeySpec::new(
    "action",
    KeyType::Str,
    "refresh — run one installed provider's model discovery now and wait for its result",
);

const MODELS_CATALOG_PROVIDER: KeySpec = KeySpec::new(
    "provider",
    KeyType::Str,
    "KEY — the installed provider whose models to discover again, e.g. openrouter, ollama, custom:<account id>",
);

const MODELS_ACCOUNT_ACTION: KeySpec = KeySpec::new(
    "action",
    KeyType::Str,
    "sign_in (re-authenticate a subscription account; needs the workspace/default/settings/accounts:write grant) | submit_code (finish its pending Claude or Antigravity sign-in with the pasted code) | cancel_sign_in (end its pending sign-in) | refresh_usage (re-measure it now)",
);

const MODELS_SIGN_IN_CODE: KeySpec = KeySpec::new(
    "code",
    KeyType::Str,
    "with submit_code: the whole code the sign-in page shows (Claude's is a code#state string, on its manual path)",
);

const MODELS_REQUIREMENTS: KeySpec = KeySpec::new(
    "requirements",
    KeyType::Object,
    "{zeroDataRetention?: bool} — true admits only a deployment that keeps none of the call's text: an OpenRouter model with a strictly zero-retention endpoint on OpenRouter's list (the request then carries provider.zdr and ignores its Safety Retention endpoints), Cairn inference or Ollama on the operator's hardware, a custom endpoint on a private host, or a provider listed in zeroDataRetentionProviders; anything else is refused before it is sent, naming the offers that can. The workspace's OpenRouter zero-retention setting requires it of every OpenRouter call whatever the call says. The reply's zeroDataRetention states what required it and how it was kept",
);

const MODELS_DECIDE_MODEL: KeySpec = KeySpec::new(
    "model",
    KeyType::Str,
    "the model to decide with: a catalog id, native id, alias, or provider/model, as cairn://models/catalog?serves=decide lists them; never chosen for you",
);

const MODELS_DECIDE_INPUT: KeySpec =
    KeySpec::new("input", KeyType::Str, "the state the questions judge");

const MODELS_DECIDE_QUESTIONS: KeySpec = KeySpec::new(
    "questions",
    KeyType::Array(&KeyType::Object),
    "[{name, instructions, type, adapter?}] — type choice (with options:[{value, description?}], 1-255) | predicate (yes or no) | score (with levels:[{label, description?}], 2-10, lowest first); names unique, letters, digits, _ and -; adapter names a post-context adapter for that question alone, overriding the call's, as NAME or a thread bucket prefix URI like the call's adapter (needs an offer declaring supportsPostContextAdapters)",
);

const MODELS_SEGMENTS: KeySpec = KeySpec::new(
    "segments",
    KeyType::Array(&KeyType::Object),
    "[{content, path?}] — context mounted in order before the model processes the request; the server builds each once and later calls reuse it by content, rebuilt automatically if evicted. Needs an offer declaring supportsSegments",
);

const MODELS_SEGMENT_CODEC: KeySpec = KeySpec::new(
    "segmentCodec",
    KeyType::Str,
    "NAME — the codec `segments` are stored in, one the offer's segmentCodecs lists (cairn://models/catalog); absent means the server's default",
);

const MODELS_SEGMENT_FRAME: KeySpec = KeySpec::new(
    "segmentFrame",
    KeyType::Str,
    "NAME — the prompt frame `segments` are built and read under, one the offer's segmentFrames lists; absent means the server's default",
);

const MODELS_DECIDE_IMAGES: KeySpec = KeySpec::new(
    "images",
    KeyType::Array(&KeyType::Str),
    "[data:image/...;base64,...] — images every question sees, in order (for example [before, after]). Needs an offer declaring supportsImages",
);

const MODELS_DECIDE_ADAPTER: KeySpec = KeySpec::new(
    "adapter",
    KeyType::Str,
    "NAME, or a thread bucket prefix URI `cairn://p/<project>/t/<thread>/buckets/<bucket>/<prefix>` holding adapter_config.json + adapter_model.safetensors (+ instinct_manifest.json) — the post-context adapter every question is answered under unless it names its own. A URI must be in the calling run's project and a bucket that is not restricted; Cairn stages it on the deployment as `bucket-<sha256[:16]>`, so `bucket-*` names are reserved. Needs an offer declaring supportsPostContextAdapters",
);

const MODELS_DECIDE_PROVIDER: KeySpec = KeySpec::new(
    "provider",
    KeyType::Str,
    "KEY — only this provider's offers of `model`, e.g. custom:<account id>",
);

pub(crate) const MODELS_DECIDE_RUN_TARGET: RunTargetSpec = RunTargetSpec {
    kind: ResourceKind::ModelsDecide,
    label: "answer typed questions with a named model",
    required: &[
        MODELS_DECIDE_MODEL,
        MODELS_DECIDE_INPUT,
        MODELS_DECIDE_QUESTIONS,
    ],
    optional: &[
        MODELS_DECIDE_PROVIDER,
        MODELS_REQUIREMENTS,
        MODELS_SEGMENTS,
        MODELS_SEGMENT_CODEC,
        MODELS_SEGMENT_FRAME,
        MODELS_DECIDE_IMAGES,
        MODELS_DECIDE_ADAPTER,
    ],
    example: r#"run({commands:[{target:"cairn://models/decide",payload:{args_json:{model:"MODEL",input:"...",questions:[{name:"a",type:"predicate",instructions:"...",adapter:"cairn://p/PROJECT/t/THREAD/buckets/adapters/gate-a"},{name:"b",type:"predicate",instructions:"...",adapter:"cairn://p/PROJECT/t/THREAD/buckets/adapters/gate-b"}]}}}]})"#,
};

const MODELS_EMBED_MODEL: KeySpec = KeySpec::new(
    "model",
    KeyType::Str,
    "the model to embed with: a catalog id or provider/model, as cairn://models/embed lists them; never chosen for you, because vectors are only comparable within one model",
);

const MODELS_EMBED_INPUT: KeySpec = KeySpec::new(
    "input",
    KeyType::Array(&KeyType::Str),
    "[string] — the texts to embed, none empty; one vector comes back per text, in order",
);

const MODELS_EMBED_PURPOSE: KeySpec = KeySpec::new(
    "purpose",
    KeyType::Str,
    "document (default) | query — whether the texts are what is searched or what searches; the facet applies it as the offer declares",
);

const MODELS_EMBED_WIDTH: KeySpec = KeySpec::new(
    "width",
    KeyType::Int,
    "N — exactly this many dimensions, where the offer can return it (refused naming the widths it can); absent means the model's native width",
);

pub(crate) const MODELS_EMBED_RUN_TARGET: RunTargetSpec = RunTargetSpec {
    kind: ResourceKind::ModelsEmbed,
    label: "embed texts with a named model",
    required: &[MODELS_EMBED_MODEL, MODELS_EMBED_INPUT],
    optional: &[
        MODELS_EMBED_PURPOSE,
        MODELS_EMBED_WIDTH,
        MODELS_REQUIREMENTS,
    ],
    example: r#"run({commands:[{target:"cairn://models/embed",payload:{args_json:{model:"openai/text-embedding-3-small",input:["first text","second text"]}}}]})"#,
};

const MODELS_COMPLETE_MODEL: KeySpec = KeySpec::new(
    "model",
    KeyType::Str,
    "the model to complete with: a catalog id, native id, alias, or provider/model, as cairn://models/complete lists them; never chosen for you",
);

const MODELS_COMPLETE_PROMPT: KeySpec = KeySpec::new(
    "prompt",
    KeyType::Str,
    "one user message; give this or `messages`, not both",
);

const MODELS_COMPLETE_MESSAGES: KeySpec = KeySpec::new(
    "messages",
    KeyType::Array(&KeyType::Object),
    "[{role: user|assistant, content}] — the conversation so far, ending with a user message; give this or `prompt`, not both",
);

const MODELS_COMPLETE_SYSTEM: KeySpec = KeySpec::new("system", KeyType::Str, "the system prompt");

const MODELS_COMPLETE_OPTIONS: KeySpec = KeySpec::new(
    "options",
    KeyType::Object,
    "{reasoningEffort?: low|medium|high|..., serviceTier?: STR, fastMode?: bool} — the facet's per-call completion options, applied as the offer allows; the same keys a response definition's `options` takes",
);

const MODELS_COMPLETE_OUTPUT: KeySpec = KeySpec::new(
    "output",
    KeyType::Object,
    "a JSON Schema the answer must meet; the parsed answer comes back as `structured`, and a violating answer is retried once naming the violation",
);

pub(crate) const MODELS_COMPLETE_RUN_TARGET: RunTargetSpec = RunTargetSpec {
    kind: ResourceKind::ModelsComplete,
    label: "send one completion to a named model",
    required: &[MODELS_COMPLETE_MODEL],
    optional: &[
        MODELS_COMPLETE_PROMPT,
        MODELS_COMPLETE_MESSAGES,
        MODELS_COMPLETE_SYSTEM,
        MODELS_COMPLETE_OPTIONS,
        MODELS_COMPLETE_OUTPUT,
        MODELS_SEGMENTS,
        MODELS_SEGMENT_CODEC,
        MODELS_SEGMENT_FRAME,
        MODELS_REQUIREMENTS,
    ],
    example: r#"run({commands:[{target:"cairn://models/complete",payload:{args_json:{model:"MODEL",prompt:"..."}}}]})"#,
};

const MODELS_MEDIA_PROVIDER: KeySpec = KeySpec::new(
    "provider",
    KeyType::Str,
    "KEY — only this provider's offers of the model, e.g. openrouter, codex, custom:<account id>",
);

const MODELS_IMAGE_MODEL: KeySpec = KeySpec::new(
    "model",
    KeyType::Str,
    "the model to draw with: a catalog id, native id or provider/model, as cairn://models/image lists them; absent takes the workspace's `imageModel`, and with none set the call is refused",
);

const MODELS_IMAGE_PROMPT: KeySpec = KeySpec::new("prompt", KeyType::Str, "what to draw");

const MODELS_IMAGE_COUNT: KeySpec = KeySpec::new(
    "count",
    KeyType::Int,
    "N — how many images (default 1), up to what the offer draws per call",
);

const MODELS_IMAGE_SIZE: KeySpec = KeySpec::new(
    "size",
    KeyType::Str,
    "WIDTHxHEIGHT, e.g. 1024x1536; give at most one of size, aspect and orientation",
);

const MODELS_IMAGE_ASPECT: KeySpec = KeySpec::new("aspect", KeyType::Str, "W:H, e.g. 2:3");

const MODELS_IMAGE_ORIENTATION: KeySpec =
    KeySpec::new("orientation", KeyType::Str, "portrait | landscape | square");

const MODELS_IMAGE_REFERENCES: KeySpec = KeySpec::new(
    "references",
    KeyType::Array(&KeyType::Object),
    "[{image: cairn://p/PROJECT/ISSUE/images/N, label?}] — stored images to draw from, in this run's project",
);

const MODELS_IMAGE_EDIT: KeySpec = KeySpec::new(
    "edit",
    KeyType::Object,
    "{image: cairn://p/.../images/N, mask?: cairn://p/.../images/N} — a stored image to change rather than draw from scratch; a mask's transparent pixels mark where",
);

const MODELS_IMAGE_EXTRAS: KeySpec = KeySpec::new(
    "extras",
    KeyType::Object,
    "{WIRE: {field: value}} — provider-only knobs (quality, seed, ...), applied only when that wire carries the call, e.g. {\"openai-images\": {\"quality\": \"high\"}}",
);

pub(crate) const MODELS_IMAGE_RUN_TARGET: RunTargetSpec = RunTargetSpec {
    kind: ResourceKind::ModelsImage,
    label: "draw images with a named model or the workspace's image default",
    required: &[MODELS_IMAGE_PROMPT],
    optional: &[
        MODELS_IMAGE_MODEL,
        MODELS_MEDIA_PROVIDER,
        MODELS_IMAGE_COUNT,
        MODELS_IMAGE_SIZE,
        MODELS_IMAGE_ASPECT,
        MODELS_IMAGE_ORIENTATION,
        MODELS_IMAGE_REFERENCES,
        MODELS_IMAGE_EDIT,
        MODELS_IMAGE_EXTRAS,
    ],
    example: r#"run({commands:[{target:"cairn://models/image",payload:{args_json:{prompt:"a lighthouse at dusk",orientation:"landscape"}}}]})"#,
};

const MODELS_SPEAK_MODEL: KeySpec = KeySpec::new(
    "model",
    KeyType::Str,
    "the model to speak with: a catalog id, native id or provider/model, as cairn://models/speak lists them; absent takes the workspace's `speechModel`, and with none set the call is refused",
);

const MODELS_SPEAK_TEXT: KeySpec = KeySpec::new("text", KeyType::Str, "what to say");

const MODELS_SPEAK_VOICE: KeySpec = KeySpec::new(
    "voice",
    KeyType::Str,
    "who speaks: an OpenAI voice such as alloy, a compatible server's voice name, or an ElevenLabs voice_id",
);

const MODELS_SPEAK_FORMAT: KeySpec = KeySpec::new(
    "format",
    KeyType::Str,
    "codec[_rate[_kbps]]: mp3, opus, pcm_24000, mp3_44100_128; absent takes the offer's default. PCM comes back as a WAV file",
);

const MODELS_SPEAK_SPEED: KeySpec = KeySpec::new(
    "speed",
    KeyType::Float,
    "1.0 is normal, within the offer's range",
);

const MODELS_SPEAK_INSTRUCTIONS: KeySpec = KeySpec::new(
    "instructions",
    KeyType::Str,
    "free-text delivery direction, for offers that take it (OpenAI's gpt-4o-mini-tts)",
);

pub(crate) const MODELS_SPEAK_RUN_TARGET: RunTargetSpec = RunTargetSpec {
    kind: ResourceKind::ModelsSpeak,
    label: "speak text as one audio clip with a named model or the workspace's speech default",
    required: &[MODELS_SPEAK_TEXT, MODELS_SPEAK_VOICE],
    optional: &[
        MODELS_SPEAK_MODEL,
        MODELS_MEDIA_PROVIDER,
        MODELS_SPEAK_FORMAT,
        MODELS_SPEAK_SPEED,
        MODELS_SPEAK_INSTRUCTIONS,
    ],
    example: r#"run({commands:[{target:"cairn://models/speak",payload:{args_json:{text:"Hello there.",voice:"alloy",format:"mp3"}}}]})"#,
};

pub(crate) const MODELS_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::Models,
    uri_template: "cairn://models",
    name: "Models facet",
    description: "The cairn-models facet: how tokens are produced, routed, and accounted. An index of its resources: the catalog of providers and models; the provider accounts and their usage windows; each provider's pooled capacity; and the live model sessions. Every read shows what Settings → Providers shows for this workspace, and none reveals a credential value.",
    read_projections: NO_PROJECTIONS,
    related: &[
        RelatedSpec { label: "providers and models", kind: ResourceKind::ModelsCatalog, actions: false },
        RelatedSpec { label: "answer typed questions with a named model (a run target)", kind: ResourceKind::ModelsDecide, actions: false },
        RelatedSpec { label: "embed texts with a named model (a run target)", kind: ResourceKind::ModelsEmbed, actions: false },
        RelatedSpec { label: "send one completion to a named model (a run target)", kind: ResourceKind::ModelsComplete, actions: false },
        RelatedSpec { label: "draw images (a run target)", kind: ResourceKind::ModelsImage, actions: false },
        RelatedSpec { label: "speak text as an audio clip (a run target)", kind: ResourceKind::ModelsSpeak, actions: false },
        RelatedSpec { label: "accounts and their usage windows; sign in and re-measure", kind: ResourceKind::ModelsAccounts, actions: false },
        RelatedSpec { label: "pooled capacity per provider", kind: ResourceKind::ModelsUsage, actions: false },
        RelatedSpec { label: "spend by thread for a window, reconciled with the Analytics Cost card", kind: ResourceKind::ModelsSpend, actions: false },
        RelatedSpec { label: "pools, bands, and the capability ladder", kind: ResourceKind::ModelsLadder, actions: false },
        RelatedSpec { label: "what an allotment would select now", kind: ResourceKind::ModelsSelection, actions: false },
        RelatedSpec { label: "the embedding model and how far history is embedded in it", kind: ResourceKind::ModelsEmbeddings, actions: false },
        RelatedSpec { label: "live model sessions", kind: ResourceKind::ModelsSessions, actions: false },
        RelatedSpec { label: "outside clients of the served OpenAI-compatible API and their keys", kind: ResourceKind::ModelsClients, actions: false },
    ],
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};

pub(crate) const MODELS_CATALOG_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::ModelsCatalog,
    uri_template: "cairn://models/catalog",
    name: "Model catalog",
    description: "Every provider this workspace installed, in the order Settings → Providers lists them: its category, whether an account or host is configured, what model discovery last found (each model led by the provider/model pair that runs it, as a task's models entry or a thread's model, then its name, context window, pricing where the provider reports it with each price in its own unit, what the model takes in and gives out, and the verbs it serves with the wire each rides; or the discovery error), what the provider serves for any model it routes, and any model observed unable to serve a verb it declares, with why. A provider whose discovery is running, or failed, says so, with the error and when Cairn retries it; a connection failure, timeout, rate limit or server error is retried until it succeeds, and any other failure waits for its cause to be fixed. Patch {action:\"refresh\", provider} to run one provider's discovery now. The same catalog is what selection and context-window lookup read, so a model listed here is one an allotment can select.",
    read_projections: &[
        ProjectionSpec { key: "format", values: "markdown (default) | json — filtered CatalogListing for providers, or CatalogModel array for models; both include live availability where reported (loaded, loadable with expectedLoadMs, or loading with expectedLoadMs and elapsedMs, in a named pool)" },
        ProjectionSpec { key: "view", values: "providers (default) | models — each model once under its canonical model id when known, otherwise provider/model, with every provider offering it" },
        ProjectionSpec { key: "provider", values: "KEY — one provider, e.g. claude, codex, openrouter, custom:<account id>" },
        ProjectionSpec { key: "installed", values: "all — also list the supported providers this workspace has not installed (the Add-provider list)" },
        ProjectionSpec { key: "serves", values: "complete | session | decide | image | embed — only the models (in either view) that serve that verb; an image offer also says what it can draw (count, references, aspect ratios or sizes, mask), and an embed offer its width, which widths it can return, how it tells documents from queries, and its batch limits" },
    ],
    related: &[RelatedSpec { label: "accounts behind each provider", kind: ResourceKind::ModelsAccounts, actions: false }],
    cross_actions: NO_CROSS_ACTIONS,
    mutations: &[MutationSpec {
        mode: ChangeMode::Patch,
        required: &[MODELS_CATALOG_ACTION, MODELS_CATALOG_PROVIDER],
        optional: &[],
        authority: Authority::Anyone,
        label: "run one provider's model discovery now",
        example: r#"write({changes:[{target:"cairn://models/catalog",mode:"patch",payload:{action:"refresh",provider:"openrouter"}}]})"#,
    }],
};

pub(crate) const MODELS_DECIDE_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::ModelsDecide,
    uri_template: "cairn://models/decide",
    name: "Decide",
    description: "The decide verb's door, invoked with `run`, not written. Give it a model, the input to judge, and typed questions (choice, predicate, score); it answers each question in order with the model's probability over every answer, how that was measured (`native` from a Decisions model, `logprobs` from a chat model's next-token distribution), and a refusal where the model declined. It returns the decision as the verb produced it, with no thresholds applied, plus the offer that answered, the call's latency, and its `cost` with `costSource` (the provider's figure, or the catalog's list price for the tokens it reported). `requirements: {zeroDataRetention: true}` admits only a deployment that keeps none of the input, refusing anything else before it is sent; the reply's `zeroDataRetention` says what required it and how it was kept. It never chooses a model: an absent one, one that serves no decisions, or one that cannot measure these questions is refused, naming the offers that do serve decide, and nothing else is asked instead. An unconfirmed offer over openai-chat, whose logprobs Cairn reads itself, is probed once first, exactly as an execution graph's decision node is. Each provider request is bounded at 30 seconds and a probe at 15; the item's own `timeout` releases the caller sooner, and the call it abandons ends within those bounds. Reading it lists the offers that serve decide now.",
    read_projections: NO_PROJECTIONS,
    related: &[RelatedSpec { label: "every offer that serves decide", kind: ResourceKind::ModelsCatalog, actions: false }],
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};

pub(crate) const MODELS_EMBED_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::ModelsEmbed,
    uri_template: "cairn://models/embed",
    name: "Embed",
    description: "The embed verb's door, invoked with `run`, not written. Give it a model and the texts; it returns one vector per text in input order, the exact model and width that produced them, the provider, input tokens, `cost` with `costSource` (the provider's figure, or the catalog's list price for the tokens it reported), and the call's latency. `requirements: {zeroDataRetention: true}` admits only a deployment that keeps none of the texts, refusing anything else before it is sent; the reply's `zeroDataRetention` says what required it and how it was kept. `purpose` says whether the texts are documents or queries, and the facet applies it as the offer declares (a request field, an instruction prefix, or nothing). `width` asks for exactly that many dimensions and is refused, naming the widths the offer can return, when the offer cannot; absent means the native width. A request over the offer's batch limits is split into consecutive requests and joined in order, and a single text longer than one request may carry is refused by its index. It never chooses a model: an absent one, or one that serves no embeddings, is refused naming the offers that do, and nothing else is asked instead. Each provider request is bounded at 60 seconds and the item at the 120-second host-item cap, so embed a large corpus in calls of a few hundred texts; a call its caller abandons sends no further request. An agent reads the reply as text, which omits the vectors when they would not fit in a run result; a script receives them whole through `embed()` in @cairn/sdk or cairn-sdk. Reading it lists the offers that serve embed now, with their widths, purpose handling and batch limits.",
    read_projections: NO_PROJECTIONS,
    related: &[RelatedSpec { label: "every offer that serves embed", kind: ResourceKind::ModelsCatalog, actions: false }],
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};

pub(crate) const MODELS_COMPLETE_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::ModelsComplete,
    uri_template: "cairn://models/complete",
    name: "Complete",
    description: "The complete verb's door, invoked with `run`, not written: one tool-free completion with a model the caller names, without writing a response definition first. Give it the model and either a `prompt` or `messages` (ending with a user message), and optionally a `system` prompt, per-call `options` (reasoningEffort, serviceTier, fastMode, the keys a response definition takes) and an `output` JSON Schema. Offers declaring segment support accept ordered `segments`, with an optional `segmentCodec` and `segmentFrame` from the offer; mounted replies include `segmentStats`. It returns the answer's `text`, the parsed answer as `structured` when a schema was given (an answer that violates it is retried once, naming the violation), the model and provider that answered, input and output tokens, `cost` with `costSource` (the provider's figure, or the catalog's list price for the tokens it reported), latency, and the `history` entry the call was journaled as. `requirements: {zeroDataRetention: true}` admits only a deployment that keeps none of the conversation, refusing anything else before it is sent; the reply's `zeroDataRetention` says what required it and how it was kept. It goes through the same execution and journal a named response does, so through the launch door's verb gate, the provider's account selection and its retry. It never chooses a model: an absent one, or one that serves no completions, is refused naming offers that do. Each provider request is bounded at 10 minutes, and the item runs to its own `timeout` up to the run ceiling, suspending its batch past the 120-second window as a response item does. Response definitions stay the named, reusable layer over the same verb. Reading it lists the providers that serve complete and how many models each offers.",
    read_projections: NO_PROJECTIONS,
    related: &[RelatedSpec { label: "every offer that serves complete", kind: ResourceKind::ModelsCatalog, actions: false }],
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};

pub(crate) const MODELS_IMAGE_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::ModelsImage,
    uri_template: "cairn://models/image",
    name: "Image",
    description: "The image verb's door, invoked with `run`, not written. Give it a prompt and, optionally, the model, a shape (one of size, aspect or orientation), a count, stored reference images, a stored image to edit, and per-wire extras. The model is the one named, else the workspace's `imageModel` setting; with neither, the call is refused naming that setting, so leaving it unset keeps agents from drawing unasked. A named model that cannot take the request (a mask it does not support, a count past its limit) is refused naming the offers that could, and nothing else draws instead. Each image comes back as an image the caller sees and is stored in this run's issue as `cairn://p/PROJECT/ISSUE/images/N`, which renders wherever it is cited; a script gets those addresses, and the attachment `materialize` action puts one in the node's `$TMPDIR` scratch as a file. The reply also carries the provenance (the provider, the model, the prompt as sent after any lowering) and the call's metered usage with its cost where the provider reports it. No per-request journal records it. One call is bounded at 180 seconds, and the item runs to its own `timeout`, suspending its batch past the 120-second window as a response item does. Reading it lists the offers that draw now, with what each can do, and the workspace default.",
    read_projections: NO_PROJECTIONS,
    related: &[RelatedSpec { label: "every offer that serves image", kind: ResourceKind::ModelsCatalog, actions: false }],
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};

pub(crate) const MODELS_SPEAK_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::ModelsSpeak,
    uri_template: "cairn://models/speak",
    name: "Speak",
    description: "The speech verb's door, invoked with `run`, not written. The verb streams; this door speaks one whole text and returns the finished clip. Give it the text and a voice and, optionally, the model, a format, a speed and delivery instructions. The model is the one named, else the workspace's `speechModel` setting; with neither, the call is refused naming that setting. A format, speed or instruction the offer cannot serve is refused naming the offers that could. The clip is stored in this run's issue as `cairn://p/PROJECT/ISSUE/attachments/N` (MP3, Ogg Opus, or WAV for PCM), at most 25 MiB; the attachment `materialize` action puts it in the node's `$TMPDIR` scratch as a file. The reply carries the address, the format, the offer that spoke, and the call's metered usage. No per-request journal records it. The item runs to its own `timeout`, suspending its batch past the 120-second window as a response item does, and a clip still speaking when it ends is cancelled upstream. Reading it lists the offers that speak now and the workspace default.",
    read_projections: NO_PROJECTIONS,
    related: &[RelatedSpec { label: "providers and the models they offer", kind: ResourceKind::ModelsCatalog, actions: false }],
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};

pub(crate) const MODELS_ACCOUNTS_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::ModelsAccounts,
    uri_template: "cairn://models/accounts",
    name: "Model accounts",
    description: concat!("Every provider account visible to the workspace, grouped by provider in priority order: label, the kind of credential it holds (a Cairn-managed Claude sign-in, a ChatGPT sign-in, an API key, a host, a custom endpoint) but never the credential itself, email, the subscription plan and its monthly list price (or no price) where the account is a subscription, with the candidate plans when the provider cannot say which it is, and its usage windows (remaining percent and reset time) with when they were measured and any block still in force, including a hold no clock lifts (usage credits exhausted, or provider terms the account's owner must accept) with what lifts it. A window whose reset has passed since it was measured is shown as expired history, not as remaining capacity. A sign-in still in the user's hands shows under its provider, and so do its latest sign-ins that failed in the last seven days, each with its reason. Append {provider: ", sign_in_providers!(), "} to start a sign-in for a new subscription account. The user finishes it in a browser on this machine; the account then appears here, or the failure does. Starting a standalone sign-in needs the `workspace/default/settings/accounts:write` grant: an Ask run is prompted for it and a Deny run is refused. Accounts drafts at `cairn://settings/accounts` use desktop confirmation. Patch {action:\"refresh_usage\", provider} to re-measure one provider's accounts now, {action:\"set_plan\", account, plan} to name which candidate plan an account is on, as Settings → Providers' plan toggle does, or {action:\"use_reset\", provider:\"codex\", account} to spend one of a Codex account's usage resets, as its row's Use does; a reset cannot be refunded, so spending one needs that account's `account/codex/<id>:write` grant, and an Ask run is prompted for it. Each account lists the usage resets it holds. People sign in through Settings → Providers or `cairn auth login claude`; all three doors run the same sign-in."),
    read_projections: &[ProjectionSpec { key: "provider", values: "KEY — one provider's accounts, e.g. claude, codex, ollama" }],
    related: &[RelatedSpec { label: "pooled capacity per provider", kind: ResourceKind::ModelsUsage, actions: false }],
    cross_actions: NO_CROSS_ACTIONS,
    mutations: &[
        MutationSpec {
            mode: ChangeMode::Append,
            required: &[MODELS_SIGN_IN_PROVIDER],
            optional: &[],
            label: "start a sign-in for a new subscription account",
            authority: Authority::OperatorApproval {
                when: ", which",
                after: " (the grant is workspace/default/settings/accounts:write)",
            },
            example: r#"write({changes:[{target:"cairn://models/accounts",mode:"append",payload:{provider:"claude"}}]})"#,
        },
        MutationSpec {
            mode: ChangeMode::Patch,
            required: &[MODELS_ACCOUNTS_ACTION, MODELS_USAGE_PROVIDER],
            optional: &[],
            authority: Authority::Anyone,
            label: "re-measure one provider's accounts now",
            example: r#"write({changes:[{target:"cairn://models/accounts",mode:"patch",payload:{action:"refresh_usage",provider:"claude"}}]})"#,
        },
        MutationSpec {
            mode: ChangeMode::Patch,
            required: &[MODELS_SET_PLAN_ACTION, MODELS_SET_PLAN_ACCOUNT, MODELS_SET_PLAN_PLAN],
            optional: &[],
            authority: Authority::Anyone,
            label: "name which candidate plan an account is on",
            example: r#"write({changes:[{target:"cairn://models/accounts",mode:"patch",payload:{action:"set_plan",account:"ACCOUNT_ID",plan:"pro_200"}}]})"#,
        },
        MutationSpec {
            mode: ChangeMode::Patch,
            required: &[MODELS_USE_RESET_ACTION, MODELS_USE_RESET_PROVIDER, MODELS_USE_RESET_ACCOUNT],
            optional: &[],
            label: "spend one of a Codex account's usage resets (cannot be undone)",
            authority: Authority::OperatorApproval {
                when: ", which",
                after: " (the grant is the account's own)",
            },
            example: r#"write({changes:[{target:"cairn://models/accounts",mode:"patch",payload:{action:"use_reset",provider:"codex",account:"ACCOUNT_ID"}}]})"#,
        },
    ],
};

pub(crate) const MODELS_ACCOUNT_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::ModelsAccount,
    uri_template: "cairn://models/accounts/{id}",
    name: "Model account",
    description: "One provider account: its credential kind (never the credential), the providers it serves, email, plan, scope, priority, when it was last used, and every usage window it has reported, a sign-in still pending on it, and its sign-in history (who started each sign-in and how it ended, with the reason for a failed one). An account that is no longer here still shows that history. Patch it with action sign_in to re-authenticate a subscription account (needs the `workspace/default/settings/accounts:write` grant; an Ask run is prompted for it and a Deny run is refused; the user finishes in a browser on this machine, or, for Antigravity on Linux, opens the link it returns on any device), submit_code with the code the page shows to finish a pending Antigravity sign-in or a Claude one on its manual path, cancel_sign_in to end a pending one, or refresh_usage to re-measure it now. An API key, host, or custom endpoint changes through `cairn://settings` `accounts`. People re-authenticate in Settings → Providers or with `cairn auth login claude --account <id>`; every door runs the same sign-in.",
    read_projections: NO_PROJECTIONS,
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: &[MutationSpec {
        mode: ChangeMode::Patch,
        required: &[MODELS_ACCOUNT_ACTION],
        optional: &[MODELS_SIGN_IN_CODE],
        label: "re-authenticate, finish or cancel a pending sign-in, or re-measure usage",
        authority: Authority::OperatorApproval {
            when: "; re-authenticating (sign_in)",
            after: "",
        },
        example: r#"write({changes:[{target:"cairn://models/accounts/ACCOUNT_ID",mode:"patch",payload:{action:"sign_in"}}]})"#,
    }],
};

pub(crate) const MODELS_USAGE_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::ModelsUsage,
    uri_template: "cairn://models/usage",
    name: "Model usage",
    description: "Each installed provider's capacity, as Settings → Analytics shows it: every usage window the provider measures, each account's remaining share of it, and the pooled total (remaining out of total, next reset); what the pool is currently exhausted on; each account's usage resets; credits or recorded cost where the provider has them; when it was measured; and the last probe error. A pure read of what was already measured; it never probes a provider.",
    read_projections: &[
        ProjectionSpec { key: "provider", values: "KEY — one installed provider" },
        ProjectionSpec { key: "view", values: "card (default) | requests — the served API's per-request rows (outside clients), with per-client totals" },
        ProjectionSpec { key: "client", values: "NAME|ID — with view=requests: one served-API client's rows" },
        ProjectionSpec { key: "hours", values: "N — with view=requests: how far back (default 24); with history: bounds the readings (default all retained)" },
        ProjectionSpec { key: "history", values: "ACCOUNT_ID — that account's recorded usage-window readings over time, one section per window" },
        ProjectionSpec { key: "window", values: "NAME|ID — with history: one window, by family name (Session, Week, Opus, 5-hour) or window id" },
        ProjectionSpec { key: "format", values: "markdown (default) | json — with history: json returns every reading, uncapped; with capacity: the same numbers for programs" },
        ProjectionSpec { key: "capacity", values: "(bare) | fit — bare: what each live subscription account's windows have left per model family, in list dollars and tokens at its recent mix with 90% intervals, the binding window per model, burn over the last 24 h, and each rate's provenance (measured | pooled(...) | prior(...)) with its instance count; fit: the window drain fit report (coefficients, intervals, held-out error, component check, account heterogeneity, week-by-week stability)" },
        ProjectionSpec { key: "account", values: "ACCOUNT_ID — with capacity: one account" },
        ProjectionSpec { key: "model", values: "MODEL — with capacity: one model family (opus, fable, gpt-6.1-sol); an inverse read needs it" },
        ProjectionSpec { key: "input", values: "N — with capacity and model: uncached input tokens of a spend; any of input, cacheRead, cacheWrite, output makes the read the inverse: the expected % of each window the spend uses, with P(fits)" },
        ProjectionSpec { key: "cacheRead", values: "N — with capacity and model: cache-read tokens of the spend" },
        ProjectionSpec { key: "cacheWrite", values: "N — with capacity and model: cache-write tokens of the spend" },
        ProjectionSpec { key: "output", values: "N — with capacity and model: output tokens of the spend (reasoning included)" },
    ],
    related: &[RelatedSpec { label: "each account's windows", kind: ResourceKind::ModelsAccounts, actions: false }],
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};

pub(crate) const MODELS_SPEND_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::ModelsSpend,
    uri_template: "cairn://models/spend",
    name: "Model spend",
    description: "What each line of work cost over a window, as Settings → Analytics → Spend by thread shows it: every thread with its child issues nested beneath it, then unparented issues and other spend by kind (workflow, unplaced job, no job), each with its list-price cost, billable tokens, and per-model split. A run's cost belongs to the thread reached by following parent edges up from its issue (an issue parent first, then a thread parent), a sub-agent task's to the node that spawned it, and a thread session's to the thread itself; the edges are read at query time, so reparenting an issue moves its history with it. The total equals the Analytics Cost card for the same window and project.",
    read_projections: &[
        ProjectionSpec { key: "by", values: "thread (default) — the only grouping so far" },
        ProjectionSpec { key: "window", values: "24h (default) | 7d | 30d | 90d | all — the Analytics page's ranges" },
        ProjectionSpec { key: "thread", values: "NAME | KEY/NAME | unparented | other — one root's nested tree; a bare name several projects share is refused with the candidates" },
        ProjectionSpec { key: "project", values: "KEY — only this project's spend, as the page's project scope" },
        ProjectionSpec { key: "format", values: "markdown (default) | json — the serialized tree, or the one root with thread=" },
    ],
    related: &[RelatedSpec { label: "pooled capacity per provider", kind: ResourceKind::ModelsUsage, actions: false }],
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};

pub(crate) const MODELS_LADDER_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::ModelsLadder,
    uri_template: "cairn://models/ladder",
    name: "Model ladder",
    description: "The bands and pools an allotment names, as Settings → Models shows them. The bands highest first, which is the only thing that ranks them, each with its members: the models in one band are equally capable, and a launch takes the cheapest supply in its allotment's top band, then the workspace's provider order, then the model id. Each member with its maker, its launch options other than effort (effort is chosen per task, never per model), the set pools it is also in, a newer release that supersedes it, and what licensed public benchmarks say of it. Then the hand-picked set pools and their members, the default allotment, the served session models on installed providers that no band holds, each with the band the benchmarks suggest from the bands' own members (an allotment naming one selects it there; a suggestion never puts a model in a band), any notes from the one-time conversion from tiers, and the benchmark data's license and credit lines. Change it with a `cairn://settings` patch of `models`.",
    read_projections: NO_PROJECTIONS,
    related: &[
        RelatedSpec { label: "what an allotment would select now", kind: ResourceKind::ModelsSelection, actions: false },
        RelatedSpec { label: "providers and their discovered models", kind: ResourceKind::ModelsCatalog, actions: false },
    ],
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};

pub(crate) const MODELS_SELECTION_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::ModelsSelection,
    uri_template: "cairn://models/selection",
    name: "Model selection preview",
    description: "What an allotment would run on if it launched now, with the same selection a launch makes: the allotment expanded against the pools and ladder, the candidates the catalog serves for the verb, the band its top falls in, the band's usable candidates ordered by signed dollars for the estimated task (unpriced offers last), with the task estimate, component costs and binding window where available, the candidates set aside and why, the chosen model, account and effort, and the one-line provenance. A preview: nothing is stored and no provider is probed, so it reads the usage last measured. A model named directly is never replaced; when it cannot run the preview says why instead.",
    read_projections: &[
        ProjectionSpec { key: "models", values: "ENTRY,ENTRY — the allotment: pool ids and provider/model pairs, e.g. lg,claude/fable (default: the workspace's defaultModels)" },
        ProjectionSpec { key: "verb", values: "session (default) | complete | decide — what the launch would run" },
    ],
    related: &[RelatedSpec { label: "the pools and ladder an allotment names", kind: ResourceKind::ModelsLadder, actions: false }],
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};

const MODELS_EMBEDDINGS_ACTION: KeySpec = KeySpec::new(
    "action",
    KeyType::Str,
    "pause | resume — pause holds the history backfill (the turn walk over old history and its deferred retry, and the resource sweep, which carries the issue-text refresh) where it is; new turns, issue and artifact writes, filings and search queries still embed. resume continues from where it stopped. The pause holds across restarts and model switches, and deletes nothing",
);

pub(crate) const MODELS_EMBEDDINGS_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::ModelsEmbeddings,
    uri_template: "cairn://models/embeddings",
    name: "Embeddings",
    description: "The workspace's embedding model and how far its stored vectors are in it, as Settings → Models → Embeddings shows: the explicitly selected `embeddingModel` (not set means workspace embedding is off), the width each corpus is stored at, the state (not set; verifying; running; paused by a provider failure, with when it began, the last error and the next attempt; backfill paused by the operator; complete; or unavailable and why), whether the history backfill is paused, turns embedded out of those eligible (and how many are deferred because their text could not be read yet), resources embedded out of those eligible once the resource sweep has counted them, and whether history before this install is in scope (it is when a model was chosen explicitly). Changing the model is a `cairn://settings` patch of `embeddingModel`; a verified switch discards incompatible vectors and re-embeds history. Clearing the model pauses workspace embeddings and keeps the index. Patch with action:\"pause\" or \"resume\" to hold or continue the history backfill without changing the model. Interactive embeds (search queries, new turns, filings) always go ahead of the backfill, which keeps at most one request at the provider.",
    read_projections: NO_PROJECTIONS,
    related: &[RelatedSpec { label: "providers and the embedding models they offer", kind: ResourceKind::ModelsCatalog, actions: false }],
    cross_actions: NO_CROSS_ACTIONS,
    mutations: &[MutationSpec {
        mode: ChangeMode::Patch,
        required: &[MODELS_EMBEDDINGS_ACTION],
        optional: &[],
        authority: Authority::Anyone,
        label: "pause or resume the history backfill",
        example: r#"write({changes:[{target:"cairn://models/embeddings",mode:"patch",payload:{action:"pause"}}]})"#,
    }],
};

pub(crate) const MODELS_SESSIONS_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::ModelsSessions,
    uri_template: "cairn://models/sessions",
    name: "Model sessions",
    description: "Every live model session on this host: its session id, the node it belongs to, provider, model, the account its launch chose, the provider's own id for the conversation, the machine it runs on (`local` today), whether it is busy (starting, serving a turn, or holding one open) or warm (parked between turns, resumable without a new process), and when it started. Read cairn://models/sessions/<id> for one session and to stop it. To start a session, append a task to `cairn:~/tasks` (choose its model with `models`, an allotment of pools and provider/model pairs); to send a live session a message, append to its home's `/messages` (the home is shown on each session). This resource reads and stops sessions; it does not duplicate those doors.",
    read_projections: NO_PROJECTIONS,
    related: NO_RELATED,
    cross_actions: &[CrossActionSpec {
        kind: ResourceKind::NodeTasks,
        mode: ChangeMode::Append,
        label: "start a session: delegate a task (choose its model with models)",
        presentation: None,
    }],
    mutations: NO_MUTATIONS,
};

pub(crate) const MODELS_SESSION_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::ModelsSession,
    uri_template: "cairn://models/sessions/{id}",
    name: "Model session",
    description: "One live model session, addressed by its session id (or its run id before it has one). Patch with action:\"stop\" to stop it: this is the same stop as a node's, so the active turn is interrupted, the session parks warm and resumable, and child runs stop with it. To send it a message, append to its home's `/messages` (the home is shown on the session).",
    read_projections: NO_PROJECTIONS,
    related: NO_RELATED,
    cross_actions: &[CrossActionSpec {
        kind: ResourceKind::NodeMessages,
        mode: ChangeMode::Append,
        label: "send this session a message: append to its home's messages (the home is shown on the session)",
        presentation: None,
    }],
    mutations: &[MutationSpec {
        mode: ChangeMode::Patch,
        required: &[MODELS_SESSION_ACTION],
        optional: &[],
        authority: Authority::Anyone,
        label: "stop a session",
        example: r#"write({changes:[{target:"cairn://models/sessions/SESSION_ID",mode:"patch",payload:{action:"stop"}}]})"#,
    }],
};

const MODELS_CLIENT_NAME: KeySpec = KeySpec::new(
    "name",
    KeyType::Str,
    "the client's name (letters, digits, - _ .), unique among live keys; an alias, never its identity",
);
const MODELS_CLIENT_REMOTE: KeySpec = KeySpec::new(
    "remote",
    KeyType::Bool,
    "true grants the client use of the workspace's OpenRouter account (a standing grant bound to the client); false, the default, keeps it to Cairn's own inference deployments. On a client, false revokes the grants the client holds, so only the client itself may write it; the operator revokes them at Settings → Grants",
);
const MODELS_CLIENT_CORRESPOND: KeySpec = KeySpec::new(
    "correspond",
    KeyType::Bool,
    "true grants the correspondent profile: with its key the client may read rendered cairn:// resources, watch, and append {content} to an issue, node, task or thread /messages over /api/mcp or /mcp, and nothing else (a standing workspace/default:read grant and a workspace/default/messages:write grant, bound to the client). On a client, false revokes those grants, so only the client itself may write it; the operator switches it at Settings → Grants",
);
const MODELS_CLIENT_IMPORT: KeySpec = KeySpec::new(
    "import",
    KeyType::Array(&KeyType::Object),
    "[{name, keyHash, remote?}]: clients whose existing keys are kept by hash (lowercase hex SHA-256 of the key, bgllm's scheme), all or none",
);
const MODELS_CLIENT_ORIGIN: KeySpec = KeySpec::new(
    "origin",
    KeyType::Str,
    "where imported keys were issued; default bgllm",
);
const MODELS_CLIENT_REVOKE: KeySpec = KeySpec::new(
    "revoke",
    KeyType::Bool,
    "true cuts off the key and every grant bound to it, for good. A key minted for your own thread or issue, or for an issue under your thread, is revoked at once; any other asks the operator",
);
const MODELS_CLIENTS_REVOKE: KeySpec = KeySpec::new(
    "revoke",
    KeyType::Array(&KeyType::Str),
    "client ids to revoke together, cutting off each key and every grant bound to it, for good. Keys minted for your own thread or issue, or for issues under your thread, are revoked at once; if any other is listed, the operator gets one card for the whole list, and declining it changes nothing. The reply gives each client's result",
);

pub(crate) const MODELS_CLIENTS_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::ModelsClients,
    uri_template: "cairn://models/clients",
    name: "Served API clients",
    description: "Who may call Cairn's served OpenAI-compatible API (/v1/models, chat, completions, responses, embeddings, and the System One decision route /v1/systemone, which takes TypeSafe's request unchanged and reaches Cairn's own deployments that decide over systemone, by the model's real name) from outside: each client's name, where its key came from, the last four characters of a key Cairn minted, whether it is live, whether it may use remote providers (the grant that allows it, or local-only), and when it last made a request. A key hash is never shown. Append {name} to mint a key, shown once; append {import:[...]} to keep existing keys by hash. Minting, importing and granting remote use ask the operator when an agent writes them. Patch {revoke:[ids]} to revoke several clients with at most one card. Requests are at cairn://models/usage?view=requests; the listener is the servedApi section of cairn://settings.",
    read_projections: NO_PROJECTIONS,
    related: &[RelatedSpec { label: "each client's requests", kind: ResourceKind::ModelsUsage, actions: false }],
    cross_actions: NO_CROSS_ACTIONS,
    mutations: &[
        MutationSpec {
            mode: ChangeMode::Append,
            required: &[],
            optional: &[MODELS_CLIENT_NAME, MODELS_CLIENT_REMOTE, MODELS_CLIENT_CORRESPOND, MODELS_CLIENT_IMPORT, MODELS_CLIENT_ORIGIN],
            label: "mint a client key (name), or import existing keys by hash (import)",
            authority: Authority::OperatorApproval {
                when: ", which",
                after: "",
            },
            example: r#"write({changes:[{target:"cairn://models/clients",mode:"append",payload:{name:"dig"}}]})"#,
        },
        MutationSpec {
            mode: ChangeMode::Patch,
            required: &[MODELS_CLIENTS_REVOKE],
            optional: &[],
            label: "revoke several clients at once",
            authority: Authority::OperatorApproval {
                when: ", which",
                after: " (unless every key was minted for your own thread or issue, or an issue under your thread)",
            },
            example: r#"write({changes:[{target:"cairn://models/clients",mode:"patch",payload:{revoke:["CLIENT_ID","OTHER_CLIENT_ID"]}}]})"#,
        },
    ],
};

pub(crate) const MODELS_CLIENT_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::ModelsClient,
    uri_template: "cairn://models/clients/{id}",
    name: "Served API client",
    description: "One outside client of the served API, by its immutable id: its name, key provenance and hint, whether it is live, its grants, and its recent requests. Patch {remote:true} to grant use of the workspace's OpenRouter account, or {correspond:true} to let it read Cairn and post messages as an enrolled outside agent (each asks the operator when an agent writes it). Its inbox, where replies to it land, is /messages beneath it. Patch {revoke:true} to cut it off: at once for a key minted for your own thread or issue, or an issue under your thread, and with the operator's approval for any other. Withdrawing remote use or correspondence alone revokes grants the client holds, so only the client may write it here; the operator switches them at Settings → Grants → API clients in the Cairn desktop app.",
    read_projections: NO_PROJECTIONS,
    related: &[
        RelatedSpec { label: "every served-API client", kind: ResourceKind::ModelsClients, actions: false },
        RelatedSpec { label: "its inbox: replies to it and messages it sent", kind: ResourceKind::ModelsClientMessages, actions: true },
    ],
    cross_actions: NO_CROSS_ACTIONS,
    mutations: &[MutationSpec {
        mode: ChangeMode::Patch,
        required: &[],
        optional: &[MODELS_CLIENT_REMOTE, MODELS_CLIENT_CORRESPOND, MODELS_CLIENT_REVOKE],
        label: "grant remote use or correspondence, or revoke the client",
        authority: Authority::OperatorApproval {
            when: ", which",
            after: " (revoking a key minted for your own thread or issue, or an issue under your thread, does not ask; withdrawing either grant is refused to all but the client and the operator)",
        },
        example: r#"write({changes:[{target:"cairn://models/clients/CLIENT_ID",mode:"patch",payload:{correspond:true}}]})"#,
    }],
};

pub(crate) const MODELS_CLIENT_MESSAGES_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::ModelsClientMessages,
    uri_template: "cairn://models/clients/{id}/messages",
    name: "Served API client inbox",
    description: "An enrolled outside agent's inbox: the direct messages sent to the client and the messages it sent, oldest first. A client has no session to wake, so a reply here wakes nothing; the client reads this or watches it (watch long-polls for a reply after since). Append {content} to reply. Any reader in the workspace may read it, another client included: visibility is a known property of a shared workspace, not a privacy guarantee. A client may not append to an inbox.",
    read_projections: &[
        ProjectionSpec { key: "since", values: "CURSOR — the cursor the previous read or watch returned (a message's place in write order, not a time); messages after it" },
        ProjectionSpec { key: "limit", values: "N oldest messages after since (default 50, max 500)" },
    ],
    related: &[RelatedSpec { label: "the client", kind: ResourceKind::ModelsClient, actions: false }],
    cross_actions: NO_CROSS_ACTIONS,
    mutations: &[MutationSpec {
        mode: ChangeMode::Append,
        required: &[super::specs::CONTENT],
        optional: &[],
        authority: Authority::Anyone,
        label: "reply to the client",
        example: r#"write({changes:[{target:"cairn://models/clients/CLIENT_ID/messages",mode:"append",payload:{content:"..."}}]})"#,
    }],
};
