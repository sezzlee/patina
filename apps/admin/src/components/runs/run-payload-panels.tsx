import { m } from '@/paraglide/messages';
import type { AdminRunDetail } from '@sezzlee/patina-contracts/admin';
import {
  zInstructions,
  zRunInput,
  zRunResult,
  type Image,
  type WebCitation,
} from '@sezzlee/patina-contracts/v1';
import {
  CircleAlertIcon,
  CodeIcon,
  ExternalLinkIcon,
  EyeOffIcon,
  FileTextIcon,
  ImageIcon,
  Maximize2Icon,
  MessageSquareTextIcon,
  SparklesIcon,
} from 'lucide-react';
import { useState } from 'react';
import { CopyButton } from '@/components/copy-button';
import {
  detectNotRetained,
  formatBytes,
  prettyJson,
  tryParseStructuredJson,
  type RetentionSummary,
} from '@/components/runs/run-retention';
import { Alert, AlertDescription, AlertTitle } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  Card,
  CardAction,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
} from '@/components/ui/card';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import { Separator } from '@/components/ui/separator';
import { formatNumber } from '@/lib/format';

export function RunPayloadPanels({ run }: { run: AdminRunDetail }) {
  return (
    <div className="flex flex-col gap-4">
      <InputPanel input={run.input} instructions={run.instructions} />
      <OutputPanel run={run} />
    </div>
  );
}

function NotRetainedBox({ summary }: { summary: RetentionSummary }) {
  return (
    <div className="flex flex-col gap-2 rounded-lg border border-dashed bg-muted/30 p-3 text-xs">
      <div className="flex items-center gap-2 font-medium text-muted-foreground">
        <EyeOffIcon aria-hidden="true" className="size-3.5 shrink-0" />
        <span>{summary.label}</span>
      </div>
      {summary.details.length > 0 ? (
        <dl className="flex flex-wrap gap-x-4 gap-y-1 text-xs">
          {summary.details.map(({ label, value }) => (
            <div key={label} className="flex items-center gap-1.5">
              <dt className="text-muted-foreground">{label}:</dt>
              <dd className="font-mono font-medium tabular-nums">{value}</dd>
            </div>
          ))}
        </dl>
      ) : null}
    </div>
  );
}

function InputPanel({
  input,
  instructions,
}: {
  input: unknown;
  instructions: unknown;
}) {
  const inputNotRetained = detectNotRetained(input);
  const parsedInput =
    inputNotRetained === null ? zRunInput.safeParse(input) : null;
  const instructionsNotRetained = detectNotRetained(instructions);
  const parsedInstructions =
    instructions !== null &&
    instructions !== undefined &&
    instructionsNotRetained === null
      ? zInstructions.safeParse(instructions)
      : null;

  const copyText =
    parsedInput?.success === true
      ? parsedInput.data.text
      : input !== null && input !== undefined
        ? prettyJson(input)
        : null;

  return (
    <Card>
      <CardHeader>
        <CardTitle className="flex items-center gap-2 text-sm">
          <MessageSquareTextIcon
            aria-hidden="true"
            className="size-4 text-muted-foreground"
          />
          {m.runs_instructions()}
        </CardTitle>
        <CardDescription>{m.runs_input_hint()}</CardDescription>
        {copyText !== null && inputNotRetained === null ? (
          <CardAction>
            <CopyButton
              value={copyText}
              label={m.runs_copy_input()}
              size="icon-xs"
            />
          </CardAction>
        ) : null}
      </CardHeader>
      <CardContent className="flex flex-col gap-4">
        <div className="flex flex-col gap-2">
          <div className="flex items-center justify-between gap-2">
            <h4 className="text-xs font-medium text-muted-foreground">
              {m.runs_input_text()}
            </h4>
            {parsedInput?.success === true ? (
              <span className="font-mono text-[11px] text-muted-foreground tabular-nums">
                {m.runs_characters({
                  count: formatNumber(parsedInput.data.text.length),
                })}
              </span>
            ) : null}
          </div>

          {inputNotRetained !== null ? (
            <NotRetainedBox summary={inputNotRetained} />
          ) : input === null || input === undefined ? (
            <NotRetainedBox
              summary={{
                kind: 'not_retained',
                label: m.runs_input_not_saved(),
                details: [],
              }}
            />
          ) : parsedInput?.success === true ? (
            <pre className="max-h-96 overflow-auto rounded-lg border bg-muted/30 p-3 font-mono text-xs leading-relaxed whitespace-pre-wrap break-words">
              {parsedInput.data.text}
            </pre>
          ) : (
            <pre className="max-h-96 overflow-auto rounded-lg border bg-muted/30 p-3 font-mono text-xs leading-relaxed whitespace-pre-wrap break-words">
              {prettyJson(input)}
            </pre>
          )}
        </div>

        {parsedInput?.success === true &&
        parsedInput.data.images !== undefined &&
        parsedInput.data.images.length > 0 ? (
          <div className="flex flex-col gap-2">
            <div className="flex items-center justify-between gap-2">
              <h4 className="flex items-center gap-1.5 text-xs font-medium text-muted-foreground">
                <ImageIcon aria-hidden="true" className="size-3.5" />
                {m.runs_images()}
              </h4>
              <Badge variant="outline">
                {parsedInput.data.images.length} {m.profiles_image()}
              </Badge>
            </div>
            <InputImageGallery images={parsedInput.data.images} />
          </div>
        ) : null}

        {instructions !== null && instructions !== undefined ? (
          <>
            <Separator />
            <div className="flex flex-col gap-3">
              <h4 className="flex items-center gap-1.5 text-xs font-medium text-muted-foreground">
                <FileTextIcon aria-hidden="true" className="size-3.5" />
                {m.runs_instructions_label()}
              </h4>
              {instructionsNotRetained !== null ? (
                <NotRetainedBox summary={instructionsNotRetained} />
              ) : parsedInstructions?.success === true ? (
                <div className="flex flex-col gap-3">
                  {parsedInstructions.data.system !== undefined ? (
                    <InstructionBlock
                      label={m.runs_system()}
                      text={parsedInstructions.data.system}
                    />
                  ) : null}
                  {parsedInstructions.data.developer !== undefined ? (
                    <InstructionBlock
                      label={m.runs_developer()}
                      text={parsedInstructions.data.developer}
                    />
                  ) : null}
                  {parsedInstructions.data.system === undefined &&
                  parsedInstructions.data.developer === undefined ? (
                    <p className="text-xs text-muted-foreground">
                      {m.runs_no_instructions()}
                    </p>
                  ) : null}
                </div>
              ) : (
                <pre className="max-h-72 overflow-auto rounded-lg border bg-muted/30 p-3 font-mono text-xs leading-relaxed whitespace-pre-wrap break-words">
                  {prettyJson(instructions)}
                </pre>
              )}
            </div>
          </>
        ) : null}
      </CardContent>
    </Card>
  );
}

function InstructionBlock({ label, text }: { label: string; text: string }) {
  return (
    <div className="flex flex-col gap-1.5">
      <div className="flex items-center justify-between gap-2">
        <Badge variant="outline" className="font-mono">
          {label}
        </Badge>
        <div className="flex items-center gap-1">
          <span className="font-mono text-[11px] text-muted-foreground tabular-nums">
            {m.runs_characters({ count: formatNumber(text.length) })}
          </span>
          <CopyButton
            value={text}
            label={m.runs_copy_instruction({ label })}
            size="icon-xs"
          />
        </div>
      </div>
      <pre className="max-h-72 overflow-auto rounded-lg border bg-muted/30 p-3 font-mono text-xs leading-relaxed whitespace-pre-wrap break-words">
        {text}
      </pre>
    </div>
  );
}

function estimateBase64Bytes(data: string): number {
  const trimmed = data.trim();
  const padding = trimmed.endsWith('==') ? 2 : trimmed.endsWith('=') ? 1 : 0;
  return Math.max(0, Math.floor((trimmed.length * 3) / 4) - padding);
}

function isWebUrl(value: string): boolean {
  try {
    const { protocol } = new URL(value);
    return protocol === 'https:' || protocol === 'http:';
  } catch {
    return false;
  }
}

function InputImageGallery({ images }: { images: Image[] }) {
  const [preview, setPreview] = useState<{
    src: string;
    title: string;
    detail: string;
    externalUrl?: string | undefined;
  } | null>(null);

  return (
    <>
      <div className="grid grid-cols-2 gap-2.5 sm:grid-cols-3">
        {images.map((image, index) => {
          const isInline = 'data' in image;
          const src = isInline
            ? `data:${image.mediaType};base64,${image.data}`
            : isWebUrl(image.url)
              ? image.url
              : '';
          const detailLabel = image.detail ?? 'auto';
          const subtitle = isInline
            ? `${image.mediaType.replace('image/', '')} · ${formatBytes(estimateBase64Bytes(image.data))}`
            : 'URL';
          const title = m.runs_image({ index: index + 1 });

          return (
            <div
              key={`${title}-${isInline ? image.mediaType : image.url}`}
              className="flex flex-col overflow-hidden rounded-lg border bg-muted/20"
            >
              <button
                type="button"
                className="group relative flex aspect-video items-center justify-center overflow-hidden bg-muted/40 focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none"
                aria-label={m.runs_enlarge({ title })}
                onClick={() =>
                  setPreview({
                    src,
                    title,
                    detail: detailLabel,
                    externalUrl: isInline ? undefined : image.url,
                  })
                }
              >
                {isInline ? (
                  <img
                    src={src}
                    alt={title}
                    loading="lazy"
                    className="size-full object-cover"
                  />
                ) : (
                  <span className="flex flex-col items-center gap-1 text-[11px] text-muted-foreground">
                    <ImageIcon aria-hidden="true" className="size-5" />
                    {m.runs_load_image()}
                  </span>
                )}
                <span className="absolute right-1.5 bottom-1.5 rounded bg-background/85 p-1 text-foreground opacity-80 transition-opacity group-hover:opacity-100">
                  <Maximize2Icon aria-hidden="true" className="size-3" />
                </span>
              </button>
              <div className="flex items-center justify-between gap-1.5 px-2 py-1.5 text-[11px]">
                <span className="truncate font-mono text-muted-foreground">
                  {subtitle}
                </span>
                <Badge variant="secondary" className="shrink-0 font-mono">
                  {detailLabel}
                </Badge>
              </div>
              {!isInline && isWebUrl(image.url) ? (
                <a
                  href={image.url}
                  target="_blank"
                  rel="noopener noreferrer"
                  referrerPolicy="no-referrer"
                  className="flex items-center gap-1 border-t px-2 py-1 font-mono text-[10px] text-muted-foreground hover:text-foreground"
                >
                  <span className="truncate">{image.url}</span>
                  <ExternalLinkIcon
                    aria-hidden="true"
                    className="size-2.5 shrink-0"
                  />
                </a>
              ) : null}
            </div>
          );
        })}
      </div>

      <Dialog
        open={preview !== null}
        onOpenChange={(open) => {
          if (!open) setPreview(null);
        }}
      >
        <DialogContent className="sm:max-w-3xl">
          <DialogHeader>
            <DialogTitle className="flex items-center gap-2">
              <span>{preview?.title}</span>
              {preview === null ? null : (
                <Badge variant="secondary" className="font-mono">
                  {m.runs_image_detail()} {preview.detail}
                </Badge>
              )}
            </DialogTitle>
            <DialogDescription>
              {preview?.externalUrl ?? m.runs_base64_preview()}
            </DialogDescription>
          </DialogHeader>
          {preview === null ? null : (
            <div className="flex max-h-[70vh] items-center justify-center overflow-auto rounded-lg border bg-muted/20 p-2">
              <img
                src={preview.src}
                alt={preview.title}
                referrerPolicy="no-referrer"
                className="max-h-[65vh] max-w-full object-contain"
              />
            </div>
          )}
        </DialogContent>
      </Dialog>
    </>
  );
}

function OutputPanel({ run }: { run: AdminRunDetail }) {
  const [showRawText, setShowRawText] = useState(false);

  const resultNotRetained = detectNotRetained(run.result);
  const parsedResult =
    run.result !== null &&
    run.result !== undefined &&
    resultNotRetained === null
      ? zRunResult.safeParse(run.result)
      : null;

  const resultText =
    parsedResult?.success === true ? parsedResult.data.text : null;
  const structuredJson =
    resultText === null ? null : tryParseStructuredJson(resultText);
  const citations: WebCitation[] =
    parsedResult?.success === true ? (parsedResult.data.citations ?? []) : [];

  const copyPayload =
    structuredJson !== null && !showRawText
      ? structuredJson
      : resultText !== null
        ? resultText
        : run.result !== null && run.result !== undefined
          ? prettyJson(run.result)
          : run.failureMessage;

  return (
    <Card>
      <CardHeader>
        <CardTitle className="flex items-center gap-2 text-sm">
          <SparklesIcon
            aria-hidden="true"
            className="size-4 text-muted-foreground"
          />
          {m.runs_result()}
        </CardTitle>
        <CardDescription>{m.runs_result_hint()}</CardDescription>
        <CardAction className="flex items-center gap-1">
          {structuredJson !== null ? (
            <Button
              type="button"
              variant="outline"
              size="xs"
              onClick={() => setShowRawText((prev) => !prev)}
            >
              <CodeIcon data-icon="inline-start" />
              {showRawText ? m.runs_format_json() : m.runs_raw()}
            </Button>
          ) : null}
          {copyPayload !== null && resultNotRetained === null ? (
            <CopyButton
              value={copyPayload}
              label={m.runs_copy_output()}
              size="icon-xs"
            />
          ) : null}
        </CardAction>
      </CardHeader>
      <CardContent className="flex flex-col gap-4">
        {run.failureCode !== null || run.failureMessage !== null ? (
          <Alert variant="destructive">
            <CircleAlertIcon />
            <AlertTitle className="flex flex-wrap items-center gap-2">
              <span>{m.runs_failed()}</span>
              {run.failureCode === null ? null : (
                <Badge variant="destructive" className="font-mono">
                  {run.failureCode}
                </Badge>
              )}
            </AlertTitle>
            <AlertDescription className="mt-1 font-mono text-xs leading-relaxed whitespace-pre-wrap break-words">
              {run.failureMessage ?? m.runs_no_error()}
            </AlertDescription>
          </Alert>
        ) : null}

        {resultNotRetained !== null ? (
          <NotRetainedBox summary={resultNotRetained} />
        ) : parsedResult?.success === true ? (
          <>
            <div className="flex flex-col gap-2">
              <div className="flex items-center justify-between gap-2">
                <div className="flex items-center gap-1.5">
                  <span className="text-xs font-medium text-muted-foreground">
                    {structuredJson !== null
                      ? m.runs_structured()
                      : m.runs_response()}
                  </span>
                  {structuredJson !== null ? (
                    <Badge variant="secondary" className="font-mono">
                      JSON
                    </Badge>
                  ) : null}
                </div>
                <span className="font-mono text-[11px] text-muted-foreground tabular-nums">
                  {m.runs_characters({
                    count: formatNumber(parsedResult.data.text.length),
                  })}
                </span>
              </div>
              <pre className="max-h-[32rem] overflow-auto rounded-lg border bg-muted/30 p-3 font-mono text-xs leading-relaxed whitespace-pre-wrap break-words">
                {structuredJson !== null && !showRawText
                  ? structuredJson
                  : parsedResult.data.text}
              </pre>
            </div>

            {citations.length > 0 ? (
              <>
                <Separator />
                <div className="flex flex-col gap-2">
                  <div className="flex items-center justify-between gap-2">
                    <h4 className="text-xs font-medium text-muted-foreground">
                      {m.runs_citations()}
                    </h4>
                    <Badge variant="outline">{citations.length}</Badge>
                  </div>
                  <ol className="flex flex-col gap-2">
                    {citations.map((citation, index) => (
                      <li
                        key={`${citation.url}-${index}`}
                        className="flex flex-col gap-1 rounded-lg border bg-muted/20 p-2.5 text-xs"
                      >
                        <a
                          href={
                            isWebUrl(citation.url) ? citation.url : undefined
                          }
                          target="_blank"
                          rel="noopener noreferrer"
                          referrerPolicy="no-referrer"
                          className="flex items-center gap-1.5 font-medium underline-offset-4 hover:underline"
                        >
                          <span className="truncate">
                            {citation.title ?? citation.url}
                          </span>
                          <ExternalLinkIcon
                            aria-hidden="true"
                            className="size-3 shrink-0 text-muted-foreground"
                          />
                        </a>
                        <span className="truncate font-mono text-[11px] text-muted-foreground">
                          {citation.url}
                        </span>
                        {citation.citedText === undefined ? null : (
                          <p className="mt-0.5 border-l-2 pl-2 text-muted-foreground">
                            {citation.citedText}
                          </p>
                        )}
                      </li>
                    ))}
                  </ol>
                </div>
              </>
            ) : null}
          </>
        ) : run.result !== null && run.result !== undefined ? (
          <pre className="max-h-[32rem] overflow-auto rounded-lg border bg-muted/30 p-3 font-mono text-xs leading-relaxed whitespace-pre-wrap break-words">
            {prettyJson(run.result)}
          </pre>
        ) : run.status === 'succeeded' ? (
          <NotRetainedBox
            summary={{
              kind: 'not_retained',
              label: m.runs_output_not_saved(),
              details: [],
            }}
          />
        ) : run.failureCode === null && run.failureMessage === null ? (
          <p className="rounded-lg border border-dashed px-3 py-4 text-center text-xs text-muted-foreground">
            {run.status === 'cancelled'
              ? m.runs_canceled_output()
              : run.status === 'needs_attention'
                ? m.runs_pending_output()
                : m.runs_future_output()}
          </p>
        ) : null}
      </CardContent>
    </Card>
  );
}
