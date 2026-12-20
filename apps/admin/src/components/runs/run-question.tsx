import {
  zQuestionAnswer,
  type PendingInput,
  type Question,
  type RunId,
} from '@sezzlee/patina-contracts/admin';
import { useMutation } from '@tanstack/react-query';
import { useServerFn } from '@tanstack/react-start';
import { useState } from 'react';
import { Button } from '@/components/ui/button';
import { Textarea } from '@/components/ui/textarea';
import { answerQuestion, getQuestion } from '@/functions/runs.functions';
import { useAdminChange } from '@/hooks/use-admin-change';
import { formatTimestampWithSeconds } from '@/lib/format';
import { m } from '@/paraglide/messages';

function answerValue(question: Question, fields: FormData) {
  const text = fields.get('text') ?? '';
  if (typeof text !== 'string') return;
  if (text.includes('\0') || new TextEncoder().encode(text).length > 16_384)
    return;
  if (question.kind === 'text') return text.trim() ? text : undefined;
  const optionIds = fields.getAll('choice').map(String).filter(Boolean);
  if (question.allowOther && text.trim()) {
    if (!optionIds.length) return { source: 'custom', text };
    if (question.multiple) return { source: 'mixed', optionIds, text };
    return;
  }
  return optionIds.length ? { source: 'option', optionIds } : undefined;
}

export function RunQuestion({
  runId,
  input,
}: {
  runId: RunId;
  input: PendingInput;
}) {
  const { inputId } = input;
  const read = useMutation({ mutationFn: useServerFn(getQuestion), gcTime: 0 });
  const send = useAdminChange({
    change: useServerFn(answerQuestion),
    invalidates: [['runs']],
    success: m.runs_answered(),
  });
  const [invalid, setInvalid] = useState(false);
  const [other, setOther] = useState(false);
  const question = read.data;
  if (question === null || send.data?.kind === 'done')
    return m.runs_question_closed();
  return (
    <div className="mt-1 grid gap-3">
      <span>
        {m.runs_question_until({
          time: formatTimestampWithSeconds(input.expiresAt),
        })}
      </span>
      {question === undefined ? (
        <Button
          className="justify-self-start"
          variant="outline"
          size="sm"
          disabled={read.isPending}
          onClick={() => read.mutate({ data: { runId, inputId } })}
        >
          {read.isPending
            ? m.common_loading()
            : read.isError
              ? m.common_retry()
              : m.runs_question_show()}
        </Button>
      ) : (
        <form
          className="grid gap-3"
          onChange={() => setInvalid(false)}
          onSubmit={(event) => {
            event.preventDefault();
            const value = answerValue(
              question,
              new FormData(event.currentTarget),
            );
            const answer = zQuestionAnswer.safeParse(value);
            if (!answer.success) {
              setInvalid(true);
              return;
            }
            send.mutate({ data: { runId, inputId, value: answer.data } });
          }}
        >
          <fieldset disabled={send.isPending} className="grid min-w-0 gap-2">
            <legend className="mb-2 whitespace-pre-wrap text-foreground wrap-anywhere">
              {question.header && (
                <strong className="block">{question.header}</strong>
              )}
              {question.question}
            </legend>
            {question.kind === 'choice' &&
              question.options.map((option) => (
                <label
                  key={option.id}
                  className="flex items-start gap-2 wrap-anywhere"
                >
                  <input
                    type={question.multiple ? 'checkbox' : 'radio'}
                    name="choice"
                    value={option.id}
                    onChange={() => setOther(false)}
                    className="mt-1 accent-primary"
                  />
                  <span>
                    {option.label}
                    {option.recommended && (
                      <strong> · {m.runs_question_recommended()}</strong>
                    )}
                    {option.description && (
                      <span className="block">{option.description}</span>
                    )}
                  </span>
                </label>
              ))}
            {question.kind === 'choice' &&
              question.allowOther &&
              !question.multiple && (
                <label className="flex items-center gap-2">
                  <input
                    type="radio"
                    name="choice"
                    value=""
                    onChange={() => setOther(true)}
                    className="accent-primary"
                  />
                  {m.common_other()}
                </label>
              )}
            {(question.kind === 'text' ||
              (question.allowOther && (question.multiple || other))) && (
              <Textarea
                name="text"
                aria-label={
                  question.kind === 'text'
                    ? question.question
                    : m.common_other()
                }
                aria-invalid={invalid}
                required={question.kind === 'text' || !question.multiple}
              />
            )}
          </fieldset>
          {invalid && (
            <p className="text-destructive" role="alert">
              {m.runs_question_invalid()}
            </p>
          )}
          <Button
            type="submit"
            disabled={send.isPending}
            className="justify-self-start"
            size="sm"
          >
            {m.runs_question_send()}
          </Button>
        </form>
      )}
    </div>
  );
}
