import {
  zListAdminProblemsQuery,
  zProblemCategory,
  type ProblemCategory,
} from '@sezzlee/patina-contracts/admin';
import { useSuspenseQuery } from '@tanstack/react-query';
import { Link, createFileRoute } from '@tanstack/react-router';
import { RefreshCwIcon } from 'lucide-react';
import { useState, type FormEvent } from 'react';
import { PageBody, PageHeader } from '@/components/page-header';
import { Button } from '@/components/ui/button';
import { Empty, EmptyHeader, EmptyTitle } from '@/components/ui/empty';
import {
  Field,
  FieldError,
  FieldGroup,
  FieldLabel,
} from '@/components/ui/field';
import { Input } from '@/components/ui/input';
import {
  Select,
  SelectContent,
  SelectGroup,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table';
import {
  formatNumber,
  formatTimestampWithSeconds,
  isoToLocalInput,
  localInputToIso,
} from '@/lib/format';
import { m } from '@/paraglide/messages';
import { applicationsQuery, problemsQuery } from '@/queries';

const categoryLabels = {
  missing_input: m.problems_missing_input,
  credential_failure: m.problems_credential_failure,
  tool_silent_failure: m.problems_tool_silent_failure,
  environment: m.problems_environment,
  other: m.problems_other,
} satisfies Record<ProblemCategory, () => string>;

const searchSchema = zListAdminProblemsQuery.omit({ limit: true });

export const Route = createFileRoute('/problems')({
  validateSearch: searchSchema,
  loaderDeps: ({ search }) => search,
  loader: ({ context, deps }) =>
    Promise.all([
      context.queryClient.query({
        ...problemsQuery(deps),
        staleTime: 'static',
      }),
      context.queryClient.query({ ...applicationsQuery, staleTime: 'static' }),
    ]),
  component: ProblemsPage,
});

function ProblemsPage() {
  const search = Route.useSearch();
  const {
    data: page,
    isFetching,
    refetch,
  } = useSuspenseQuery(problemsQuery(search));
  return (
    <>
      <PageHeader
        title={m.nav_problems()}
        description={m.problems_hint()}
        actions={
          <Button
            variant="outline"
            size="sm"
            disabled={isFetching}
            onClick={() => void refetch()}
          >
            <RefreshCwIcon data-icon="inline-start" />
            {m.common_refresh()}
          </Button>
        }
      />
      <PageBody>
        <Filters key={JSON.stringify(search)} />
        {page.problems.length === 0 ? (
          <Empty>
            <EmptyHeader>
              <EmptyTitle>{m.problems_empty()}</EmptyTitle>
            </EmptyHeader>
          </Empty>
        ) : (
          <div className="overflow-hidden rounded-xl border bg-card">
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead>{m.common_application()}</TableHead>
                  <TableHead>{m.problems_category()}</TableHead>
                  <TableHead>{m.problems_message()}</TableHead>
                  <TableHead className="text-right">
                    {m.problems_count()}
                  </TableHead>
                  <TableHead>{m.problems_first()}</TableHead>
                  <TableHead>{m.problems_last()}</TableHead>
                  <TableHead>{m.problems_recent()}</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {page.problems.map((problem) => (
                  <TableRow
                    key={JSON.stringify([
                      problem.applicationId,
                      problem.profileId,
                      problem.category,
                      problem.recentRunIds[0],
                      problem.lastSeen,
                    ])}
                  >
                    <TableCell>
                      <Link
                        to="/applications/$applicationId"
                        params={{ applicationId: problem.applicationId }}
                        className="font-medium hover:underline"
                      >
                        {problem.applicationName}
                      </Link>
                      <div className="text-xs text-muted-foreground">
                        {problem.profileId}
                      </div>
                    </TableCell>
                    <TableCell className="max-w-44 whitespace-normal">
                      {categoryLabels[problem.category]()}
                    </TableCell>
                    <TableCell className="min-w-64 max-w-lg whitespace-pre-wrap wrap-anywhere">
                      <bdi>{problem.message}</bdi>
                    </TableCell>
                    <TableCell className="text-right tabular-nums">
                      {formatNumber(problem.count)}
                    </TableCell>
                    <TableCell className="whitespace-normal tabular-nums">
                      {formatTimestampWithSeconds(problem.firstSeen)}
                    </TableCell>
                    <TableCell className="whitespace-normal tabular-nums">
                      {formatTimestampWithSeconds(problem.lastSeen)}
                    </TableCell>
                    <TableCell>
                      <div className="flex flex-col gap-1">
                        {problem.recentRunIds.map((runId) => (
                          <Link
                            key={runId}
                            to="/runs/$runId"
                            params={{ runId }}
                            title={runId}
                            aria-label={m.runs_open_details({ id: runId })}
                            className="font-mono text-xs text-primary underline underline-offset-2"
                          >
                            {runId.slice(-8)}
                          </Link>
                        ))}
                      </div>
                    </TableCell>
                  </TableRow>
                ))}
              </TableBody>
            </Table>
          </div>
        )}
        <div className="flex justify-end gap-2">
          {search.before ? (
            <Button variant="outline" size="sm" asChild>
              <Link to="/problems" search={{ ...search, before: undefined }}>
                {m.runs_newest()}
              </Link>
            </Button>
          ) : null}
          {page.nextBefore ? (
            <Button variant="outline" size="sm" asChild>
              <Link
                to="/problems"
                search={{ ...search, before: page.nextBefore }}
              >
                {m.problems_older()}
              </Link>
            </Button>
          ) : null}
        </div>
      </PageBody>
    </>
  );
}

const ALL = '__all__';

function Filters() {
  const search = Route.useSearch();
  const navigate = Route.useNavigate();
  const { data: applications } = useSuspenseQuery(applicationsQuery);
  const [invalid, setInvalid] = useState(false);
  function apply(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const data = new FormData(event.currentTarget);
    const from = data.get('from');
    const to = data.get('to');
    const createdFrom =
      typeof from === 'string' ? localInputToIso(from) : undefined;
    const createdTo = typeof to === 'string' ? localInputToIso(to) : undefined;
    if (createdFrom && createdTo && createdFrom >= createdTo) {
      setInvalid(true);
      return;
    }
    setInvalid(false);
    void navigate({
      search: {
        applicationId: applications.find(
          ({ id }) => id === data.get('application'),
        )?.id,
        category: zProblemCategory.options.find(
          (category) => category === data.get('category'),
        ),
        createdFrom,
        createdTo,
      },
    });
  }

  return (
    <form onSubmit={apply}>
      <FieldGroup className="grid items-end gap-3 sm:grid-cols-2 xl:grid-cols-[1fr_1fr_auto_auto_auto]">
        <Field>
          <FieldLabel htmlFor="application">
            {m.common_application()}
          </FieldLabel>
          <Select name="application" defaultValue={search.applicationId ?? ALL}>
            <SelectTrigger id="application" className="w-full">
              <SelectValue />
            </SelectTrigger>
            <SelectContent>
              <SelectGroup>
                <SelectItem value={ALL}>{m.common_all_apps()}</SelectItem>
                {applications.map(({ id, name }) => (
                  <SelectItem key={id} value={id}>
                    {name}
                  </SelectItem>
                ))}
              </SelectGroup>
            </SelectContent>
          </Select>
        </Field>
        <Field>
          <FieldLabel htmlFor="category">{m.problems_category()}</FieldLabel>
          <Select name="category" defaultValue={search.category ?? ALL}>
            <SelectTrigger id="category" className="w-full">
              <SelectValue />
            </SelectTrigger>
            <SelectContent>
              <SelectGroup>
                <SelectItem value={ALL}>{m.problems_all()}</SelectItem>
                {zProblemCategory.options.map((category) => (
                  <SelectItem key={category} value={category}>
                    {categoryLabels[category]()}
                  </SelectItem>
                ))}
              </SelectGroup>
            </SelectContent>
          </Select>
        </Field>
        <Field>
          <FieldLabel htmlFor="from">{m.runs_start_time()}</FieldLabel>
          <Input
            id="from"
            name="from"
            type="datetime-local"
            defaultValue={isoToLocalInput(search.createdFrom)}
          />
        </Field>
        <Field data-invalid={invalid || undefined}>
          <FieldLabel htmlFor="to">{m.runs_end_time()}</FieldLabel>
          <Input
            id="to"
            name="to"
            type="datetime-local"
            defaultValue={isoToLocalInput(search.createdTo)}
            aria-invalid={invalid || undefined}
          />
          {invalid ? <FieldError>{m.problems_range()}</FieldError> : null}
        </Field>
        <div className="flex gap-2">
          <Button type="submit" variant="secondary">
            {m.runs_apply()}
          </Button>
          {Object.values(search).some((value) => value !== undefined) ? (
            <Button variant="ghost" asChild>
              <Link to="/problems" search={{}}>
                {m.common_clear()}
              </Link>
            </Button>
          ) : null}
        </div>
      </FieldGroup>
    </form>
  );
}
