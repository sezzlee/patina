import { PageSection } from '@/components/page-section';
import type {
  ApplicationId,
  SkillLockImportOutcome,
  SkillLockImportResult,
} from '@sezzlee/patina-contracts/admin';
import { useQuery } from '@tanstack/react-query';
import { useServerFn } from '@tanstack/react-start';
import { GitBranchIcon, RefreshCwIcon, UploadIcon } from 'lucide-react';
import { useId, useState } from 'react';
import { toast } from 'sonner';
import {
  AlertDialog,
  AlertDialogAction,
  AlertDialogCancel,
  AlertDialogContent,
  AlertDialogDescription,
  AlertDialogFooter,
  AlertDialogHeader,
  AlertDialogTitle,
  AlertDialogTrigger,
} from '@/components/ui/alert-dialog';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Checkbox } from '@/components/ui/checkbox';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
  DialogTrigger,
} from '@/components/ui/dialog';
import {
  Field,
  FieldDescription,
  FieldError,
  FieldGroup,
  FieldLabel,
} from '@/components/ui/field';
import { Input } from '@/components/ui/input';
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table';
import {
  deleteSkill,
  type getSkillUsage,
  importSkill,
  importSkillLock,
  type listSkills,
  type listSkillVersions,
  SKILL_LOCK_MAX_BYTES,
  SKILL_ZIP_MAX_BYTES,
  setSkillDefault,
  syncSkill,
  uploadSkill,
} from '@/functions/skills.functions';
import { useAdminChange } from '@/hooks/use-admin-change';
import { formatNumber, formatTimestamp } from '@/lib/format';
import { m } from '@/paraglide/messages';
import { skillsQuery, skillUsageQuery, skillVersionsQuery } from '@/queries';

export type Skill = Awaited<ReturnType<typeof listSkills>>[number];
type SkillVersion = Awaited<ReturnType<typeof listSkillVersions>>[number];
type SkillUsageCounts = Awaited<ReturnType<typeof getSkillUsage>>['totals'];
type Owner = ApplicationId | null;

export function SkillsCard({
  owner,
  skills,
  title,
  description,
}: {
  owner: Owner;
  skills: readonly Skill[];
  title: string;
  description: string;
}) {
  return (
    <PageSection
      title={title}
      description={description}
      actions={
        <>
          <ImportSkillDialog owner={owner} />
          <UploadSkillDialog owner={owner} />
        </>
      }
    >
      {skills.length === 0 ? (
        <p className="text-muted-foreground">{m.skills_empty()}</p>
      ) : (
        <Table aria-label={title}>
          <TableHeader>
            <TableRow>
              <TableHead>{m.skills_skill()}</TableHead>
              <TableHead>{m.common_status()}</TableHead>
              <TableHead>{m.skills_latest()}</TableHead>
              <TableHead>{m.skills_updated()}</TableHead>
              <TableHead />
            </TableRow>
          </TableHeader>
          <TableBody>
            {skills.map((skill) => (
              <TableRow key={skill.id}>
                <TableCell className="min-w-56 whitespace-normal">
                  <p className="font-mono font-medium">{skill.name}</p>
                  {skill.pluginId && (
                    <Badge variant="outline" title={m.plugins_owned()}>
                      {m.plugins_from({
                        name: skill.name.split(':')[0] ?? skill.name,
                      })}
                    </Badge>
                  )}
                  {skill.description !== null && (
                    <p className="text-sm text-muted-foreground">
                      {skill.description}
                    </p>
                  )}
                </TableCell>
                <TableCell>
                  <SkillStatus skill={skill} />
                </TableCell>
                <TableCell>v{skill.latestVersion ?? '—'}</TableCell>
                <TableCell className="text-muted-foreground">
                  {formatTimestamp(skill.updatedAt)}
                </TableCell>
                <TableCell className="text-right">
                  <VersionsDialog owner={owner} skill={skill} />
                  {!skill.pluginId && (
                    <DeleteSkillButton owner={owner} skill={skill} />
                  )}
                </TableCell>
              </TableRow>
            ))}
          </TableBody>
        </Table>
      )}
    </PageSection>
  );
}

export function SkillStatus({ skill }: { skill: Skill }) {
  return skill.defaultVersion === null ? (
    <Badge variant="outline">{m.skills_draft()}</Badge>
  ) : (
    <Badge variant="secondary">
      {m.skills_live_version({ version: skill.defaultVersion })}
    </Badge>
  );
}

function UploadSkillDialog({ owner }: { owner: Owner }) {
  const id = useId();
  const [open, setOpen] = useState(false);
  const [file, setFile] = useState<File | null>(null);
  const [publish, setPublish] = useState(true);
  const upload = useAdminChange({
    change: useServerFn(uploadSkill),
    invalidates: [skillsQuery(owner).queryKey],
  });
  const tooLarge = file !== null && file.size > SKILL_ZIP_MAX_BYTES;
  const shared = owner === null;

  async function submit() {
    if (file === null || tooLarge) return;
    const form = new FormData();
    form.set('package', file);
    form.set('owner', owner ?? '');
    form.set('makeDefault', String(!shared && publish));
    const outcome = await upload.mutateAsync({ data: form });
    if (outcome.kind !== 'done') return;
    const { created, skill, version } = outcome.value;
    toastUpload(created, skill.name, version.version);
    setFile(null);
    setOpen(false);
  }

  return (
    <Dialog open={open} onOpenChange={setOpen}>
      <DialogTrigger asChild>
        <Button size="sm">
          <UploadIcon data-icon="inline-start" />
          {m.skills_upload()}
        </Button>
      </DialogTrigger>
      <DialogContent>
        <form
          className="flex flex-col gap-6"
          onSubmit={(event) => {
            event.preventDefault();
            void submit();
          }}
        >
          <DialogHeader>
            <DialogTitle>{m.skills_package_title()}</DialogTitle>
            <DialogDescription>{m.skills_upload_help()}</DialogDescription>
          </DialogHeader>
          <FieldGroup>
            <Field data-invalid={tooLarge || undefined}>
              <FieldLabel htmlFor={`${id}-package`}>
                {m.skills_package()}
              </FieldLabel>
              <Input
                id={`${id}-package`}
                type="file"
                accept=".zip,application/zip"
                aria-invalid={tooLarge || undefined}
                onChange={(event) => setFile(event.target.files?.[0] ?? null)}
              />
              {tooLarge && (
                <FieldDescription>{m.skills_large()}</FieldDescription>
              )}
            </Field>
            <PublishChoice
              id={`${id}-publish`}
              shared={shared}
              publish={publish}
              onChange={setPublish}
            />
          </FieldGroup>
          <DialogFooter>
            <Button
              type="submit"
              disabled={file === null || tooLarge || upload.isPending}
            >
              {m.skills_upload()}
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  );
}

function ImportSkillDialog({ owner }: { owner: Owner }) {
  const id = useId();
  const [open, setOpen] = useState(false);
  const [mode, setMode] = useState('source');
  const [source, setSource] = useState('');
  const [file, setFile] = useState<File>();
  const [fileError, setFileError] = useState('');
  const [reading, setReading] = useState(false);
  const [results, setResults] = useState<SkillLockImportResult[]>();
  const [publish, setPublish] = useState(true);
  const importFn = useAdminChange({
    change: useServerFn(importSkill),
    invalidates: [skillsQuery(owner).queryKey],
  });
  const importLockFn = useAdminChange({
    change: useServerFn(importSkillLock),
    invalidates: [skillsQuery(owner).queryKey],
  });
  const shared = owner === null;
  const fromLock = mode === 'lock';
  const pending = reading || importFn.isPending || importLockFn.isPending;

  async function submitLock(file: File) {
    setReading(true);
    setResults(undefined);
    setFileError('');
    let lockJson: string;
    try {
      lockJson = await file.text();
      const lock: unknown = JSON.parse(lockJson);
      if (typeof lock !== 'object' || lock === null || Array.isArray(lock)) {
        setFileError(m.skills_invalid_lock());
        setReading(false);
        return;
      }
    } catch {
      setFileError(m.skills_invalid_json());
      setReading(false);
      return;
    }
    setReading(false);
    importLockFn.mutate(
      { data: { owner, lockJson, makeDefault: !shared && publish } },
      {
        onSuccess: (outcome) => {
          if (outcome.kind === 'done') setResults(outcome.value.results);
        },
      },
    );
  }

  async function submit() {
    if (pending) return;
    if (fromLock) {
      if (file && !fileError) await submitLock(file);
      return;
    }
    if (source.trim() === '') return;
    const outcome = await importFn.mutateAsync({
      data: { owner, source, makeDefault: !shared && publish },
    });
    if (outcome.kind !== 'done') return;
    const { created, skill, version } = outcome.value;
    toastUpload(created, skill.name, version.version);
    setSource('');
    setOpen(false);
  }

  return (
    <Dialog
      open={open}
      onOpenChange={(next) => {
        setOpen(next);
        setFile(undefined);
        setFileError('');
      }}
    >
      <DialogTrigger asChild>
        <Button size="sm" variant="outline">
          <GitBranchIcon data-icon="inline-start" />
          {m.skills_github()}
        </Button>
      </DialogTrigger>
      <DialogContent>
        <form
          className="flex flex-col gap-6"
          onSubmit={(event) => {
            event.preventDefault();
            void submit();
          }}
        >
          <DialogHeader>
            <DialogTitle>{m.skills_github_title()}</DialogTitle>
            <DialogDescription>
              {fromLock ? (
                m.skills_lock_help()
              ) : (
                <>
                  {m.skills_source_help()} <code>npx skills add …</code> ·{' '}
                  <code>owner/repo</code>
                </>
              )}
            </DialogDescription>
          </DialogHeader>
          <FieldGroup>
            <Field>
              <FieldLabel htmlFor={`${id}-mode`}>
                {m.skills_method()}
              </FieldLabel>
              <select
                id={`${id}-mode`}
                className="border-input bg-background h-9 rounded-md border px-3 text-sm"
                value={mode}
                disabled={pending}
                onChange={(event) => {
                  setMode(event.target.value);
                  setFile(undefined);
                  setFileError('');
                  setResults(undefined);
                }}
              >
                <option value="source">{m.skills_address()}</option>
                <option value="lock">{m.skills_lock()}</option>
              </select>
            </Field>
            {fromLock ? (
              <Field data-invalid={!!fileError}>
                <FieldLabel htmlFor={`${id}-lock`}>skills-lock.json</FieldLabel>
                <Input
                  id={`${id}-lock`}
                  type="file"
                  accept=".json,application/json"
                  aria-invalid={!!fileError}
                  aria-describedby={fileError ? `${id}-lock-error` : undefined}
                  disabled={pending}
                  onChange={(event) => {
                    const selected = event.target.files?.[0];
                    setFile(selected);
                    setResults(undefined);
                    setFileError(
                      selected && selected.size > SKILL_LOCK_MAX_BYTES
                        ? m.skills_lock_large()
                        : '',
                    );
                  }}
                />
                {fileError && (
                  <FieldError id={`${id}-lock-error`}>{fileError}</FieldError>
                )}
              </Field>
            ) : (
              <Field>
                <FieldLabel htmlFor={`${id}-source`}>
                  {m.skills_source()}
                </FieldLabel>
                <Input
                  id={`${id}-source`}
                  value={source}
                  maxLength={2048}
                  autoComplete="off"
                  spellCheck={false}
                  placeholder="npx skills add owner/repo --skill my-skill"
                  onChange={(event) => setSource(event.target.value)}
                />
              </Field>
            )}
            <PublishChoice
              id={`${id}-publish`}
              shared={shared}
              publish={publish}
              onChange={setPublish}
            />
          </FieldGroup>
          {results && <LockImportResults results={results} />}
          <DialogFooter>
            <Button
              type="submit"
              disabled={
                pending ||
                (fromLock ? !file || !!fileError : source.trim() === '')
              }
            >
              {pending ? m.skills_importing() : m.skills_import()}
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  );
}

const lockOutcomeLabels: Record<SkillLockImportOutcome, () => string> = {
  created: m.skills_added,
  existing: m.skills_existing,
  refused: m.skills_refused,
  failed: m.common_failed,
};

function LockImportResults({ results }: { results: SkillLockImportResult[] }) {
  return (
    <section aria-live="polite">
      <h3 className="text-sm font-medium">{m.skills_results()}</h3>
      {results.length === 0 ? (
        <p className="text-muted-foreground text-sm">{m.skills_empty_lock()}</p>
      ) : (
        <ul className="max-h-56 divide-y overflow-y-auto">
          {results.map(({ name, outcome, reason, version }, index) => (
            <li key={`${index}-${name}`} className="py-2 text-sm">
              <div className="flex items-start justify-between gap-2">
                <span className="break-all">{name}</span>
                <Badge variant="secondary">
                  {lockOutcomeLabels[outcome]()}
                </Badge>
              </div>
              {version !== undefined && (
                <p className="text-muted-foreground">
                  {m.skills_version()} {version}
                </p>
              )}
              {reason && (
                <p className="text-muted-foreground break-words">{reason}</p>
              )}
            </li>
          ))}
        </ul>
      )}
    </section>
  );
}

function PublishChoice({
  id,
  shared,
  publish,
  onChange,
}: {
  id: string;
  shared: boolean;
  publish: boolean;
  onChange: (publish: boolean) => void;
}) {
  return shared ? (
    <p className="text-sm text-muted-foreground">{m.skills_shared_help()}</p>
  ) : (
    <Field orientation="horizontal">
      <Checkbox
        id={id}
        checked={publish}
        onCheckedChange={(checked) => onChange(checked === true)}
      />
      <FieldLabel htmlFor={id}>{m.skills_publish_now()}</FieldLabel>
    </Field>
  );
}

function toastUpload(created: boolean, name: string, version: number) {
  if (created) {
    toast.success(m.skills_uploaded({ name, version }));
  } else {
    toast.info(m.skills_exists({ name, version }));
  }
}

function VersionsDialog({ owner, skill }: { owner: Owner; skill: Skill }) {
  const [open, setOpen] = useState(false);
  const versions = useQuery({
    ...skillVersionsQuery(owner, skill.id),
    enabled: open,
  });
  const usage = useQuery({
    ...skillUsageQuery(owner, skill.id),
    enabled: open,
  });
  const usageByVersion = new Map(
    usage.data?.versions.map(({ version, usage }) => [version, usage]),
  );
  const publish = useAdminChange({
    change: useServerFn(setSkillDefault),
    invalidates: [skillsQuery(owner).queryKey],
    success: m.skills_updated_publication(),
  });
  const sync = useAdminChange({
    change: useServerFn(syncSkill),
    invalidates: [
      skillsQuery(owner).queryKey,
      skillVersionsQuery(owner, skill.id).queryKey,
      skillUsageQuery(owner, skill.id).queryKey,
    ],
  });
  const latestSource = versions.data?.[0]?.source;

  async function runSync() {
    const outcome = await sync.mutateAsync({
      data: { owner, skillId: skill.id, makeDefault: false },
    });
    if (outcome.kind !== 'done') return;
    const { created, version } = outcome.value;
    toastUpload(created, skill.name, version.version);
  }

  return (
    <Dialog open={open} onOpenChange={setOpen}>
      <DialogTrigger asChild>
        <Button variant="ghost" size="sm">
          {m.skills_versions()}
        </Button>
      </DialogTrigger>
      <DialogContent className="sm:max-w-4xl">
        <DialogHeader>
          <DialogTitle className="font-mono">{skill.name}</DialogTitle>
          <DialogDescription>{m.skills_versions_help()}</DialogDescription>
        </DialogHeader>
        {!skill.pluginId && latestSource?.kind === 'github' && (
          <div className="flex items-center justify-between gap-4">
            <p className="text-sm text-muted-foreground">
              {m.skills_source_label()}{' '}
              <span className="font-mono">
                {latestSource.repository}@{latestSource.ref}
              </span>
            </p>
            <Button
              size="sm"
              variant="outline"
              disabled={sync.isPending}
              onClick={() => void runSync()}
            >
              <RefreshCwIcon data-icon="inline-start" />
              {sync.isPending ? m.skills_syncing() : m.skills_sync()}
            </Button>
          </div>
        )}
        {usage.isPending ? (
          <p className="text-sm text-muted-foreground">
            {m.skills_usage_loading()}
          </p>
        ) : usage.isError ? (
          <p className="text-sm text-destructive">{usage.error.message}</p>
        ) : (
          <div className="text-sm">
            <p className="font-medium">{m.skills_usage_total()}</p>
            <UsageCounts counts={usage.data.totals} />
          </div>
        )}
        {versions.isPending ? (
          <p className="text-muted-foreground">{m.common_loading()}</p>
        ) : versions.isError ? (
          <p className="text-destructive">{versions.error.message}</p>
        ) : (
          <Table aria-label={m.skills_versions_name({ name: skill.name })}>
            <TableHeader>
              <TableRow>
                <TableHead>{m.skills_version()}</TableHead>
                <TableHead>{m.skills_files()}</TableHead>
                <TableHead>{m.skills_source()}</TableHead>
                <TableHead>{m.skills_digest()}</TableHead>
                <TableHead>{m.skills_uploaded_on()}</TableHead>
                <TableHead>{m.skills_last_month()}</TableHead>
                <TableHead />
              </TableRow>
            </TableHeader>
            <TableBody>
              {versions.data.map((version) => {
                const live = version.version === skill.defaultVersion;
                const counts = usageByVersion.get(version.version);
                return (
                  <TableRow key={version.version}>
                    <TableCell>
                      v{version.version}
                      {live && (
                        <Badge variant="secondary" className="ml-2">
                          {m.skills_live()}
                        </Badge>
                      )}
                    </TableCell>
                    <TableCell>
                      {formatNumber(version.fileCount)} ·{' '}
                      {formatKib(version.sizeBytes)}
                    </TableCell>
                    <TableCell className="font-mono text-xs text-muted-foreground">
                      <VersionSource source={version.source} />
                    </TableCell>
                    <TableCell
                      className="font-mono text-xs text-muted-foreground"
                      title={version.sha256}
                    >
                      {version.sha256.slice(0, 12)}
                    </TableCell>
                    <TableCell className="text-muted-foreground">
                      {formatTimestamp(version.createdAt)}
                    </TableCell>
                    <TableCell>
                      {counts && <UsageCounts counts={counts} />}
                    </TableCell>
                    <TableCell className="text-right">
                      <Button
                        size="sm"
                        variant={live ? 'ghost' : 'outline'}
                        disabled={publish.isPending}
                        onClick={() =>
                          publish.mutate({
                            data: {
                              owner,
                              skillId: skill.id,
                              version: live ? null : version.version,
                            },
                          })
                        }
                      >
                        {live ? m.skills_unpublish() : m.skills_publish()}
                      </Button>
                    </TableCell>
                  </TableRow>
                );
              })}
            </TableBody>
          </Table>
        )}
      </DialogContent>
    </Dialog>
  );
}

function UsageCounts({ counts }: { counts: SkillUsageCounts }) {
  return (
    <>
      <p className="tabular-nums">
        {m.skills_usage({
          pins: formatNumber(counts.pinnedRuns),
          reads: formatNumber(counts.loadedRuns),
        })}
      </p>
      <p className="text-xs text-muted-foreground">
        {counts.lastLoadedAt
          ? m.skills_last_read({ date: formatTimestamp(counts.lastLoadedAt) })
          : m.skills_unread()}
      </p>
    </>
  );
}

function VersionSource({ source }: { source: SkillVersion['source'] }) {
  if (source?.kind !== 'github') return 'zip';
  const path = source.path
    .split('/')
    .filter(Boolean)
    .map((segment) => `/${encodeURIComponent(segment)}`)
    .join('');
  return (
    <a
      className="underline-offset-4 hover:underline"
      href={`https://github.com/${source.repository}/tree/${source.commit}${path}`}
      target="_blank"
      rel="noreferrer"
      title={source.commit}
    >
      {source.repository}@{source.commit.slice(0, 7)}
    </a>
  );
}

function formatKib(bytes: number) {
  return `${formatNumber(Math.max(1, Math.round(bytes / 1024)))} KiB`;
}

function DeleteSkillButton({ owner, skill }: { owner: Owner; skill: Skill }) {
  const remove = useAdminChange({
    change: useServerFn(deleteSkill),
    invalidates: [skillsQuery(owner).queryKey],
    success: m.skills_deleted(),
  });

  return (
    <AlertDialog>
      <AlertDialogTrigger asChild>
        <Button variant="ghost" size="sm" disabled={remove.isPending}>
          {m.common_delete()}
        </Button>
      </AlertDialogTrigger>
      <AlertDialogContent>
        <AlertDialogHeader>
          <AlertDialogTitle>
            {m.common_delete_name({ name: skill.name })}
          </AlertDialogTitle>
          <AlertDialogDescription>
            {m.skills_delete_help()}
          </AlertDialogDescription>
        </AlertDialogHeader>
        <AlertDialogFooter>
          <AlertDialogCancel>{m.common_cancel()}</AlertDialogCancel>
          <AlertDialogAction
            variant="destructive"
            onClick={() =>
              remove.mutate({ data: { owner, skillId: skill.id } })
            }
          >
            {m.common_delete()}
          </AlertDialogAction>
        </AlertDialogFooter>
      </AlertDialogContent>
    </AlertDialog>
  );
}
