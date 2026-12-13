import {
  createApplicationRequestSchema,
  type CreateApplicationResponse,
} from '@sezzlee/patina-contracts/admin';
import { useQueryClient } from '@tanstack/react-query';
import { useServerFn } from '@tanstack/react-start';
import { PlusIcon } from 'lucide-react';
import { useState } from 'react';
import { useAppForm } from '@/components/form/form';
import { RejectionAlert } from '@/components/rejection-alert';
import { Button } from '@/components/ui/button';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
  DialogTrigger,
} from '@/components/ui/dialog';
import { FieldGroup } from '@/components/ui/field';
import { createApplication } from '@/functions/applications.functions';
import { normalizeSlugInput } from '@/lib/identifiers';
import type { AdminRejection } from '@/lib/outcome';
import { m } from '@/paraglide/messages';

export function CreateApplicationDialog({
  onCreated,
}: {
  onCreated: (created: CreateApplicationResponse) => void;
}) {
  const [open, setOpen] = useState(false);
  const [rejection, setRejection] = useState<AdminRejection>();
  const queryClient = useQueryClient();
  const create = useServerFn(createApplication);

  const form = useAppForm({
    defaultValues: { name: '' },
    validators: { onChange: createApplicationRequestSchema },
    onSubmit: async ({ value, formApi }) => {
      setRejection(undefined);
      const outcome = await create({ data: value });
      if (outcome.kind === 'rejected') {
        setRejection(outcome);
        return;
      }
      await queryClient.invalidateQueries({ queryKey: ['applications'] });
      formApi.reset();
      setOpen(false);
      onCreated(outcome.value);
    },
  });

  return (
    <Dialog
      open={open}
      onOpenChange={(next) => {
        setOpen(next);
        if (!next) {
          form.reset();
          setRejection(undefined);
        }
      }}
    >
      <DialogTrigger asChild>
        <Button>
          <PlusIcon data-icon="inline-start" />
          {m.applications_create_title()}
        </Button>
      </DialogTrigger>
      <DialogContent>
        <form
          className="flex flex-col gap-6"
          onSubmit={(event) => {
            event.preventDefault();
            void form.handleSubmit();
          }}
        >
          <DialogHeader>
            <DialogTitle>{m.applications_create_title()}</DialogTitle>
            <DialogDescription>
              {m.applications_create_help()}
            </DialogDescription>
          </DialogHeader>
          <FieldGroup>
            <form.AppField name="name">
              {(field) => (
                <field.TextField
                  label={m.common_name()}
                  placeholder={m.applications_create_example()}
                  mono
                  normalize={normalizeSlugInput}
                  description={m.applications_create_name_help()}
                  invalidMessage={m.applications_create_name_invalid()}
                />
              )}
            </form.AppField>
          </FieldGroup>
          <RejectionAlert rejection={rejection} />
          <DialogFooter>
            <form.AppForm>
              <form.SubmitButton>
                {m.applications_create_title()}
              </form.SubmitButton>
            </form.AppForm>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  );
}
