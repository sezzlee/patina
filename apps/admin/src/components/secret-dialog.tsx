import { CheckIcon, CopyIcon, TriangleAlertIcon } from 'lucide-react';
import { useState } from 'react';
import { Alert, AlertDescription, AlertTitle } from '@/components/ui/alert';
import { Button } from '@/components/ui/button';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import { m } from '@/paraglide/messages';

export interface RevealedSecret {
  title: string;
  label: string;
  secret: string;
}

// The secret lives only in the caller's state while this dialog is open; the
// caller drops it on close, and nothing writes it to storage.
export function SecretDialog({
  revealed,
  onClose,
}: {
  revealed: RevealedSecret | undefined;
  onClose: () => void;
}) {
  const [copied, setCopied] = useState(false);

  async function copy(secret: string) {
    await navigator.clipboard.writeText(secret);
    setCopied(true);
  }

  return (
    <Dialog
      open={revealed !== undefined}
      onOpenChange={(open) => {
        if (!open) {
          setCopied(false);
          onClose();
        }
      }}
    >
      <DialogContent>
        <DialogHeader>
          <DialogTitle>{revealed?.title}</DialogTitle>
          <DialogDescription>
            {m.applications_secret_label()} {revealed?.label}
          </DialogDescription>
        </DialogHeader>
        <Alert>
          <TriangleAlertIcon />
          <AlertTitle>{m.applications_secret_title()}</AlertTitle>
          <AlertDescription>{m.applications_secret_help()}</AlertDescription>
        </Alert>
        <code className="rounded-md bg-muted p-3 font-mono text-sm break-all select-all">
          {revealed?.secret}
        </code>
        <p className="text-sm text-muted-foreground">
          {m.applications_secret_header()}{' '}
          <code className="font-mono">{m.applications_secret_example()}</code>
        </p>
        <DialogFooter>
          <Button
            variant="outline"
            onClick={() => {
              if (revealed !== undefined) {
                void copy(revealed.secret);
              }
            }}
          >
            {copied ? (
              <CheckIcon data-icon="inline-start" />
            ) : (
              <CopyIcon data-icon="inline-start" />
            )}
            {copied ? m.common_copied() : m.applications_secret_copy()}
          </Button>
          <Button
            onClick={() => {
              setCopied(false);
              onClose();
            }}
          >
            {m.applications_secret_done()}
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
