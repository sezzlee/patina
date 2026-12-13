import { m } from '@/paraglide/messages';
import { createFileRoute } from '@tanstack/react-router';
import { useState, type SubmitEvent } from 'react';
import { z } from 'zod';
import { Button } from '@/components/ui/button';
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card';
import {
  Field,
  FieldError,
  FieldGroup,
  FieldLabel,
} from '@/components/ui/field';
import { Input } from '@/components/ui/input';
import { login } from '@/functions/access.functions';
import { nextPath } from '@/lib/next-path';

export const Route = createFileRoute('/login')({
  validateSearch: z.object({ next: nextPath.optional() }),
  component: Login,
});

function Login() {
  const { next = '/applications' } = Route.useSearch();
  const [error, setError] = useState('');
  const [pending, setPending] = useState(false);

  async function submit(event: SubmitEvent<HTMLFormElement>) {
    event.preventDefault();
    setPending(true);
    setError('');
    try {
      const response = await fetch(login.url, {
        method: 'POST',
        body: new FormData(event.currentTarget),
        redirect: 'manual',
      });
      if (response.type === 'opaqueredirect') {
        window.location.replace(next);
        return;
      }
      if (response.status === 401 || response.status === 429) {
        setError(await response.text());
      } else {
        setError(m.login_failed());
      }
    } catch {
      setError(m.login_unreachable());
    } finally {
      setPending(false);
    }
  }

  return (
    <main className="grid min-h-svh place-items-center p-6">
      <Card className="w-full max-w-sm">
        <CardHeader>
          <CardTitle>{m.login_title()}</CardTitle>
        </CardHeader>
        <CardContent>
          <form
            action={login.url}
            method="post"
            onSubmit={(event) => void submit(event)}
          >
            <input type="hidden" name="next" value={next} />
            <FieldGroup>
              <Field>
                <FieldLabel htmlFor="password">{m.login_password()}</FieldLabel>
                <Input
                  id="password"
                  name="password"
                  type="password"
                  autoComplete="current-password"
                  required
                />
                {error && <FieldError>{error}</FieldError>}
              </Field>
              <Button type="submit" disabled={pending}>
                {m.login_submit()}
              </Button>
            </FieldGroup>
          </form>
        </CardContent>
      </Card>
    </main>
  );
}
