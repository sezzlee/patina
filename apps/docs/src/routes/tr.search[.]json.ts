import { createFileRoute } from '@tanstack/react-router';
import { search } from '@/lib/search';

export const Route = createFileRoute('/tr/search.json')({
  server: { handlers: { GET: () => search('tr') } },
});
