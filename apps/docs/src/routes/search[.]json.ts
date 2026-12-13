import { createFileRoute } from '@tanstack/react-router';
import { search } from '@/lib/search';

export const Route = createFileRoute('/search.json')({
  server: {
    handlers: {
      GET: () => search('en'),
    },
  },
});
