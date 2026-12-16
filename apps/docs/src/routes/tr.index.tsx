import { createFileRoute } from '@tanstack/react-router';
import { Landing } from '@/components/landing';
import { landingHead } from '@/lib/seo';

export const Route = createFileRoute('/tr/')({
  head: () => landingHead('tr'),
  component: () => <Landing lang="tr" />,
});
