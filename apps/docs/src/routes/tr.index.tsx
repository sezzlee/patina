import { createFileRoute } from '@tanstack/react-router';
import { Landing, landingHead } from '@/components/landing';

export const Route = createFileRoute('/tr/')({
  head: () => landingHead('tr'),
  component: () => <Landing lang="tr" />,
});
