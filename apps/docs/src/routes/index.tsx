import { createFileRoute } from '@tanstack/react-router';
import { Landing } from '@/components/landing';
import { landingHead } from '@/lib/seo';

export const Route = createFileRoute('/')({
  head: () => landingHead('en'),
  component: () => <Landing lang="en" />,
});
