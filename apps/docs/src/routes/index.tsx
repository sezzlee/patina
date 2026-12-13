import { createFileRoute } from '@tanstack/react-router';
import { Landing, landingHead } from '@/components/landing';

export const Route = createFileRoute('/')({
  head: () => landingHead('en'),
  component: () => <Landing lang="en" />,
});
