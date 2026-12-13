import { buttonVariants } from 'fumadocs-ui/components/ui/button';
import {
  Popover,
  PopoverContent,
  PopoverTrigger,
} from 'fumadocs-ui/components/ui/popover';
import { MarkdownCopyButton } from 'fumadocs-ui/layouts/docs/page';
import { languageOf, markdownPath } from '@/lib/i18n';

export function PageActions({ url }: { url: string }) {
  const tr = languageOf(url) === 'tr';
  const markdownUrl = markdownPath(url);
  const page =
    typeof window === 'undefined' ? url : window.location.origin + url;
  const prompt = tr
    ? `${page} adresini oku. Bu sayfayla ilgili sorular sormak istiyorum.`
    : `Read ${page}. I want to ask questions about this page.`;
  const links = [
    {
      title: tr ? 'Markdown olarak görüntüle' : 'View as Markdown',
      href: markdownUrl,
    },
    {
      title: tr ? "ChatGPT'de aç" : 'Open in ChatGPT',
      href: `https://chatgpt.com/?${new URLSearchParams({ prompt, hints: 'search' })}`,
    },
    {
      title: tr ? "Claude'da aç" : 'Open in Claude',
      href: `https://claude.ai/new?${new URLSearchParams({ q: prompt })}`,
    },
  ];

  return (
    <div className="flex flex-wrap items-center gap-2">
      <MarkdownCopyButton markdownUrl={markdownUrl} />
      <Popover>
        <PopoverTrigger
          className={buttonVariants({
            variant: 'secondary',
            size: 'sm',
            className: 'gap-2',
          })}
        >
          {tr ? 'Aç' : 'Open'}
          <svg width="14" height="14" viewBox="0 0 16 16" aria-hidden="true">
            <path
              d="m3 6 5 5 5-5"
              fill="none"
              stroke="currentColor"
              strokeWidth="1.5"
            />
          </svg>
        </PopoverTrigger>
        <PopoverContent align="start" className="flex flex-col">
          {links.map(({ title, href }) => (
            <a
              key={href}
              href={href}
              target="_blank"
              rel="noopener noreferrer"
              className="rounded-md p-2 text-sm hover:bg-fd-accent focus-visible:bg-fd-accent"
            >
              {title}
            </a>
          ))}
        </PopoverContent>
      </Popover>
    </div>
  );
}
