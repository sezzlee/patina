import type { Language } from '@/lib/i18n';
import { sezzleeUrl } from '@/lib/seo';

const builtByCopy: Record<Language, string> = {
  en: 'Built by Sezzlee',
  tr: 'Sezzlee tarafından geliştirildi',
};

function PatinaMark() {
  return (
    <svg width="26" height="26" viewBox="0 0 16 16" aria-hidden="true">
      <path fill="var(--color-fd-primary)" d="M1 1h4v11l-4 3z" />
      <path fill="var(--color-copper)" d="M5 1h7l3 4H5z" />
      <path fill="var(--color-patina)" d="M11 5h4v3l-3 3H5V8h6z" />
    </svg>
  );
}

export function BuiltBySezzlee({
  lang,
  className,
}: {
  lang: Language;
  className?: string;
}) {
  return (
    <a href={sezzleeUrl} className={className}>
      {builtByCopy[lang]}
    </a>
  );
}

export function navigation(lang: Language) {
  return {
    url: lang === 'tr' ? '/tr' : '/',
    title: (
      <span className="inline-flex items-center gap-2 text-xl font-semibold tracking-tight">
        <PatinaMark />
        Patina
      </span>
    ),
  };
}
